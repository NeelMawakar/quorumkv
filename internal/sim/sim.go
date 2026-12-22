// Package sim is a deterministic simulator for the consensus core.
//
// One seed decides every delay, drop, duplicate and fault, and time is a
// counter that only advances when the simulator moves it, so a run can be
// replayed exactly. Nothing here reads the wall clock, starts a goroutine or
// iterates a map in an order that affects results.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sort"

	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/wal"
)

// Process is what the simulator drives. *raft.Node satisfies it.
type Process interface {
	Step(raft.Event) []raft.Action
}

// Factory builds a fresh process for a server. durable is what the server's
// disk held when it (re)started: the zero value on first boot.
type Factory func(id raft.ID, durable raft.Durable) Process

// Options configure the simulated environment. All delays are in ticks.
type Options struct {
	Seed     uint64
	IDs      []raft.ID
	New      Factory
	MinDelay int     // network latency range, inclusive
	MaxDelay int     // must be >= MinDelay
	DropRate float64 // probability a message is lost
	DupRate  float64 // probability a message is delivered twice

	// CrashRate is the probability, before each action a server performs, that
	// the server crashes right there: the rest of that step's actions are
	// lost, and writes not yet synced are torn (see Crash).
	CrashRate float64
	// CrashAt, if set, is asked before each action a server performs, with
	// that server's running count of actions (from 1); true crashes it there.
	// It lets a test try every crash point of a scripted run.
	CrashAt func(id raft.ID, action int) bool
	// NoSync is a planted bug for testing the checkers: servers acknowledge
	// without syncing their log. It must make the safety checks fail.
	NoSync bool
}

// Record is one line of the trace.
type Record struct {
	Time int64
	Text string
}

type item struct {
	at   int64
	seq  uint64
	to   raft.ID
	msg  raft.Message
	tick bool
	gen  int // incarnation of the target when scheduled; stale items are dropped
}

type queue []item

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(item)) }
func (q *queue) Pop() any {
	old := *q
	it := old[len(old)-1]
	*q = old[:len(old)-1]
	return it
}

type server struct {
	proc    Process
	synced  []byte       // bytes of the simulated WAL file that survive any crash
	pending []byte       // written but not yet synced: a crash keeps only part of it
	applied []raft.Entry // entries this incarnation's state machine has received
	up      bool
	gen     int
}

// World is a simulated cluster plus its network.
type World struct {
	opt     Options
	rng     *rand.Rand
	now     int64
	seq     uint64
	q       queue
	servers map[raft.ID]*server
	ids     []raft.ID
	group   map[raft.ID]int // partition group per server; same group = connected
	trace   []Record
	actions map[raft.ID]int // actions performed per server, for CrashAt
	// Observe, if set, is called after every processed event (used for safety checks).
	Observe func(w *World)
}

// NewWorld boots every server and schedules their first tick.
func NewWorld(o Options) (*World, error) {
	if o.New == nil || len(o.IDs) == 0 {
		return nil, fmt.Errorf("sim: need a factory and at least one server")
	}
	if o.MinDelay < 1 || o.MaxDelay < o.MinDelay {
		return nil, fmt.Errorf("sim: need 1 <= MinDelay <= MaxDelay, got %d..%d", o.MinDelay, o.MaxDelay)
	}
	if o.DropRate < 0 || o.DropRate > 1 || o.DupRate < 0 || o.DupRate > 1 {
		return nil, fmt.Errorf("sim: rates must be in [0,1]")
	}
	w := &World{
		opt:     o,
		rng:     rand.New(rand.NewPCG(o.Seed, o.Seed^0x9e3779b97f4a7c15)),
		servers: map[raft.ID]*server{},
		group:   map[raft.ID]int{},
		actions: map[raft.ID]int{},
		ids:     append([]raft.ID(nil), o.IDs...),
	}
	sort.Slice(w.ids, func(i, j int) bool { return w.ids[i] < w.ids[j] })
	for _, id := range w.ids {
		w.servers[id] = &server{proc: o.New(id, raft.Durable{}), up: true, synced: append([]byte(nil), wal.Header...)}
		w.schedule(item{at: 1, to: id, tick: true})
	}
	return w, nil
}

// Now is the current virtual time.
func (w *World) Now() int64 { return w.now }

// Process returns the live process of a server (nil if it is down).
func (w *World) Process(id raft.ID) Process {
	if s := w.servers[id]; s != nil && s.up {
		return s.proc
	}
	return nil
}

// Durable returns what a server's disk holds.
func (w *World) Durable(id raft.ID) raft.Durable {
	d, _, err := wal.Recover(w.servers[id].synced)
	if err != nil {
		panic(fmt.Sprintf("sim: server %d disk is corrupt: %v", id, err))
	}
	return d
}

// Applied returns the committed entries the server's state machine has received since it last started.
func (w *World) Applied(id raft.ID) []raft.Entry { return w.servers[id].applied }

// IDs lists the servers in ascending order.
func (w *World) IDs() []raft.ID { return append([]raft.ID(nil), w.ids...) }

func (w *World) schedule(it item) {
	w.seq++
	it.seq = w.seq
	if s := w.servers[it.to]; s != nil {
		it.gen = s.gen
	}
	heap.Push(&w.q, it)
}

func (w *World) log(format string, a ...any) {
	w.trace = append(w.trace, Record{w.now, fmt.Sprintf(format, a...)})
}

// Partition splits the servers into the given groups. Servers not listed form
// their own group. Messages between groups are dropped at delivery time, so
// messages already in flight when a partition starts are also lost.
func (w *World) Partition(groups ...[]raft.ID) {
	w.group = map[raft.ID]int{}
	for g, ids := range groups {
		for _, id := range ids {
			w.group[id] = g + 1
		}
	}
	for i, id := range w.ids {
		if w.group[id] == 0 {
			w.group[id] = len(groups) + 1 + i
		}
	}
	w.log("partition %v", groups)
}

// Heal reconnects everyone.
func (w *World) Heal() { w.group = map[raft.ID]int{}; w.log("heal") }

func (w *World) connected(a, b raft.ID) bool { return w.group[a] == w.group[b] }

// Crash stops a server. Its disk survives; in-flight messages to it are lost.
func (w *World) Crash(id raft.ID) {
	s := w.servers[id]
	if !s.up {
		return
	}
	s.up, s.proc = false, nil
	s.gen++
	// A crash keeps some prefix of what was written but not synced, and the
	// last bytes kept may be garbage, like a partly written sector.
	if k := w.rng.IntN(len(s.pending) + 1); k > 0 {
		kept := append([]byte(nil), s.pending[:k]...)
		if w.rng.IntN(3) == 0 {
			for i := max(0, k-1-w.rng.IntN(8)); i < k; i++ {
				kept[i] = byte(w.rng.IntN(256))
			}
		}
		s.synced = append(s.synced, kept...)
	}
	s.pending = nil
	w.log("crash %d", id)
}

// Restart boots a crashed server from its disk.
func (w *World) Restart(id raft.ID) {
	s := w.servers[id]
	if s.up {
		return
	}
	d, valid, err := wal.Recover(s.synced)
	if err != nil {
		panic(fmt.Sprintf("sim: server %d cannot recover its log after a crash: %v", id, err))
	}
	if valid < len(wal.Header) {
		valid, s.synced = len(wal.Header), append([]byte(nil), wal.Header...)
	}
	s.synced = s.synced[:valid] // drop the torn tail, as a real server does on open
	s.up, s.proc, s.applied = true, w.opt.New(id, d), nil
	w.log("restart %d term=%d vote=%d log=%d", id, d.Term, d.VotedFor, len(d.Log))
	w.schedule(item{at: w.now + 1, to: id, tick: true})
}

// Step processes the next event. It reports false when nothing is scheduled.
func (w *World) Step() bool { return w.step(1 << 62) }

// step processes the next live event scheduled at or before limit.
func (w *World) step(limit int64) bool {
	for w.q.Len() > 0 && w.q[0].at <= limit {
		it := heap.Pop(&w.q).(item)
		s := w.servers[it.to]
		if !s.up || it.gen != s.gen {
			continue // target crashed after this was scheduled
		}
		w.now = it.at
		var ev raft.Event
		if it.tick {
			ev = raft.Tick{}
			w.schedule(item{at: w.now + 1, to: it.to, tick: true})
		} else {
			if !w.connected(it.msg.From, it.to) {
				w.log("drop(partition) %s %d->%d", it.msg.Kind, it.msg.From, it.to)
				continue
			}
			ev = raft.Recv{Msg: it.msg}
			w.log("deliver %s %d->%d t=%d", it.msg.Kind, it.msg.From, it.to, it.msg.Term)
		}
		w.apply(it.to, s, s.proc.Step(ev))
		if w.Observe != nil {
			w.Observe(w)
		}
		return true
	}
	return false
}

func (w *World) apply(id raft.ID, s *server, acts []raft.Action) {
	for _, a := range acts {
		w.actions[id]++
		if (w.opt.CrashAt != nil && w.opt.CrashAt(id, w.actions[id])) ||
			(w.opt.CrashRate > 0 && w.rng.Float64() < w.opt.CrashRate) {
			w.log("crash(mid-step) %d", id)
			w.Crash(id)
			return
		}
		switch a := a.(type) {
		case raft.PersistState, raft.AppendLog:
			b, err := wal.Encode(a)
			if err != nil {
				panic(err)
			}
			s.pending = append(s.pending, b...)
		case raft.Committed:
			s.applied = append(s.applied, raft.CloneEntries(a.Entries)...)
		case raft.Send:
			// The contract of the core: durable writes come before the sends
			// that depend on them, so make them stable before anything leaves.
			w.sync(s)
			w.send(a.Msg)
		}
	}
	w.sync(s)
}

func (w *World) sync(s *server) {
	if w.opt.NoSync {
		return
	}
	s.synced = append(s.synced, s.pending...)
	s.pending = nil
}

func (w *World) send(m raft.Message) {
	if w.servers[m.To] == nil {
		w.log("drop(unknown) %s %d->%d", m.Kind, m.From, m.To)
		return
	}
	copies := 1
	if w.rng.Float64() < w.opt.DropRate {
		w.log("drop(loss) %s %d->%d", m.Kind, m.From, m.To)
		return
	}
	if w.rng.Float64() < w.opt.DupRate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		d := w.opt.MinDelay + w.rng.IntN(w.opt.MaxDelay-w.opt.MinDelay+1)
		w.schedule(item{at: w.now + int64(d), to: m.To, msg: m})
	}
}

// Do hands an event (for example a client proposal) to a live server and
// carries out the actions it returns. It reports false if the server is down.
func (w *World) Do(id raft.ID, ev raft.Event) bool {
	s := w.servers[id]
	if s == nil || !s.up {
		return false
	}
	w.apply(id, s, s.proc.Step(ev))
	if w.Observe != nil {
		w.Observe(w)
	}
	return true
}

// Inject delivers a message as if the network had carried it, after the usual
// delay and faults. Tests and clients use it to start things.
func (w *World) Inject(m raft.Message) { w.send(m) }

// RunUntil steps until virtual time passes t or events run out.
func (w *World) RunUntil(t int64) {
	for w.step(t) {
	}
	if w.now < t {
		w.now = t
	}
}

// Rand exposes the seeded generator so fault schedules stay on the same seed.
func (w *World) Rand() *rand.Rand { return w.rng }

// Trace returns the recorded events.
func (w *World) Trace() []Record { return w.trace }

// Digest is a hash of the full trace: equal digests mean identical runs.
func (w *World) Digest() uint64 {
	h := fnv.New64a()
	for _, r := range w.trace {
		fmt.Fprintf(h, "%d %s\n", r.Time, r.Text)
	}
	return h.Sum64()
}
