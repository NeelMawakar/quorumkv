// Package sim is a deterministic simulator for the consensus core.
//
// One seed decides every delay, drop, duplicate and fault, and time is a
// counter that only advances when the simulator moves it, so a run can be
// replayed exactly. Nothing here reads the wall clock, starts a goroutine or
// iterates a map in an order that affects results.
package sim

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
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
	// SnapshotEvery, if positive, makes each server compact its log whenever
	// that many entries have been applied since its last snapshot. The
	// simulator brings its own tiny state machine for this: a hash chain over
	// every applied entry. Its snapshot is (index, hash), and every server's
	// hash at an index must equal every other's, so a snapshot that does not
	// stand for exactly the committed prefix is caught (World.SMErr).
	SnapshotEvery int
	// ExternalState says the caller runs its own state machine and chooses
	// what snapshots contain: the built-in hash check is off (the index
	// bookkeeping stays) and SnapshotEvery must be 0. The caller sends
	// raft.Compact itself through World.Do.
	ExternalState bool
	// NoSync is a planted bug for testing the checkers: servers acknowledge
	// without syncing their log. It must make the safety checks fail.
	NoSync bool
	// ClockRate gives a server a clock that runs at this many ticks per unit
	// of virtual time (default 1 for every server, which leaves runs exactly
	// as they were). A server with rate 0.8 takes 25% longer between ticks:
	// its timeouts, heartbeats and leases all stretch with it. Rates must be
	// positive. The simulator's own time stays true; only Tick events drift.
	ClockRate map[raft.ID]float64
	// Timeline records a structured account of the run for the replay viewer
	// (World.Timeline). It does not change the run.
	Timeline bool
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

// Delivery is one thing handed to a server's state machine, in order.
type Delivery struct {
	Start    bool          // the server (re)started: its state machine begins again
	Snapshot raft.Snapshot // Index > 0: load this state (at start, or mid-run when a leader sent one)
	Entries  []raft.Entry  // apply these on top
}

// smState is the simulator's built-in state machine: how far it got and a hash chain over what it applied.
type smState struct {
	index raft.Index
	hash  uint64
}

type server struct {
	id          raft.ID
	proc        Process
	synced      []byte       // bytes of the simulated WAL file that survive any crash
	pending     []byte       // written but not yet synced: a crash keeps only part of it
	stream      []Delivery   // everything the state machine was given, across restarts
	applied     []raft.Entry // entries given since the last start or snapshot load
	appliedBase raft.Index   // the index the state was at before applied[0]
	clock       float64      // virtual time of this server's latest tick, kept fractional so slow drift is not rounded away
	sm          smState
	snapIndex   raft.Index // index of the newest snapshot this server saved
	up          bool
	gen         int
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
	tl      *Timeline
	actions map[raft.ID]int       // actions performed per server, for CrashAt
	chain   map[raft.Index]uint64 // the state hash at each index, as first computed by any server
	// SMErr is the first disagreement between servers' state hashes, or a
	// state machine fed entries out of order.
	SMErr error
	reads []ReadResult
	// Observe, if set, is called after every processed event (used for safety checks).
	Observe func(w *World)
}

// ReadResult is a ReadIndex answer a server produced: ReadReady when Failed is
// false (Index is where the state machine must be), ReadFailed when true.
type ReadResult struct {
	Server raft.ID
	ID     uint64
	Index  raft.Index
	Failed bool
	Lease  bool // the leader answered from its lease
}

// TakeReads returns, and forgets, the read answers produced since the last call.
func (w *World) TakeReads() []ReadResult {
	r := w.reads
	w.reads = nil
	return r
}

// NewWorld boots every server and schedules their first tick.
func NewWorld(o Options) (*World, error) {
	if o.New == nil || len(o.IDs) == 0 {
		return nil, fmt.Errorf("sim: need a factory and at least one server")
	}
	if o.MinDelay < 1 || o.MaxDelay < o.MinDelay {
		return nil, fmt.Errorf("sim: need 1 <= MinDelay <= MaxDelay, got %d..%d", o.MinDelay, o.MaxDelay)
	}
	for id, r := range o.ClockRate {
		if !(r > 0) || r > 100 {
			return nil, fmt.Errorf("sim: clock rate of server %d must be in (0, 100], got %v", id, r)
		}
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
		chain:   map[raft.Index]uint64{0: 0},
	}
	sort.Slice(w.ids, func(i, j int) bool { return w.ids[i] < w.ids[j] })
	if o.Timeline {
		w.tl = &Timeline{Servers: append([]raft.ID(nil), w.ids...)}
	}
	for _, id := range w.ids {
		w.servers[id] = &server{id: id, proc: o.New(id, raft.Durable{}), up: true, synced: append([]byte(nil), wal.Header...)}
		w.begin(w.servers[id], raft.Snapshot{})
		w.schedule(item{at: w.nextTick(w.servers[id]), to: id, tick: true})
	}
	w.snap()
	return w, nil
}

// nextTick returns when s's next tick happens. With the default clock that is
// one unit from now. Otherwise the server's clock advances 1/rate units per
// tick from where it was, and the tick happens at that time rounded to a whole
// unit. The rate may be changed between ticks (the map is read each time).
func (w *World) nextTick(s *server) int64 {
	rate := w.opt.ClockRate[s.id]
	if rate == 0 || rate == 1 {
		s.clock = float64(w.now + 1)
		return w.now + 1
	}
	s.clock = max(s.clock, float64(w.now)) + 1/rate
	return max(w.now, int64(math.Round(s.clock)))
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

// Applied returns the committed entries the server's state machine has
// received since it last started or loaded a snapshot; the first one has index
// AppliedBase+1.
func (w *World) Applied(id raft.ID) []raft.Entry { return w.servers[id].applied }

// AppliedBase is the index of the snapshot the entries in Applied follow, or 0.
func (w *World) AppliedBase(id raft.ID) raft.Index { return w.servers[id].appliedBase }

// Stream returns everything the server's state machine was given, in order,
// across restarts: a Start (with the snapshot found on disk, if any), then
// entries and mid-run snapshot loads. Callers keep a position into it.
func (w *World) Stream(id raft.ID) []Delivery { return w.servers[id].stream }

// begin starts a state machine from snap (zero for an empty one).
func (w *World) begin(s *server, snap raft.Snapshot) {
	s.applied, s.appliedBase, s.snapIndex = nil, snap.Index, snap.Index
	s.sm = smState{}
	w.load(s, snap)
	s.stream = append(s.stream, Delivery{Start: true, Snapshot: snap.Clone()})
}

// load sets the built-in state machine from a snapshot, checking that it
// describes the state every server computed at that index.
func (w *World) load(s *server, snap raft.Snapshot) {
	if snap.Index == 0 {
		return
	}
	if w.opt.ExternalState {
		s.sm.index = snap.Index
		return
	}
	idx, h, ok := decodeSM(snap.Data)
	if !ok || idx != snap.Index {
		w.smErr("snapshot at %d carries state for %d (valid=%v)", snap.Index, idx, ok)
		return
	}
	w.checkHash(idx, h)
	s.sm = smState{idx, h}
}

func (w *World) checkHash(i raft.Index, h uint64) {
	if w.opt.ExternalState {
		return
	}
	if want, ok := w.chain[i]; ok && want != h {
		w.smErr("state hash at index %d is %x on one server and %x on another", i, want, h)
	}
	w.chain[i] = h
}

func (w *World) smErr(format string, a ...any) {
	if w.SMErr == nil {
		w.SMErr = fmt.Errorf("t=%d: state machine: "+format, append([]any{w.now}, a...)...)
	}
}

func encodeSM(i raft.Index, h uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, uint64(i)), h)
}

func decodeSM(b []byte) (raft.Index, uint64, bool) {
	if len(b) != 16 {
		return 0, 0, false
	}
	return raft.Index(binary.BigEndian.Uint64(b)), binary.BigEndian.Uint64(b[8:]), true
}

func chainHash(prev uint64, e raft.Entry) uint64 {
	h := fnv.New64a()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], prev)
	h.Write(b[:])
	fmt.Fprintf(h, "%d/%d/%v/%x/%v", e.Index, e.Term, e.Data == nil, e.Data, e.Conf)
	return h.Sum64()
}

// maybeCompact makes the server snapshot its built-in state machine once
// enough entries have been applied since the last snapshot.
func (w *World) maybeCompact(id raft.ID) bool {
	s := w.servers[id]
	if w.opt.SnapshotEvery <= 0 || w.opt.ExternalState || !s.up || int(s.sm.index-s.snapIndex) < w.opt.SnapshotEvery {
		return false
	}
	w.log("compact %d through %d", id, s.sm.index)
	w.apply(id, s, s.proc.Step(raft.Compact{Index: s.sm.index, Data: encodeSM(s.sm.index, s.sm.hash)}))
	return true
}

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
	w.emit(Event{Kind: "partition", Detail: groupsText(groups)})
	w.snap()
}

// Heal reconnects everyone.
func (w *World) Heal() {
	w.group = map[raft.ID]int{}
	w.log("heal")
	w.emit(Event{Kind: "heal"})
	w.snap()
}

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
	w.emit(Event{Kind: "crash", To: id})
	w.snap()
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
	s.up, s.proc = true, w.opt.New(id, d)
	w.begin(s, d.Snapshot)
	w.log("restart %d term=%d vote=%d snapshot=%d log=%d", id, d.Term, d.VotedFor, d.Snapshot.Index, len(d.Log))
	w.schedule(item{at: w.nextTick(s), to: id, tick: true})
	w.emit(Event{Kind: "restart", To: id, Detail: fmt.Sprintf("term %d, log %d", d.Term, len(d.Log))})
	w.snap()
}

// Step processes the next event. It reports false when nothing is scheduled.
func (w *World) Step() bool { return w.step(1 << 62) }

// step processes the next live event scheduled at or before limit.
func (w *World) step(limit int64) bool {
	for w.q.Len() > 0 && w.q[0].at <= limit {
		it := heap.Pop(&w.q).(item)
		s := w.servers[it.to]
		if !s.up || it.gen != s.gen {
			if !it.tick && w.tl != nil { // timeline only: the text trace never recorded this drop
				w.tl.Events = append(w.tl.Events, Event{T: it.at, Kind: "dead", From: it.msg.From, To: it.to,
					Msg: it.msg.Kind.String(), Term: it.msg.Term, Entries: len(it.msg.Entries)})
			}
			continue // target crashed after this was scheduled
		}
		w.now = it.at
		var ev raft.Event
		if it.tick {
			ev = raft.Tick{}
			w.schedule(item{at: w.nextTick(s), to: it.to, tick: true})
		} else {
			if !w.connected(it.msg.From, it.to) {
				w.log("drop(partition) %s %d->%d", it.msg.Kind, it.msg.From, it.to)
				w.emit(Event{Kind: "cut", From: it.msg.From, To: it.to, Msg: it.msg.Kind.String(), Term: it.msg.Term, Entries: len(it.msg.Entries)})
				continue
			}
			ev = raft.Recv{Msg: it.msg}
			w.log("deliver %s %d->%d t=%d", it.msg.Kind, it.msg.From, it.to, it.msg.Term)
			w.emit(Event{Kind: "deliver", From: it.msg.From, To: it.to, Msg: it.msg.Kind.String(), Term: it.msg.Term, Entries: len(it.msg.Entries)})
		}
		w.apply(it.to, s, s.proc.Step(ev))
		w.observe()
		if w.maybeCompact(it.to) {
			w.observe() // look again: entries applied and compacted in one step must have been seen first
		}
		return true
	}
	return false
}

func (w *World) apply(id raft.ID, s *server, acts []raft.Action) {
	compacted := false
	for _, a := range acts {
		w.actions[id]++
		if (w.opt.CrashAt != nil && w.opt.CrashAt(id, w.actions[id])) ||
			(w.opt.CrashRate > 0 && w.rng.Float64() < w.opt.CrashRate) {
			w.log("crash(mid-step) %d", id)
			w.Crash(id)
			return
		}
		switch a := a.(type) {
		case raft.PersistState, raft.AppendLog, raft.SaveSnapshot:
			b, err := wal.Encode(a)
			if err != nil {
				panic(err)
			}
			s.pending = append(s.pending, b...)
			if ss, ok := a.(raft.SaveSnapshot); ok {
				s.snapIndex, compacted = ss.Snapshot.Index, true
			}
		case raft.RestoreSnapshot:
			w.load(s, a.Snapshot)
			s.applied, s.appliedBase = nil, a.Snapshot.Index
			s.stream = append(s.stream, Delivery{Snapshot: a.Snapshot.Clone()})
		case raft.Committed:
			es := raft.CloneEntries(a.Entries)
			for _, e := range es {
				if e.Index != s.sm.index+1 {
					w.smErr("server %d was given index %d after %d", id, e.Index, s.sm.index)
					continue
				}
				s.sm = smState{e.Index, chainHash(s.sm.hash, e)}
				w.checkHash(e.Index, s.sm.hash)
			}
			s.applied = append(s.applied, es...)
			s.stream = append(s.stream, Delivery{Entries: raft.CloneEntries(es)})
		case raft.ReadReady:
			w.reads = append(w.reads, ReadResult{Server: id, ID: a.ID, Index: a.Index, Lease: a.Lease})
		case raft.ReadFailed:
			w.reads = append(w.reads, ReadResult{Server: id, ID: a.ID, Failed: true})
		case raft.Send:
			// The contract of the core: durable writes come before the sends
			// that depend on them, so make them stable before anything leaves.
			w.sync(s)
			w.send(a.Msg)
		}
	}
	w.sync(s)
	if compacted && !w.opt.NoSync {
		// Replace the file by its minimal image in one atomic step, as a real
		// server does with a temporary file and a rename. A crash anywhere
		// before this leaves the old file, which holds the same state.
		d, _, err := wal.Recover(s.synced)
		if err != nil {
			panic(fmt.Sprintf("sim: server %d cannot recover before compaction: %v", id, err))
		}
		img, err := wal.Image(d)
		if err != nil {
			panic(err)
		}
		s.synced = img
	}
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
		w.emit(Event{Kind: "lost", From: m.From, To: m.To, Msg: m.Kind.String(), Term: m.Term, Entries: len(m.Entries)})
		return
	}
	if w.rng.Float64() < w.opt.DupRate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		d := w.opt.MinDelay + w.rng.IntN(w.opt.MaxDelay-w.opt.MinDelay+1)
		w.schedule(item{at: w.now + int64(d), to: m.To, msg: m})
		w.emit(Event{Kind: "send", From: m.From, To: m.To, Msg: m.Kind.String(), Term: m.Term, Entries: len(m.Entries), Arrive: w.now + int64(d)})
	}
}

// Do hands an event (for example a client proposal) to a live server and
// carries out the actions it returns. It reports false if the server is down.
func (w *World) Do(id raft.ID, ev raft.Event) bool {
	s := w.servers[id]
	if s == nil || !s.up {
		return false
	}
	if _, tick := ev.(raft.Tick); !tick {
		w.emit(Event{Kind: "do", To: id, Detail: fmt.Sprintf("%T", ev)})
	}
	w.apply(id, s, s.proc.Step(ev))
	w.observe()
	if w.maybeCompact(id) {
		w.observe()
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

func (w *World) observe() {
	w.snap()
	if w.Observe != nil {
		w.Observe(w)
	}
}
