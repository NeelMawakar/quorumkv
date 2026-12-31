// Package kvsim runs a whole simulated cluster with the key-value store on
// top and clients that retry, records what the clients saw as a history, and
// checks that history for linearizability. A seed decides everything, so a
// failing run replays exactly.
//
// It can also switch on deliberate bugs, to prove the checks notice them.
package kvsim

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/lin"
	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/sim"
)

// Bug is a deliberate mistake.
type Bug int

const (
	NoBug Bug = iota
	// NoSessions: the state machine re-runs retried commands.
	NoSessions
	// LocalReads: a Get is answered from one server's current state without
	// asking the log, so a lagging follower or a deposed leader can answer.
	LocalReads
	// EarlyAck: a Put is acknowledged as soon as a leader has taken it, before
	// it is replicated, so a leader that then loses its place loses the write.
	EarlyAck
	// NoSync: servers acknowledge log entries before they are on disk (the
	// simulator's own planted bug).
	NoSync
	// SnapshotNoSessions: a server's snapshot leaves out the session table,
	// so after it is restored (a restart, or a snapshot sent by the leader)
	// the server runs retried commands a second time.
	SnapshotNoSessions
	// UnconfirmedReads: with ReadIndex reads, a server that believes it leads
	// answers a Get from its own state at once, skipping the round of
	// heartbeats that proves nobody newer has taken over.
	UnconfirmedReads
	// UnsafeLease: with Lease on, the lease is one tick short of the election
	// timeout, as if the clocks never disagreed. When they do, a deposed
	// leader keeps answering from its lease after a new leader has written.
	UnsafeLease
)

func (b Bug) String() string {
	return [...]string{"none", "no-sessions", "local-reads", "early-ack", "no-sync", "snapshot-no-sessions", "unconfirmed-reads", "unsafe-lease"}[b]
}

// Config describes one run. Zero fields take the default shown.
type Config struct {
	Seed         uint64
	Servers      int  // 5
	Clients      int  // 4
	OpsPerClient int  // 12
	Keys         int  // 2: few keys so operations overlap on the same key
	Faults       bool // crashes, restarts, partitions and 10% loss until tick ChaosTicks
	ChaosTicks   int  // 600
	Intensity    int  // 1: multiplies how often faults strike
	RetryAfter   int  // 10: ticks a client waits before resending
	// SnapshotEvery: each server snapshots its state machine and compacts its
	// log after this many applied entries (0: never).
	SnapshotEvery int
	// ReadIndexReads sends Gets through raft.ReadIndex instead of the log.
	ReadIndexReads bool
	// CutLeaders isolates the current leader from everyone else for 90 ticks
	// out of every 150, so that a deposed leader that does not know it yet
	// exists often enough to test reads against.
	CutLeaders bool
	// ElectionTicks is the Raft election timeout (default 10).
	ElectionTicks int
	// Lease lets leaders answer ReadIndex Gets from a lease sized by
	// raft.LeaseFor(ElectionTicks, Drift). Implies ReadIndexReads.
	Lease bool
	// Drift is the largest relative clock-rate error (0.2 means 20%). At every
	// tick each server that believes it leads runs at 1-Drift and every other
	// one at 1+Drift, the worst case for a lease.
	Drift float64
	Bug   Bug
	// Record keeps a structured timeline of the run (Outcome.Timeline) for the
	// replay viewer. It does not change the run: TraceDigest stays the same.
	Record bool
}

// Outcome is everything a run produced.
type Outcome struct {
	LeaseReads  int // Gets answered from a lease, with no round of messages
	RoundReads  int // Gets answered after a heartbeat round
	History     []lin.Op
	Lin         lin.Result
	SafetyErr   error // a Raft safety property failed (checked after every step)
	ReplyErr    error // servers disagreed about a reply, or one command got two replies
	StateErr    error // servers did not converge to the same state
	Unfinished  int   // clients that did not complete all their operations
	Duplicates  int   // log entries that repeated an already applied command
	Snapshots   int   // snapshots servers saved
	Installs    int   // snapshots a server loaded mid-run because a leader sent one
	TraceDigest uint64
	Timeline    *sim.Timeline // set when Config.Record is on
}

// Failed reports whether any check found a problem.
func (o Outcome) Failed() bool {
	return !o.Lin.OK || o.SafetyErr != nil || o.ReplyErr != nil || o.StateErr != nil || o.Unfinished > 0
}

type cmdKey [2]uint64

type runner struct {
	cfg      Config
	w        *sim.World
	safety   *sim.Safety
	machines map[raft.ID]*kv.Machine
	fed      map[raft.ID]int        // position in the world's delivery stream per server
	snapAt   map[raft.ID]raft.Index // index of each server's latest snapshot, to pace new ones
	replies  map[cmdKey]kv.Result
	byIndex  map[raft.Index]kv.Applied
	out      Outcome
	stamp    int64
	reads    map[uint64]readReq // outstanding ReadIndex requests by token
	nextRead uint64
}

// readReq is a Get waiting for its server's confirmation or state machine.
type readReq struct {
	c       *client
	seq     uint64
	server  raft.ID
	machine *kv.Machine // the machine that must answer; a restart replaces it
	index   raft.Index
	ready   bool
}

func (r *runner) tick() int64 { r.stamp++; return r.stamp }

type client struct {
	id      uint64
	seq     uint64
	done    int
	cur     kv.Command
	call    int64
	sent    bool
	sentAt  int64
	pending bool
	known   map[string][]byte // last value this client saw per key, to aim CAS
}

// Run executes one simulation.
func Run(cfg Config) Outcome {
	if cfg.Servers == 0 {
		cfg.Servers = 5
	}
	if cfg.Clients == 0 {
		cfg.Clients = 4
	}
	if cfg.OpsPerClient == 0 {
		cfg.OpsPerClient = 12
	}
	if cfg.Keys == 0 {
		cfg.Keys = 2
	}
	if cfg.Intensity == 0 {
		cfg.Intensity = 1
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.Lease {
		cfg.ReadIndexReads = true
	}
	leaseTicks := 0
	if cfg.Lease {
		leaseTicks = raft.LeaseFor(cfg.ElectionTicks, cfg.Drift)
		if cfg.Bug == UnsafeLease {
			leaseTicks = cfg.ElectionTicks - 1
		}
		if leaseTicks < 1 {
			panic("kvsim: drift leaves no room for a lease")
		}
	}
	if cfg.RetryAfter == 0 {
		cfg.RetryAfter = 10
	}
	if cfg.ChaosTicks == 0 {
		cfg.ChaosTicks = 600
	}
	var ids []raft.ID
	for i := 1; i <= cfg.Servers; i++ {
		ids = append(ids, raft.ID(i))
	}
	incarnation := map[raft.ID]uint64{}
	factory := func(id raft.ID, d raft.Durable) sim.Process {
		incarnation[id]++
		rr := rand.New(rand.NewPCG(cfg.Seed^uint64(id)<<32, incarnation[id]))
		n, err := raft.New(raft.Config{ID: id, Peers: ids, Durable: d, Rand: rr.IntN, ElectionTimeout: cfg.ElectionTicks, LeaseTicks: leaseTicks})
		if err != nil {
			panic(err)
		}
		return n
	}
	drop := 0.0
	if cfg.Faults {
		drop = 0.1
	}
	var rates map[raft.ID]float64
	if cfg.Drift > 0 {
		rates = map[raft.ID]float64{}

		for _, id := range ids {
			rates[id] = 1 + cfg.Drift
		}
	}
	w, err := sim.NewWorld(sim.Options{ClockRate: rates, Seed: cfg.Seed, IDs: ids, New: factory, MinDelay: 1, MaxDelay: 3,
		DropRate: drop, DupRate: 0.05, NoSync: cfg.Bug == NoSync, ExternalState: true, Timeline: cfg.Record})
	if err != nil {
		panic(err)
	}
	r := &runner{cfg: cfg, w: w, safety: &sim.Safety{}, machines: map[raft.ID]*kv.Machine{}, fed: map[raft.ID]int{}, snapAt: map[raft.ID]raft.Index{},
		reads: map[uint64]readReq{}, replies: map[cmdKey]kv.Result{}, byIndex: map[raft.Index]kv.Applied{}}
	r.safety.Attach(w)
	rng := rand.New(rand.NewPCG(cfg.Seed, 0x5eed))
	r.pump() // every server's first Start delivery creates its machine
	var clients []*client
	for i := 1; i <= cfg.Clients; i++ {
		clients = append(clients, &client{id: uint64(i), known: map[string][]byte{}})
	}
	finished := func() bool {
		for _, c := range clients {
			if c.done < cfg.OpsPerClient {
				return false
			}
		}
		return true
	}
	const maxTicks = 6000
	for tick := 0; tick < maxTicks && !finished(); tick++ {
		if tick == cfg.ChaosTicks && cfg.Faults {
			w.Heal()
			for _, id := range ids {
				w.Restart(id)
			}
		}
		if cfg.Faults && tick < cfg.ChaosTicks {
			r.chaos(rng)
		}
		if cfg.CutLeaders {
			r.cutLeader(tick)
		}
		r.adversarialClocks(rates)
		for _, c := range clients {
			r.drive(c, rng)
		}
		w.RunUntil(w.Now() + 1)
		r.pump()
		r.serveReads()
	}
	w.Heal()
	for _, id := range ids {
		w.Restart(id)
	}
	w.RunUntil(w.Now() + 150)
	r.pump()

	for _, c := range clients {
		if res, ok := r.replies[cmdKey{c.id, c.seq}]; ok && c.pending {
			r.finish(c, res) // the reply arrived during the last catch-up
		}
		if c.done < cfg.OpsPerClient {
			r.out.Unfinished++
		}
		if c.pending { // sent, never answered: it may or may not have happened
			r.out.History = append(r.out.History, lin.Op{Client: c.id, Call: c.call, Pending: true, Input: c.cur})
		}
	}
	r.out.SafetyErr = r.safety.Err
	want := r.machines[ids[0]].Digest()
	for _, id := range ids {
		if r.machines[id].Digest() != want && r.out.StateErr == nil {
			r.out.StateErr = fmt.Errorf("server %d state differs from server %d", id, ids[0])
		}
	}
	r.out.Lin = lin.Check(Model, r.out.History)
	r.out.TraceDigest = w.Digest()
	r.out.Timeline = w.Timeline()
	return r.out
}

func (r *runner) chaos(rng *rand.Rand) {
	ids := r.w.IDs()
	switch x := rng.IntN(200 / r.cfg.Intensity); {
	case x == 0:
		victim := ids[rng.IntN(len(ids))]
		if ls := r.leaders(); len(ls) > 0 && rng.IntN(2) == 0 {
			victim = ls[rng.IntN(len(ls))] // half the crashes hit the leader: the interesting case
		}
		r.w.Crash(victim)
	case x < 8:
		r.w.Restart(ids[rng.IntN(len(ids))])
	case x == 8:
		rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
		r.w.Partition(ids[:len(ids)/2], ids[len(ids)/2:])
	case x == 9:
		r.w.Heal()
	}
}

// adversarialClocks sets the worst case for a lease at every tick: whoever
// believes it leads has a slow clock (1-Drift), everyone else a fast one
// (1+Drift). Rates stay within the bound the lease was sized for.
func (r *runner) adversarialClocks(rates map[raft.ID]float64) {
	if rates == nil {
		return
	}
	for _, id := range r.w.IDs() {
		rates[id] = 1 + r.cfg.Drift
	}
	for _, id := range r.leaders() {
		rates[id] = 1 - r.cfg.Drift
	}
}

// cutLeader runs a fixed cycle: at tick 20 of each 150, cut whoever leads off
// from the other servers; at tick 110, heal.
func (r *runner) cutLeader(tick int) {
	switch tick % 150 {
	case 20:
		if ls := r.leaders(); len(ls) > 0 {
			var rest []raft.ID
			for _, id := range r.w.IDs() {
				if id != ls[0] {
					rest = append(rest, id)
				}
			}
			r.w.Partition([]raft.ID{ls[0]}, rest)
		}
	case 110:
		r.w.Heal()
	}
}

func (r *runner) leaders() (out []raft.ID) {
	for _, id := range r.w.IDs() {
		if n, ok := r.w.Process(id).(*raft.Node); ok && n.Role() == raft.Leader {
			out = append(out, id)
		}
	}
	return
}

// drive moves one client along: finish its command if a reply is in, issue
// the next one, or (re)send the current one.
func (r *runner) drive(c *client, rng *rand.Rand) {
	if c.done >= r.cfg.OpsPerClient {
		return
	}
	if !c.pending {
		c.seq++
		c.cur = r.newCommand(c, rng)
		c.call, c.pending, c.sent = r.tick(), true, false
	}
	if res, ok := r.replies[cmdKey{c.id, c.seq}]; ok {
		r.finish(c, res)
		return
	}
	if c.sent && r.w.Now()-c.sentAt < int64(r.cfg.RetryAfter) {
		return
	}
	switch {
	case r.cfg.Bug == LocalReads && c.cur.Op == kv.Get:
		ids := r.w.IDs()
		id := ids[rng.IntN(len(ids))]
		if r.w.Process(id) == nil {
			return
		}
		v, found := r.machines[id].Read(c.cur.Key)
		r.finish(c, kv.Result{Found: found, Value: v})
	case r.cfg.ReadIndexReads && c.cur.Op == kv.Get:
		ls := r.leaders()
		if len(ls) == 0 {
			return
		}
		l := ls[rng.IntN(len(ls))]
		c.sent, c.sentAt = true, r.w.Now()
		if r.cfg.Bug == UnconfirmedReads {
			v, found := r.machines[l].Read(c.cur.Key)
			r.finish(c, kv.Result{Found: found, Value: v})
			return
		}
		r.nextRead++
		r.reads[r.nextRead] = readReq{c: c, seq: c.seq, server: l, machine: r.machines[l]}
		r.w.Do(l, raft.ReadIndex{ID: r.nextRead})
	default:
		ls := r.leaders()
		if len(ls) == 0 {
			return
		}
		// Any server that believes it leads may get the request, including
		// one cut off in a minority that does not yet know it was deposed.
		l := ls[rng.IntN(len(ls))]
		r.w.Do(l, raft.Propose{Data: c.cur.Encode()})
		c.sent, c.sentAt = true, r.w.Now()
		if r.cfg.Bug == EarlyAck && c.cur.Op == kv.Put {
			r.finish(c, kv.Result{OK: true})
		}
	}
}

func (r *runner) finish(c *client, res kv.Result) {
	r.out.History = append(r.out.History, lin.Op{Client: c.id, Call: c.call, Return: r.tick(), Input: c.cur, Output: res})
	switch {
	case c.cur.Op == kv.Put || (c.cur.Op == kv.CAS && res.OK):
		c.known[c.cur.Key] = c.cur.Value
	case c.cur.Op == kv.Delete:
		delete(c.known, c.cur.Key)
	case res.Found:
		c.known[c.cur.Key] = res.Value
	default:
		delete(c.known, c.cur.Key)
	}
	c.done++
	c.pending = false
}

func (r *runner) newCommand(c *client, rng *rand.Rand) kv.Command {
	key := fmt.Sprintf("k%d", rng.IntN(r.cfg.Keys))
	val := []byte(fmt.Sprintf("c%d-%d", c.id, c.seq)) // unique, so a wrong read points at its writer
	cmd := kv.Command{Client: c.id, Seq: c.seq, Key: key}
	switch rng.IntN(6) {
	case 0, 1:
		cmd.Op = kv.Get
	case 2, 3:
		cmd.Op, cmd.Value = kv.Put, val
	case 4:
		cmd.Op = kv.Delete
	default:
		cmd.Op, cmd.Value = kv.CAS, val
		if cur, ok := c.known[key]; ok && rng.IntN(4) != 0 {
			cmd.Expect = cur
		} else {
			cmd.ExpectAbsent = true
		}
	}
	return cmd
}

// pump feeds every server's state machine from the world's delivery stream
// and records the first reply to each command. A (re)started server gets a
// fresh machine, restored from the snapshot on its disk if it has one, and
// then replays what follows; entries it replays were applied before by some
// server and must produce the same reply. A leader's snapshot arriving mid-run
// replaces the machine's state. Finally, servers that have applied enough
// since their last snapshot compact their logs.
func (r *runner) pump() {
	for _, id := range r.w.IDs() {
		st := r.w.Stream(id)
		for _, d := range st[r.fed[id]:] {
			if d.Start {
				m := kv.New()
				m.NoSessions = r.cfg.Bug == NoSessions
				m.SnapshotWithoutSessions = r.cfg.Bug == SnapshotNoSessions
				r.machines[id] = m
			}
			m := r.machines[id]
			if d.Start {
				r.snapAt[id] = 0
			}
			if d.Snapshot.Index > 0 {
				r.snapAt[id] = d.Snapshot.Index
				if err := m.Restore(d.Snapshot.Data); err != nil || m.AppliedIndex() != d.Snapshot.Index {
					r.replyErr("server %d cannot load the snapshot at %d: %v (state at %d)", id, d.Snapshot.Index, err, m.AppliedIndex())
				} else if !d.Start {
					r.out.Installs++
				}
			}
			r.record(m.Apply(d.Entries))
		}
		r.fed[id] = len(st)
		if r.cfg.SnapshotEvery > 0 && r.w.Process(id) != nil {
			m := r.machines[id]
			if int(m.AppliedIndex()-r.snapAt[id]) >= r.cfg.SnapshotEvery && m.AppliedIndex() <= r.w.Process(id).(*raft.Node).CommitIndex() {
				r.snapAt[id] = m.AppliedIndex()
				r.out.Snapshots++
				r.w.Do(id, raft.Compact{Index: m.AppliedIndex(), Data: m.Snapshot()})
			}
		}
	}
}

// serveReads handles ReadIndex answers: a failure lets the client retry, a
// confirmation is answered from the server's own state machine as soon as it
// has applied through the noted index. A machine that was replaced by a
// restart, or a client that has moved on, voids the request.
func (r *runner) serveReads() {
	for _, a := range r.w.TakeReads() {
		q, ok := r.reads[a.ID]
		if !ok {
			continue
		}
		if a.Failed {
			delete(r.reads, a.ID)
			q.c.sent = false // retry without waiting for the timer
			continue
		}
		q.index, q.ready = a.Index, true
		r.reads[a.ID] = q
		if a.Lease {
			r.out.LeaseReads++
		} else {
			r.out.RoundReads++
		}
	}
	toks := make([]uint64, 0, len(r.reads))
	for tok := range r.reads {
		toks = append(toks, tok)
	}
	slices.Sort(toks) // map order is random; replays must be exact
	for _, tok := range toks {
		q := r.reads[tok]
		if !q.c.pending || q.c.seq != q.seq || r.machines[q.server] != q.machine {
			delete(r.reads, tok)
			continue
		}
		if q.ready && q.machine.AppliedIndex() >= q.index {
			delete(r.reads, tok)
			v, found := q.machine.Read(q.c.cur.Key)
			r.finish(q.c, kv.Result{Found: found, Value: v})
		}
	}
}

func (r *runner) record(applied []kv.Applied) {
	for _, a := range applied {
		if prev, ok := r.byIndex[a.Index]; ok {
			if prev.Duplicate != a.Duplicate || !sameResult(prev.Result, a.Result) {
				r.replyErr("servers disagree at log index %d", a.Index)
			}
		} else {
			r.byIndex[a.Index] = a
			if a.Duplicate {
				r.out.Duplicates++
			}
		}
		k := cmdKey{a.Command.Client, a.Command.Seq}
		if first, ok := r.replies[k]; !ok {
			r.replies[k] = a.Result
		} else if !sameResult(first, a.Result) {
			r.replyErr("command %v got two different replies", k)
		}
	}
}

func (r *runner) replyErr(format string, a ...any) {
	if r.out.ReplyErr == nil {
		r.out.ReplyErr = fmt.Errorf(format, a...)
	}
}

func sameResult(a, b kv.Result) bool {
	return a.Found == b.Found && a.OK == b.OK && a.Stale == b.Stale && a.Invalid == b.Invalid && bytes.Equal(a.Value, b.Value)
}

type regState struct {
	present bool
	value   string
}

// Model is the sequential specification of the store, one key at a time.
var Model = lin.Model{
	Init: func() any { return regState{} },
	Apply: func(state, input any) (any, any) {
		s, c := state.(regState), input.(kv.Command)
		switch c.Op {
		case kv.Get:
			return s, kv.Result{Found: s.present, Value: []byte(s.value)}
		case kv.Put:
			return regState{true, string(c.Value)}, kv.Result{OK: true}
		case kv.Delete:
			return regState{}, kv.Result{Found: s.present, OK: true}
		}
		if (c.ExpectAbsent && !s.present) || (!c.ExpectAbsent && s.present && s.value == string(c.Expect)) {
			return regState{true, string(c.Value)}, kv.Result{OK: true}
		}
		return s, kv.Result{Found: s.present, Value: []byte(s.value)}
	},
	Equal: func(got, want any) bool {
		g, w := got.(kv.Result), want.(kv.Result)
		return g.Found == w.Found && g.OK == w.OK && g.Stale == w.Stale && g.Invalid == w.Invalid && bytes.Equal(g.Value, w.Value)
	},
	Key:       func(s any) string { return fmt.Sprintf("%v/%s", s.(regState).present, s.(regState).value) },
	Partition: func(in any) string { return in.(kv.Command).Key },
}

// ParseBug turns a name printed by Bug.String back into the bug.
func ParseBug(name string) (Bug, error) {
	for b := Bug(0); b <= UnsafeLease; b++ {
		if b.String() == name {
			return b, nil
		}
	}
	return 0, fmt.Errorf("unknown bug %q (want none, no-sessions, local-reads, early-ack, no-sync or snapshot-no-sessions, unconfirmed-reads or unsafe-lease)", name)
}
