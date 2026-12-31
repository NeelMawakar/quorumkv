package raft

import (
	"fmt"
	"sort"
)

// Config holds the settings of a node.
type Config struct {
	ID ID
	// Peers is the cluster's starting configuration: every server, including
	// this one. Once the log or a snapshot holds a configuration entry, that
	// replaces it (see ChangeConfig).
	Peers []ID
	// Join marks a server that is being added to a running cluster. Peers
	// then lists the current members and does not include this server. It
	// stays quiet, never starting an election, until the log tells it that
	// it is a member.
	Join bool

	// Durable is the state read back from disk on restart (zero on first boot).
	Durable Durable

	// ElectionTimeout is the base number of ticks without hearing from a
	// leader before starting an election; the actual timeout is drawn from
	// [ElectionTimeout, 2*ElectionTimeout). Default 10.
	ElectionTimeout int
	// HeartbeatInterval is how often a leader sends heartbeats, in ticks.
	// It must be well below ElectionTimeout. Default 2.
	HeartbeatInterval int
	// MaxBatch caps the entries in one Append message. Default 64.
	MaxBatch int
	// LeaseTicks, if positive, lets a leader answer ReadIndex requests at once
	// while it has heard from a majority within that many ticks of its own
	// clock, and makes servers refuse to vote while they still hear a leader.
	// It must be below ElectionTimeout, and below ElectionTimeout*(1-e)/(1+e)
	// for the largest relative clock-rate error e between any two servers (see
	// LeaseFor). Zero turns leases off: every read costs a round.
	LeaseTicks int
	// Rand returns a number in [0, n). The core has no random source of its
	// own; the environment injects one so runs stay reproducible. If nil the
	// timeout is always ElectionTimeout.
	Rand func(n int) int
}

// Node is one Raft server's consensus state. It is not safe for concurrent
// use; the environment calls Step from a single goroutine.
type Node struct {
	cfg Config

	role     Role
	term     Term
	votedFor ID
	log      Log
	leader   ID // who we believe leads the current term, 0 if unknown

	snap        Snapshot // the latest snapshot, which a lagging follower may be sent
	commitIndex Index
	applied     Index
	// Leader state, rebuilt on every election.
	nextIndex  map[ID]Index
	matchIndex map[ID]Index
	// snapWait counts ticks before a snapshot may be sent to a peer again,
	// so a slow follower is not flooded while the last copy is in flight.
	snapWait map[ID]int
	// Read confirmation. round counts the broadcasts this leader has sent;
	// acked[p] is the highest round peer p has answered in this term; reads
	// are waiting ReadIndex requests, oldest first.
	round uint64
	acked map[ID]uint64
	reads []pendingRead
	// now counts this node's ticks: its own clock, which is all a lease may
	// use. roundAt[r] is now when round r began; heard[p] is the start of the
	// newest round p has answered, which is when p last followed us for sure.
	now     int64
	roundAt map[uint64]int64
	heard   map[ID]int64
	prune   int

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	votes            map[ID]bool // grants received in the current (pre-)campaign

	// members is the configuration in force: the latest configuration entry
	// in the log (committed or not), else the snapshot's, else cfg.Peers.
	// confIndex is the index of that entry, 0 if it did not come from the log.
	// termStart is the index of this leader's first entry, its no-op.
	members   []ID
	confIndex Index
	termStart Index
}

// pendingRead is a ReadIndex request. Until the leader has committed an entry
// of its own term it cannot know the true commit index, so index stays 0
// (unset). Once set, the read waits for a quorum to answer round or later.
type pendingRead struct {
	id    uint64
	index Index
	round uint64
}

// New creates a follower with an empty log, resuming from cfg.Durable.
func New(cfg Config) (*Node, error) {
	if cfg.ID == 0 {
		return nil, fmt.Errorf("raft: node ID must be non-zero")
	}
	found := cfg.Join
	seen := map[ID]bool{}
	for _, p := range cfg.Peers {
		if p == 0 || seen[p] {
			return nil, fmt.Errorf("raft: invalid or duplicate peer %d", p)
		}
		seen[p] = true
		if cfg.Join && p == cfg.ID {
			return nil, fmt.Errorf("raft: a joining server must not list itself in Peers")
		}
		found = found || p == cfg.ID
	}
	if !found {
		return nil, fmt.Errorf("raft: peers must include the node itself (%d)", cfg.ID)
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 10
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 2
	}
	if cfg.HeartbeatInterval < 1 || cfg.ElectionTimeout < 2*cfg.HeartbeatInterval {
		return nil, fmt.Errorf("raft: need ElectionTimeout >= 2*HeartbeatInterval >= 2, got %d and %d", cfg.ElectionTimeout, cfg.HeartbeatInterval)
	}
	if cfg.LeaseTicks < 0 || cfg.LeaseTicks >= cfg.ElectionTimeout {
		return nil, fmt.Errorf("raft: LeaseTicks must be in [0, ElectionTimeout), got %d", cfg.LeaseTicks)
	}
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = 64
	}
	n := &Node{cfg: cfg, term: cfg.Durable.Term, votedFor: cfg.Durable.VotedFor}
	if s := cfg.Durable.Snapshot; s.Index > 0 {
		n.snap = s.Clone()
		n.log.offset, n.log.offsetTerm = s.Index, s.Term
		// The state machine is restored from the snapshot before the node runs.
		n.commitIndex, n.applied = s.Index, s.Index
	}
	for i, e := range cfg.Durable.Log {
		if e.Index != n.log.offset+Index(i+1) || (i > 0 && e.Term < cfg.Durable.Log[i-1].Term) || (i == 0 && e.Term < n.log.offsetTerm) {
			return nil, fmt.Errorf("raft: durable log is not a valid log at position %d", i+1)
		}
		if len(e.Conf) > 0 && !validConf(e.Conf) {
			return nil, fmt.Errorf("raft: durable log holds an invalid configuration at %d", e.Index)
		}
		n.log.entries = append(n.log.entries, e)
	}
	if len(n.snap.Conf) > 0 && !validConf(n.snap.Conf) {
		return nil, fmt.Errorf("raft: durable snapshot holds an invalid configuration")
	}
	n.refreshConfig()
	n.resetElectionTimer()
	return n, nil
}

// validConf reports whether ids is a usable server list: no zero, no repeats.
func validConf(ids []ID) bool {
	seen := map[ID]bool{}
	for _, p := range ids {
		if p == 0 || seen[p] {
			return false
		}
		seen[p] = true
	}
	return len(ids) > 0
}

// refreshConfig recomputes the configuration from the log, which is the only
// place it lives. Call it whenever entries are appended or dropped or a
// snapshot is loaded. A leader also starts tracking servers it just gained.
func (n *Node) refreshConfig() {
	n.members, n.confIndex = nil, 0
	for i := len(n.log.entries) - 1; i >= 0; i-- {
		if c := n.log.entries[i].Conf; len(c) > 0 {
			n.members, n.confIndex = c, n.log.entries[i].Index
			break
		}
	}
	if n.members == nil {
		n.members = n.snap.Conf
	}
	if len(n.members) == 0 {
		n.members = n.cfg.Peers
	}
	if n.role == Leader {
		// Forget what we knew about servers that left, so one that is added
		// again starts from nothing: its old match index describes a disk
		// that may no longer exist.
		for p := range n.nextIndex {
			if p != n.cfg.ID && !n.isMember(p) {
				delete(n.nextIndex, p)
				delete(n.matchIndex, p)
				delete(n.snapWait, p)
			}
		}
		for _, p := range n.members {
			if _, ok := n.nextIndex[p]; !ok {
				n.nextIndex[p], n.matchIndex[p] = n.log.LastIndex()+1, 0
			}
		}
	}
}

func (n *Node) isMember(id ID) bool {
	for _, p := range n.members {
		if p == id {
			return true
		}
	}
	return false
}

// Members returns the configuration this server currently follows.
func (n *Node) Members() []ID { return append([]ID(nil), n.members...) }

// CheckChange says whether a leader would accept ChangeConfig{peers} now, and
// if not, why. Changing one server at a time is what makes this safe: any
// majority of the old configuration and any majority of the new one share a
// server, so the two can never elect different leaders (thesis, section 4.1).
// The other two conditions close known holes: only one change may be in
// flight, and a new leader must first commit an entry of its own term, or it
// could change the configuration while an older one is still being decided
// (the bug reported on raft-dev in 2015, described in thesis section 4.1).
func (n *Node) CheckChange(peers []ID) error {
	if n.role != Leader {
		return fmt.Errorf("raft: not the leader")
	}
	if n.confIndex > n.commitIndex {
		return fmt.Errorf("raft: a configuration change is still being committed")
	}
	if n.commitIndex < n.termStart {
		return fmt.Errorf("raft: this leader has not committed an entry of its own term yet")
	}
	want := map[ID]bool{}
	for _, p := range peers {
		if p == 0 || want[p] {
			return fmt.Errorf("raft: invalid or duplicate server %d", p)
		}
		want[p] = true
	}
	if len(want) == 0 {
		return fmt.Errorf("raft: a cluster needs at least one server")
	}
	diff := 0
	for _, p := range n.members {
		if !want[p] {
			diff++
		}
	}
	for p := range want {
		if !n.isMember(p) {
			diff++
		}
	}
	if diff != 1 {
		return fmt.Errorf("raft: a change must add or remove exactly one server, not %d", diff)
	}
	return nil
}

func (n *Node) changeConfig(peers []ID) []Action {
	if n.CheckChange(peers) != nil {
		return nil
	}
	conf := append([]ID(nil), peers...)
	sort.Slice(conf, func(i, j int) bool { return conf[i] < conf[j] })
	after := n.log.LastIndex()
	e := n.log.Append(n.term, nil)
	e.Conf = conf
	n.log.entries[len(n.log.entries)-1] = e
	n.matchIndex[n.cfg.ID] = e.Index
	n.refreshConfig() // takes effect now, not when committed
	out := []Action{AppendLog{After: after, Entries: CloneEntries([]Entry{e})}}
	out = append(out, n.advanceCommit()...)
	return append(out, n.replicateAll()...)
}

// Role, Term, VotedFor and Leader expose state for tests and the simulator's checks.
func (n *Node) Role() Role   { return n.role }
func (n *Node) Term() Term   { return n.term }
func (n *Node) VotedFor() ID { return n.votedFor }
func (n *Node) Leader() ID   { return n.leader }
func (n *Node) Log() *Log    { return &n.log }

// CommitIndex is the highest index this node knows to be committed.
func (n *Node) CommitIndex() Index { return n.commitIndex }

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTimeout
	if n.cfg.Rand != nil {
		n.electionTimeout += n.cfg.Rand(n.cfg.ElectionTimeout)
	}
}

func (n *Node) quorum() int { return len(n.members)/2 + 1 }

// Step applies one event and returns the actions to perform, in order.
// It is deterministic: the same node state and event always give the same result.
func (n *Node) Step(ev Event) []Action {
	switch e := ev.(type) {
	case Tick:
		return n.tick()
	case Propose:
		return n.propose(e.Data)
	case Recv:
		return n.recv(e.Msg)
	case Compact:
		return n.compact(e)
	case ChangeConfig:
		return n.changeConfig(e.Peers)
	case ReadIndex:
		return n.readIndex(e.ID)
	case CancelRead:
		n.cancelRead(e.ID)
		return nil
	}
	panic(fmt.Sprintf("raft: unknown event %T", ev))
}

// compact drops the log through the state machine's snapshot. It is a bug in
// the caller, not a network fault, to compact past what was delivered, so it panics.
func (n *Node) compact(c Compact) []Action {
	if c.Index > n.applied {
		panic(fmt.Sprintf("raft: Compact(%d) is beyond the %d entries delivered so far", c.Index, n.applied))
	}
	if c.Index <= n.log.Offset() {
		return nil // already covered by a newer snapshot
	}
	t, _ := n.log.Term(c.Index)
	// The configuration at c.Index is the last configuration entry at or
	// before it; the snapshot must carry it, since those entries are going.
	conf := n.snap.Conf
	if len(conf) == 0 {
		conf = n.cfg.Peers
	}
	for i := c.Index; i > n.log.Offset(); i-- {
		if e, _ := n.logEntry(i); len(e.Conf) > 0 {
			conf = e.Conf
			break
		}
	}
	n.snap = Snapshot{Index: c.Index, Term: t, Data: append([]byte{}, c.Data...), Conf: append([]ID(nil), conf...)}
	n.log.CompactTo(c.Index, t)
	return []Action{SaveSnapshot{n.snap.Clone()}}
}

func (n *Node) logEntry(i Index) (Entry, bool) {
	if i <= n.log.offset || i > n.log.LastIndex() {
		return Entry{}, false
	}
	return n.log.entries[i-n.log.offset-1], true
}

func (n *Node) tick() []Action {
	n.now++
	if n.role == Leader {
		for _, p := range n.members {
			if n.snapWait[p] > 0 {
				n.snapWait[p]--
			}
		}
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatInterval {
			n.heartbeatElapsed = 0
			return n.replicateAll()
		}
		return nil
	}
	if !n.isMember(n.cfg.ID) {
		return nil // not (or no longer) a member: never campaign
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		return n.startPreVote()
	}
	return nil
}

// startPreVote asks whether an election could succeed *without* touching our
// term or vote (Ongaro's thesis, section 9.6). Only if a majority would vote
// for us do we start a real election, so a server cut off from the cluster
// cannot inflate terms and unseat a healthy leader when it returns.
func (n *Node) startPreVote() []Action {
	n.role = PreCandidate
	n.leader = 0
	n.resetElectionTimer()
	n.votes = map[ID]bool{n.cfg.ID: true}
	if len(n.votes) >= n.quorum() {
		return n.campaign()
	}
	return n.broadcast(MsgPreVote, n.term+1)
}

// campaign starts a real election: new term, vote for ourselves, ask the rest.
func (n *Node) campaign() []Action {
	n.role = Candidate
	n.term++
	n.votedFor = n.cfg.ID
	n.votes = map[ID]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	out := []Action{PersistState{Term: n.term, VotedFor: n.votedFor}}
	if len(n.votes) >= n.quorum() {
		return append(out, n.becomeLeader()...)
	}
	return append(out, n.broadcast(MsgVote, n.term)...)
}

// becomeLeader appends a no-op in the new term. A leader may only count
// replicas toward committing entries of its own term (paper section 5.4.2), so
// without the no-op, entries from earlier terms would stay uncommitted until a
// client happened to write.
func (n *Node) becomeLeader() []Action {
	n.role, n.leader, n.votes = Leader, n.cfg.ID, nil
	n.heartbeatElapsed = 0
	n.nextIndex, n.matchIndex, n.snapWait = map[ID]Index{}, map[ID]Index{}, map[ID]int{}
	n.round, n.acked, n.reads = 0, map[ID]uint64{}, nil
	n.roundAt, n.heard, n.prune = map[uint64]int64{}, map[ID]int64{}, 1024
	for _, p := range n.members {
		n.nextIndex[p] = n.log.LastIndex() + 1
	}
	n.termStart = n.log.LastIndex() + 1
	return n.appendLocal(nil)
}

func (n *Node) propose(data []byte) []Action {
	if n.role != Leader {
		return nil
	}
	if data == nil {
		data = []byte{} // nil is reserved for the leader's no-op
	}
	return n.appendLocal(data)
}

// appendLocal adds an entry to the leader's own log, persists it, then
// replicates. A single-server cluster commits immediately.
func (n *Node) appendLocal(data []byte) []Action {
	after := n.log.LastIndex()
	e := n.log.Append(n.term, data)
	n.matchIndex[n.cfg.ID] = e.Index
	out := []Action{AppendLog{After: after, Entries: CloneEntries([]Entry{e})}}
	out = append(out, n.advanceCommit()...)
	return append(out, n.replicateAll()...)
}

// advanceCommit commits the highest index stored on a majority whose entry is
// from the current term, then releases newly committed entries.
func (n *Node) advanceCommit() []Action {
	if n.role == Leader {
		var m []Index
		for _, p := range n.members {
			m = append(m, n.matchIndex[p])
		}
		sort.Slice(m, func(i, j int) bool { return m[i] > m[j] })
		cand := m[n.quorum()-1] // stored on at least a quorum of servers
		if t, _ := n.log.Term(cand); cand > n.commitIndex && t == n.term {
			n.commitIndex = cand
		}
	}
	if n.role == Leader && !n.isMember(n.cfg.ID) && n.commitIndex >= n.confIndex {
		// The change that removed us is committed, so the new configuration
		// is safe without us. Until now we kept leading without counting
		// ourselves toward any majority (thesis, section 4.2.2).
		n.role, n.leader = Follower, 0
		n.resetElectionTimer()
		out := n.failReads()
		return append(out, n.deliver()...)
	}
	return n.deliver()
}

// deliver hands newly committed entries to the state machine and then lets the
// reads that were waiting for the commit index or for an answer go on.
func (n *Node) deliver() []Action {
	var out []Action
	if n.applied < n.commitIndex {
		es := n.log.Entries(n.applied+1, n.commitIndex, int(n.commitIndex-n.applied))
		n.applied = n.commitIndex
		out = []Action{Committed{Entries: es}}
	}
	if n.role == Leader {
		out = append(out, n.serviceReads()...) // after Committed: a ReadReady may rely on those entries
	}
	return out
}

// readIndex starts a ReadIndex read (thesis, section 6.4). It is safe because
// the leader notes its commit index, which is at least as large as any write
// acknowledged before the request, and then proves that no newer leader
// existed after the request by hearing from a majority in a round it began
// afterwards. The state machine then only has to reach the noted index.
func (n *Node) readIndex(id uint64) []Action {
	if n.role != Leader {
		return []Action{ReadFailed{ID: id}}
	}
	if n.leaseValid() {
		return []Action{ReadReady{ID: id, Index: n.commitIndex, Lease: true}}
	}
	n.reads = append(n.reads, pendingRead{id: id})
	return n.serviceReads()
}

// serviceReads moves waiting reads forward. A read is stamped with the commit
// index once this leader has committed an entry of its own term: before that
// the commit index may lag behind writes a predecessor already acknowledged
// (the same reason a leader appends a no-op). Stamping needs a fresh round of
// messages, which also serves every read stamped at that moment. A read is
// released once a majority, counting this server, has answered its round.
func (n *Node) serviceReads() []Action {
	var out []Action
	stamped := false
	if n.commitIndex >= n.termStart {
		for i := range n.reads {
			if n.reads[i].index == 0 {
				n.reads[i].index, n.reads[i].round, stamped = n.commitIndex, n.round+1, true
			}
		}
	}
	if stamped {
		out = n.replicateAll() // begins round n.round, which every newly stamped read waits for
	}
	n.reads = n.releaseReads(&out)
	return out
}

func (n *Node) releaseReads(out *[]Action) []pendingRead {
	keep := n.reads[:0]
	for _, r := range n.reads {
		if r.index != 0 && n.confirmed(r.round) {
			*out = append(*out, ReadReady{ID: r.id, Index: r.index})
		} else {
			keep = append(keep, r)
		}
	}
	return keep
}

// leaseValid reports whether this leader may answer a read without a round.
// A lease is a promise from followers: each one that answered a message sent
// at our tick t will not help elect anyone else before its own election
// timeout has run out, so until t+LeaseTicks (on our clock) no other leader
// can have been chosen by that follower. If a majority, counting ourselves,
// made that promise recently, no one can have been elected since, so nothing
// newer than our commit index has been acknowledged. We also need an entry of
// our own term committed, or our commit index may lag behind.
func (n *Node) leaseValid() bool {
	if n.cfg.LeaseTicks == 0 || n.role != Leader || n.commitIndex < n.termStart {
		return false
	}
	c := 0
	for _, p := range n.members {
		if t, ok := n.heard[p]; p == n.cfg.ID || (ok && n.now-t < int64(n.cfg.LeaseTicks)) {
			c++
		}
	}
	return c >= n.quorum()
}

// LeaseFor returns the longest safe lease, in ticks, for an election timeout
// when every server's clock runs within the fraction maxDrift of true time
// (0.1 means 10%, so two clocks can differ by about 20%). The leader counts its lease on its own
// clock and a follower its timeout on its own, so in the worst case the
// leader's clock is slow and the follower's fast. The result is below
// electionTimeout, the most Config.LeaseTicks accepts, and 0 if the clocks
// disagree too much for any lease.
func LeaseFor(electionTimeout int, maxDrift float64) int {
	// One tick is taken off the timeout: a follower's counter reaches the
	// timeout one tick sooner than a full timeout after the heartbeat arrived.
	return int(float64(electionTimeout-1) * (1 - maxDrift) / (1 + maxDrift))
}

// confirmed reports whether a majority of the configuration has answered round
// or a later one. This server always counts for itself.
func (n *Node) confirmed(round uint64) bool {
	c := 0
	for _, p := range n.members {
		if p == n.cfg.ID || n.acked[p] >= round {
			c++
		}
	}
	return c >= n.quorum()
}

// cancelRead forgets a waiting read whose caller gave up. A leader cut off
// from its followers never steps down by itself, so without this its list
// would grow with every retry.
func (n *Node) cancelRead(id uint64) {
	keep := n.reads[:0]
	for _, r := range n.reads {
		if r.id != id {
			keep = append(keep, r)
		}
	}
	n.reads = keep
}

// failReads answers every waiting read with ReadFailed; it is called when the
// node stops being the leader.
func (n *Node) failReads() []Action {
	var out []Action
	for _, r := range n.reads {
		out = append(out, ReadFailed{ID: r.id})
	}
	n.reads = nil
	return out
}

func (n *Node) replicateAll() []Action {
	n.round++ // every broadcast is a new round, so an answer says which one it saw
	if n.cfg.LeaseTicks > 0 {
		n.roundAt[n.round] = n.now
		if len(n.roundAt) > n.prune { // forget rounds too old to extend any lease; double the limit if none were
			for r, t := range n.roundAt {
				if n.now-t >= int64(n.cfg.LeaseTicks) {
					delete(n.roundAt, r)
				}
			}
			n.prune = max(1024, 2*len(n.roundAt))
		}
	}
	var out []Action
	for _, p := range n.members {
		if p != n.cfg.ID {
			out = append(out, n.replicateTo(p))
		}
	}
	return out
}

// replicateTo sends peer p whatever it is missing (possibly nothing, which
// makes the message a heartbeat).
func (n *Node) replicateTo(p ID) Action {
	next := n.nextIndex[p]
	if next-1 < n.log.Offset() {
		// The entries the peer needs were compacted away. Send the snapshot,
		// but not again until the last copy has had time to be answered; in
		// between, a heartbeat anchored at the snapshot keeps its timer quiet.
		if n.snapWait[p] == 0 {
			n.snapWait[p] = n.cfg.ElectionTimeout
			return Send{Message{Kind: MsgInstallSnapshot, From: n.cfg.ID, To: p, Term: n.term, Seq: n.round, Snapshot: n.snap}}
		}
		next = n.log.Offset() + 1
		return Send{Message{Kind: MsgAppend, From: n.cfg.ID, To: p, Term: n.term,
			Seq: n.round, PrevLogIndex: next - 1, PrevLogTerm: n.log.offsetTerm, LeaderCommit: min(n.commitIndex, n.log.Offset())}}
	}
	prevTerm, _ := n.log.Term(next - 1)
	return Send{Message{Kind: MsgAppend, From: n.cfg.ID, To: p, Term: n.term, Seq: n.round,
		PrevLogIndex: next - 1, PrevLogTerm: prevTerm,
		Entries:      n.log.Entries(next, n.log.LastIndex(), n.cfg.MaxBatch),
		LeaderCommit: n.commitIndex}}
}

func (n *Node) broadcast(k Kind, term Term) []Action {
	var out []Action
	for _, p := range n.members {
		if p == n.cfg.ID {
			continue
		}
		out = append(out, Send{Message{Kind: k, From: n.cfg.ID, To: p, Term: term,
			LastLogIndex: n.log.LastIndex(), LastLogTerm: n.log.LastTerm()}})
	}
	return out
}

func (n *Node) recv(m Message) []Action {
	var out []Action
	// A server outside our configuration cannot disturb us: no vote request
	// of its, real or pre, may even move our term (thesis, section 4.2.3).
	if (m.Kind == MsgVote || m.Kind == MsgPreVote) && !n.isMember(m.From) {
		return nil
	}
	// With leases on, a server that has heard from a leader within the
	// shortest possible election timeout must not help depose it, or the
	// leader's lease would be a lie (thesis, section 6.4.1 and 4.2.3). It
	// ignores the request without even adopting its term. A server that has just
	// started (n.now counts ticks since then) may have promised a leader before
	// a crash and has forgotten who, so it keeps quiet for a whole timeout too.
	if m.Kind == MsgVote && n.cfg.LeaseTicks > 0 && n.role == Follower && ((n.leader != 0 && n.electionElapsed < n.cfg.ElectionTimeout) || n.now < int64(n.cfg.ElectionTimeout)) {
		return nil
	}
	// Pre-vote messages carry a hypothetical term and must never change ours.
	isPre := m.Kind == MsgPreVote || m.Kind == MsgPreVoteReply
	if m.Term > n.term && !isPre {
		out = append(out, n.becomeFollower(m.Term)...)
	}
	switch m.Kind {
	case MsgVote:
		out = append(out, n.handleVote(m)...)
	case MsgPreVote:
		out = append(out, n.handlePreVote(m)...)
	case MsgVoteReply:
		out = append(out, n.handleVoteReply(m)...)
	case MsgPreVoteReply:
		out = append(out, n.handlePreVoteReply(m)...)
	case MsgAppend:
		out = append(out, n.handleAppend(m)...)
	case MsgAppendReply:
		out = append(out, n.handleAppendReply(m)...)
	case MsgInstallSnapshot:
		out = append(out, n.handleInstallSnapshot(m)...)
	}
	return out
}

// becomeFollower adopts a newer term and forgets the vote (paper figure 2,
// "all servers"). The new durable state is returned as an action.
func (n *Node) becomeFollower(t Term) []Action {
	out := n.failReads()
	n.role, n.term, n.votedFor, n.leader, n.votes = Follower, t, 0, 0, nil
	n.resetElectionTimer()
	return append(out, PersistState{Term: n.term, VotedFor: 0})
}

func (n *Node) handleVote(m Message) []Action {
	grant := m.Term == n.term &&
		(n.votedFor == 0 || n.votedFor == m.From) &&
		n.log.UpToDate(m.LastLogTerm, m.LastLogIndex)
	var out []Action
	if grant {
		if n.votedFor != m.From {
			n.votedFor = m.From
			out = append(out, PersistState{Term: n.term, VotedFor: n.votedFor})
		}
		n.electionElapsed = 0 // a granted vote counts as hearing from a viable leader
	}
	return append(out, Send{Message{Kind: MsgVoteReply, From: n.cfg.ID, To: m.From, Term: n.term, Granted: grant}})
}

// handlePreVote answers without changing any state. It grants only if the
// candidate's term is ahead of ours, its log is up to date, and we have not
// heard from a leader recently: a healthy cluster refuses to be disturbed.
func (n *Node) handlePreVote(m Message) []Action {
	heardLeader := n.role == Leader || (n.leader != 0 && n.electionElapsed < n.electionTimeout)
	grant := m.Term > n.term && !heardLeader && n.log.UpToDate(m.LastLogTerm, m.LastLogIndex)
	return []Action{Send{Message{Kind: MsgPreVoteReply, From: n.cfg.ID, To: m.From, Term: m.Term, Granted: grant}}}
}

func (n *Node) handlePreVoteReply(m Message) []Action {
	if n.role != PreCandidate || m.Term != n.term+1 || !n.isMember(m.From) {
		return nil // stale reply from an earlier attempt
	}
	if m.Granted {
		n.votes[m.From] = true
	}
	if len(n.votes) >= n.quorum() {
		return n.campaign()
	}
	return nil
}

func (n *Node) handleVoteReply(m Message) []Action {
	if n.role != Candidate || m.Term != n.term || !n.isMember(m.From) {
		return nil
	}
	if m.Granted {
		n.votes[m.From] = true
	}
	if len(n.votes) >= n.quorum() {
		return n.becomeLeader()
	}
	return nil
}

// handleAppend is the follower side of log replication (paper figure 2).
func (n *Node) handleAppend(m Message) []Action {
	reply := Message{Kind: MsgAppendReply, From: n.cfg.ID, To: m.From, Term: n.term, PrevLogIndex: m.PrevLogIndex, Seq: m.Seq}
	if m.Term < n.term {
		return []Action{Send{reply}} // stale leader: our higher term tells it to step down
	}
	if n.role == Leader {
		return nil // two leaders in one term would break safety; never happens, the simulator checks
	}
	n.role, n.leader, n.votes = Follower, m.From, nil
	n.electionElapsed = 0

	// Entries we compacted are committed, so the leader's copy equals ours:
	// skip the part of the message that lies inside the snapshot.
	entries, prev, prevTerm := m.Entries, m.PrevLogIndex, m.PrevLogTerm
	if prev < n.log.Offset() {
		skip := min(int(n.log.Offset()-prev), len(entries))
		entries, prev = entries[skip:], prev+Index(skip)
		if prev < n.log.Offset() {
			// Nothing in the message reaches past the snapshot. It proves a
			// match only up to where it ends, which is all we claim.
			reply.Granted, reply.MatchIndex = true, prev
			return []Action{Send{reply}}
		}
		prevTerm, _ = n.log.Term(prev)
	}

	// The log must contain the entry just before the new ones, with the same term.
	if t, ok := n.log.Term(prev); !ok {
		reply.Hint = n.log.LastIndex() + 1
		return []Action{Send{reply}}
	} else if t != prevTerm {
		reply.Hint = n.log.FirstIndexOfTerm(t, prev)
		return []Action{Send{reply}}
	}

	// Skip entries we already hold. Truncate only at the first real conflict,
	// so a delayed or duplicated message can never delete entries that a newer
	// message already delivered.
	var out []Action
	for i, e := range entries {
		if t, ok := n.log.Term(e.Index); ok && t == e.Term {
			continue
		}
		after := e.Index - 1
		n.log.Truncate(after)
		rest := CloneEntries(entries[i:])
		n.log.entries = append(n.log.entries, rest...)
		out = append(out, AppendLog{After: after, Entries: CloneEntries(rest)})
		n.refreshConfig() // entries that carry a configuration were dropped or added
		break
	}
	match := m.PrevLogIndex + Index(len(m.Entries))
	// Only entries covered by this message are known to equal the leader's;
	// anything beyond may be a stale tail from an older term.
	if c := min(m.LeaderCommit, match); c > n.commitIndex {
		n.commitIndex = c // never moves backwards, even if a stale message arrives
	}
	out = append(out, n.advanceCommit()...)
	reply.Granted, reply.MatchIndex = true, match
	return append(out, Send{reply})
}

func (n *Node) handleAppendReply(m Message) []Action {
	if n.role != Leader || m.Term != n.term {
		return nil
	}
	p := m.From
	// Any reply in our term, accepting or rejecting, shows p still follows us
	// and so that no newer leader had reached p when it sent the reply.
	acked := m.Seq > n.acked[p] && m.Seq <= n.round
	if acked {
		n.acked[p] = m.Seq
		if t, ok := n.roundAt[m.Seq]; ok {
			if old, seen := n.heard[p]; !seen || t > old {
				n.heard[p] = t
			}
		}
	}
	if m.Granted {
		if m.MatchIndex <= n.matchIndex[p] {
			if acked {
				return n.serviceReads() // a plain heartbeat answer still confirms leadership
			}
			return nil // duplicate or stale acknowledgement: nothing learned
		}
		n.matchIndex[p] = m.MatchIndex
		n.nextIndex[p] = max(n.nextIndex[p], m.MatchIndex+1)
		out := n.advanceCommit()                                     // also lets waiting reads go on
		if n.role == Leader && n.nextIndex[p] <= n.log.LastIndex() { // we may have stepped down in advanceCommit
			out = append(out, n.replicateTo(p)) // more to send: keep the pipe moving
		}
		return out
	}
	// Rejected. Act only on the rejection of the request we are currently
	// waiting on: a duplicate or delayed one would otherwise push nextIndex
	// back again and multiply retransmissions.
	if m.PrevLogIndex != n.nextIndex[p]-1 {
		if acked {
			return n.serviceReads()
		}
		return nil
	}
	next := min(n.nextIndex[p]-1, m.Hint)
	n.nextIndex[p] = max(next, n.matchIndex[p]+1, 1)
	return append(n.serviceReadsIf(acked), n.replicateTo(p))
}

// serviceReadsIf is serviceReads when a new answer arrived, else nothing.
func (n *Node) serviceReadsIf(acked bool) []Action {
	if acked {
		return n.serviceReads()
	}
	return nil
}

// handleInstallSnapshot is the follower side of snapshot transfer (paper
// figure 13, with the whole snapshot in one message). A snapshot that does not
// go beyond what we have committed teaches us nothing and is just
// acknowledged. Otherwise it is saved, the state machine is told to load it,
// and the log is cut: entries after the snapshot are kept only if our log has
// the snapshot's last entry, since then log matching says they agree with the
// leader's.
func (n *Node) handleInstallSnapshot(m Message) []Action {
	reply := Message{Kind: MsgAppendReply, From: n.cfg.ID, To: m.From, Term: n.term, Seq: m.Seq}
	if m.Term < n.term {
		return []Action{Send{reply}}
	}
	if n.role == Leader {
		return nil
	}
	n.role, n.leader, n.votes = Follower, m.From, nil
	n.electionElapsed = 0
	snap := m.Snapshot
	reply.Granted, reply.MatchIndex = true, snap.Index
	if snap.Index <= n.commitIndex {
		return []Action{Send{reply}} // committed entries are the same everywhere
	}
	snap = snap.Clone()
	n.snap = snap
	n.log.CompactTo(snap.Index, snap.Term)
	n.refreshConfig()
	n.commitIndex, n.applied = snap.Index, snap.Index
	return []Action{SaveSnapshot{snap.Clone()}, RestoreSnapshot{snap.Clone()}, Send{reply}}
}
