package raft

import (
	"fmt"
	"sort"
)

// Config holds the settings of a node.
type Config struct {
	ID    ID
	Peers []ID // every server in the cluster, including this one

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

	commitIndex Index
	applied     Index
	// Leader state, rebuilt on every election.
	nextIndex  map[ID]Index
	matchIndex map[ID]Index

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	votes            map[ID]bool // grants received in the current (pre-)campaign
}

// New creates a follower with an empty log, resuming from cfg.Durable.
func New(cfg Config) (*Node, error) {
	if cfg.ID == 0 {
		return nil, fmt.Errorf("raft: node ID must be non-zero")
	}
	found := false
	seen := map[ID]bool{}
	for _, p := range cfg.Peers {
		if p == 0 || seen[p] {
			return nil, fmt.Errorf("raft: invalid or duplicate peer %d", p)
		}
		seen[p] = true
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
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = 64
	}
	n := &Node{cfg: cfg, term: cfg.Durable.Term, votedFor: cfg.Durable.VotedFor}
	for i, e := range cfg.Durable.Log {
		if e.Index != Index(i+1) || (i > 0 && e.Term < cfg.Durable.Log[i-1].Term) {
			return nil, fmt.Errorf("raft: durable log is not a valid log at position %d", i+1)
		}
		n.log.entries = append(n.log.entries, e)
	}
	n.resetElectionTimer()
	return n, nil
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

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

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
	}
	panic(fmt.Sprintf("raft: unknown event %T", ev))
}

func (n *Node) tick() []Action {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatInterval {
			n.heartbeatElapsed = 0
			return n.replicateAll()
		}
		return nil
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
	n.nextIndex, n.matchIndex = map[ID]Index{}, map[ID]Index{}
	for _, p := range n.cfg.Peers {
		n.nextIndex[p] = n.log.LastIndex() + 1
	}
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
		for _, p := range n.cfg.Peers {
			m = append(m, n.matchIndex[p])
		}
		sort.Slice(m, func(i, j int) bool { return m[i] > m[j] })
		cand := m[n.quorum()-1] // stored on at least a quorum of servers
		if t, _ := n.log.Term(cand); cand > n.commitIndex && t == n.term {
			n.commitIndex = cand
		}
	}
	if n.applied >= n.commitIndex {
		return nil
	}
	es := n.log.Entries(n.applied+1, n.commitIndex, int(n.commitIndex-n.applied))
	n.applied = n.commitIndex
	return []Action{Committed{Entries: es}}
}

func (n *Node) replicateAll() []Action {
	var out []Action
	for _, p := range n.cfg.Peers {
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
	prevTerm, _ := n.log.Term(next - 1)
	return Send{Message{Kind: MsgAppend, From: n.cfg.ID, To: p, Term: n.term,
		PrevLogIndex: next - 1, PrevLogTerm: prevTerm,
		Entries:      n.log.Entries(next, n.log.LastIndex(), n.cfg.MaxBatch),
		LeaderCommit: n.commitIndex}}
}

func (n *Node) broadcast(k Kind, term Term) []Action {
	var out []Action
	for _, p := range n.cfg.Peers {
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
	}
	return out
}

// becomeFollower adopts a newer term and forgets the vote (paper figure 2,
// "all servers"). The new durable state is returned as an action.
func (n *Node) becomeFollower(t Term) []Action {
	n.role, n.term, n.votedFor, n.leader, n.votes = Follower, t, 0, 0, nil
	n.resetElectionTimer()
	return []Action{PersistState{Term: n.term, VotedFor: 0}}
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
	if n.role != PreCandidate || m.Term != n.term+1 {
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
	if n.role != Candidate || m.Term != n.term {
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
	reply := Message{Kind: MsgAppendReply, From: n.cfg.ID, To: m.From, Term: n.term, PrevLogIndex: m.PrevLogIndex}
	if m.Term < n.term {
		return []Action{Send{reply}} // stale leader: our higher term tells it to step down
	}
	if n.role == Leader {
		return nil // two leaders in one term would break safety; never happens, the simulator checks
	}
	n.role, n.leader, n.votes = Follower, m.From, nil
	n.electionElapsed = 0

	// The log must contain the entry just before the new ones, with the same term.
	if t, ok := n.log.Term(m.PrevLogIndex); !ok {
		reply.Hint = n.log.LastIndex() + 1
		return []Action{Send{reply}}
	} else if t != m.PrevLogTerm {
		reply.Hint = n.log.FirstIndexOfTerm(t, m.PrevLogIndex)
		return []Action{Send{reply}}
	}

	// Skip entries we already hold. Truncate only at the first real conflict,
	// so a delayed or duplicated message can never delete entries that a newer
	// message already delivered.
	var out []Action
	for i, e := range m.Entries {
		if t, ok := n.log.Term(e.Index); ok && t == e.Term {
			continue
		}
		after := e.Index - 1
		n.log.Truncate(after)
		rest := CloneEntries(m.Entries[i:])
		n.log.entries = append(n.log.entries, rest...)
		out = append(out, AppendLog{After: after, Entries: CloneEntries(rest)})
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
	if m.Granted {
		if m.MatchIndex <= n.matchIndex[p] {
			return nil // duplicate or stale acknowledgement: nothing learned
		}
		n.matchIndex[p] = m.MatchIndex
		n.nextIndex[p] = max(n.nextIndex[p], m.MatchIndex+1)
		out := n.advanceCommit()
		if n.nextIndex[p] <= n.log.LastIndex() {
			out = append(out, n.replicateTo(p)) // more to send: keep the pipe moving
		}
		return out
	}
	// Rejected. Act only on the rejection of the request we are currently
	// waiting on: a duplicate or delayed one would otherwise push nextIndex
	// back again and multiply retransmissions.
	if m.PrevLogIndex != n.nextIndex[p]-1 {
		return nil
	}
	next := min(n.nextIndex[p]-1, m.Hint)
	n.nextIndex[p] = max(next, n.matchIndex[p]+1, 1)
	return []Action{n.replicateTo(p)}
}
