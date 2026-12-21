package raft

import "fmt"

// Config holds the settings of a node.
type Config struct {
	ID    ID
	Peers []ID // every server in the cluster, including this one

	// Durable is the state read back from disk on restart (zero on first boot).
	Durable PersistState

	// ElectionTimeout is the base number of ticks without hearing from a
	// leader before starting an election; the actual timeout is drawn from
	// [ElectionTimeout, 2*ElectionTimeout). Default 10.
	ElectionTimeout int
	// HeartbeatInterval is how often a leader sends heartbeats, in ticks.
	// It must be well below ElectionTimeout. Default 2.
	HeartbeatInterval int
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
	n := &Node{cfg: cfg, term: cfg.Durable.Term, votedFor: cfg.Durable.VotedFor}
	n.resetElectionTimer()
	return n, nil
}

// Role, Term, VotedFor and Leader expose state for tests and the simulator's checks.
func (n *Node) Role() Role   { return n.role }
func (n *Node) Term() Term   { return n.term }
func (n *Node) VotedFor() ID { return n.votedFor }
func (n *Node) Leader() ID   { return n.leader }
func (n *Node) Log() *Log    { return &n.log }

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
			return n.broadcastAppend()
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

func (n *Node) becomeLeader() []Action {
	n.role, n.leader, n.votes = Leader, n.cfg.ID, nil
	n.heartbeatElapsed = 0
	return n.broadcastAppend()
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

func (n *Node) broadcastAppend() []Action { return n.broadcast(MsgAppend, n.term) }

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

// handleAppend processes a leader's heartbeat.
func (n *Node) handleAppend(m Message) []Action {
	reply := Send{Message{Kind: MsgAppendReply, From: n.cfg.ID, To: m.From, Term: n.term}}
	if m.Term < n.term {
		return []Action{reply} // stale leader: our higher term tells it to step down
	}
	if n.role == Leader {
		return nil // two leaders in one term would break safety; never happens, the simulator checks
	}
	n.role, n.leader, n.votes = Follower, m.From, nil
	n.electionElapsed = 0
	reply.Msg.Granted = true
	return []Action{reply}
}
