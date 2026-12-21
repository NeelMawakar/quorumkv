package raft

import "fmt"

// Config holds the static settings of a node.
type Config struct {
	ID    ID
	Peers []ID // every server in the cluster, including this one

	// Durable is the state read back from disk on restart (zero on first boot).
	Durable PersistState
}

// Node is one Raft server's consensus state. It is not safe for concurrent
// use; the environment calls Step from a single goroutine.
type Node struct {
	cfg Config

	role     Role
	term     Term
	votedFor ID
	log      Log
}

// New creates a follower in term 0 with an empty log.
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
	return &Node{cfg: cfg, term: cfg.Durable.Term, votedFor: cfg.Durable.VotedFor}, nil
}

// Role, Term and VotedFor expose state for tests and for the simulator's checks.
func (n *Node) Role() Role   { return n.role }
func (n *Node) Term() Term   { return n.term }
func (n *Node) VotedFor() ID { return n.votedFor }
func (n *Node) Log() *Log    { return &n.log }

// Step applies one event and returns the actions to perform, in order.
// It is deterministic: the same node state and event always give the same result.
func (n *Node) Step(ev Event) []Action {
	switch e := ev.(type) {
	case Tick:
		return nil // timers arrive with elections
	case Recv:
		return n.recv(e.Msg)
	}
	panic(fmt.Sprintf("raft: unknown event %T", ev))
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
	}
	return out
}

// becomeFollower adopts a newer term and forgets the vote (paper figure 2,
// "all servers"). The new durable state is returned as an action.
func (n *Node) becomeFollower(t Term) []Action {
	n.role, n.term, n.votedFor = Follower, t, 0
	return []Action{PersistState{Term: n.term, VotedFor: 0}}
}

func (n *Node) handleVote(m Message) []Action {
	grant := m.Term == n.term &&
		(n.votedFor == 0 || n.votedFor == m.From) &&
		n.log.UpToDate(m.LastLogTerm, m.LastLogIndex)
	var out []Action
	if grant && n.votedFor != m.From {
		n.votedFor = m.From
		out = append(out, PersistState{Term: n.term, VotedFor: n.votedFor})
	}
	return append(out, Send{Message{Kind: MsgVoteReply, From: n.cfg.ID, To: m.From, Term: n.term, Granted: grant}})
}

// handlePreVote answers without changing any state: it grants when the
// candidate's term could win and its log is up to date.
func (n *Node) handlePreVote(m Message) []Action {
	grant := m.Term > n.term && n.log.UpToDate(m.LastLogTerm, m.LastLogIndex)
	return []Action{Send{Message{Kind: MsgPreVoteReply, From: n.cfg.ID, To: m.From, Term: m.Term, Granted: grant}}}
}
