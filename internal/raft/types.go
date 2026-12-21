// Package raft is the consensus core of quorumkv.
//
// It follows Ongaro and Ousterhout, "In Search of an Understandable Consensus
// Algorithm (Extended Version)", 2014. The core performs no I/O and reads no
// clock or random source: a caller feeds it Events through Node.Step and
// carries out the Actions it returns. That is what lets the simulator replay
// any run exactly from a seed.
package raft

import "fmt"

// ID names a server. Zero is reserved to mean "none".
type ID uint64

// Term is a Raft term; Index is a position in the log, starting at 1.
type (
	Term  uint64
	Index uint64
)

// Role is the state a server is in.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Entry is one log record. Data is opaque to consensus.
type Entry struct {
	Term  Term
	Index Index
	Data  []byte
}

// Message is a peer-to-peer RPC from the paper. Responses reuse the same
// struct with Reply set, so a message is plain data that can be copied freely.
type Message struct {
	Kind Kind
	From ID
	To   ID
	Term Term

	// RequestVote (and pre-vote): the candidate's last log position.
	LastLogIndex Index
	LastLogTerm  Term

	// Responses.
	Granted bool
}

// Kind identifies the RPC.
type Kind uint8

const (
	MsgVote Kind = iota + 1
	MsgVoteReply
	MsgPreVote
	MsgPreVoteReply
	MsgAppend // leader heartbeat; log entries are added by the replication item
	MsgAppendReply
)

func (k Kind) String() string {
	switch k {
	case MsgVote:
		return "Vote"
	case MsgVoteReply:
		return "VoteReply"
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteReply:
		return "PreVoteReply"
	case MsgAppend:
		return "Append"
	case MsgAppendReply:
		return "AppendReply"
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// Event is something that happens to a node. Exactly one of the concrete
// types below.
type Event interface{ isEvent() }

// Tick says one unit of logical time has passed.
type Tick struct{}

// Recv delivers a message from a peer.
type Recv struct{ Msg Message }

func (Tick) isEvent() {}
func (Recv) isEvent() {}

// Action is something the node asks its environment to do.
type Action interface{ isAction() }

// Send asks the environment to deliver Msg to Msg.To.
type Send struct{ Msg Message }

// PersistState asks the environment to make the durable state (term, vote)
// stable before any Send in the same batch leaves the machine. The actions in
// one Step result are ordered, so the environment obeys this by executing
// them in order.
type PersistState struct {
	Term     Term
	VotedFor ID
}

func (Send) isAction()         {}
func (PersistState) isAction() {}
