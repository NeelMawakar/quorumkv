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

// Entry is one log record. Data is opaque to consensus. An entry with nil
// Data is the no-op a new leader appends so it can commit older entries.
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

	// Append: where the entries attach, the entries, and the leader's commit index.
	PrevLogIndex Index
	PrevLogTerm  Term
	Entries      []Entry
	LeaderCommit Index

	// Responses. For an Append reply, Granted says the entries were accepted
	// and MatchIndex is the highest index now known to equal the leader's log.
	// On rejection Hint is where the leader should retry from.
	Granted    bool
	MatchIndex Index
	Hint       Index
}

// Kind identifies the RPC.
type Kind uint8

const (
	MsgVote Kind = iota + 1
	MsgVoteReply
	MsgPreVote
	MsgPreVoteReply
	MsgAppend // heartbeat and log replication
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

// Propose asks the node to append a command to the replicated log. Only a
// leader accepts it; anyone else ignores it and the client must retry elsewhere.
type Propose struct{ Data []byte }

func (Tick) isEvent()    {}
func (Recv) isEvent()    {}
func (Propose) isEvent() {}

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

// AppendLog asks the environment to make the log stable: drop every entry
// after index After, then append Entries. It obeys the same ordering rule as
// PersistState: a follower's acknowledgement must not leave before it.
type AppendLog struct {
	After   Index
	Entries []Entry
}

// Committed hands entries that are now committed, in order and exactly once
// per process lifetime, to the state machine. A restarted server replays from
// index 1 as it re-learns the commit index.
type Committed struct{ Entries []Entry }

// Durable is everything a server finds on disk when it starts.
type Durable struct {
	PersistState
	Log []Entry
}

// Clone returns a deep copy that shares no memory with d.
func (d Durable) Clone() Durable {
	d.Log = CloneEntries(d.Log)
	return d
}

func (Send) isAction()         {}
func (PersistState) isAction() {}
func (AppendLog) isAction()    {}
func (Committed) isAction()    {}

// CloneEntries deep-copies entries, including their Data, keeping nil as nil.
func CloneEntries(es []Entry) []Entry {
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = e
		if e.Data != nil {
			out[i].Data = append([]byte{}, e.Data...)
		}
	}
	return out
}
