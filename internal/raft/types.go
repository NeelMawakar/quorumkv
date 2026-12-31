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
// An entry with a non-empty Conf is a membership change: it carries the
// complete new list of servers, has nil Data, and takes effect on a server as
// soon as the entry is in its log, committed or not (Ongaro's thesis, ch. 4).
// State machines ignore it like a no-op.
type Entry struct {
	Term  Term
	Index Index
	Data  []byte
	Conf  []ID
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

	// Seq numbers the leader's broadcast rounds. Followers copy it into their
	// replies, so the leader knows which of its messages an acknowledgement
	// answers (see ReadIndex). It means nothing to a follower.
	Seq uint64

	// InstallSnapshot: the leader's snapshot. Its Data is shared between
	// copies of the message and must never be modified by anyone.
	Snapshot Snapshot
}

// Snapshot is the state machine's state after applying every entry up to and
// including Index, whose entry had term Term. Data is opaque to consensus.
// Index 0 means "no snapshot".
type Snapshot struct {
	Index Index
	Term  Term
	Data  []byte
	// Conf is the cluster configuration in force at Index, so that a server
	// can learn the membership from a snapshot after the entries that set it
	// were compacted. Empty means the configuration the node started with.
	Conf []ID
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
	MsgInstallSnapshot // a follower too far behind for the log gets the snapshot; it answers with MsgAppendReply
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
	case MsgInstallSnapshot:
		return "InstallSnapshot"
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

// Compact tells the node that the state machine has made a snapshot, Data, of
// its state after applying every entry up to Index. Index must have been
// delivered through Committed already. The node then drops the log through
// Index. The state machine, not consensus, decides when to do this and what
// the bytes mean.
type Compact struct {
	Index Index
	Data  []byte
}

// ReadIndex asks a leader for a linearizable read that skips the log
// (Ongaro's thesis, section 6.4). ID is the caller's name for the request. The
// node answers with ReadReady once it has confirmed, with a round of
// heartbeats, that it is still the leader and has noted the commit index; or
// with ReadFailed if it is not the leader or loses leadership first. Calling it
// again with an ID still waiting is a caller bug.
type ReadIndex struct{ ID uint64 }

// CancelRead withdraws a ReadIndex request that has not been answered. Nothing
// is emitted for it afterwards. Unknown IDs are ignored.
type CancelRead struct{ ID uint64 }

func (CancelRead) isEvent() {}
func (Tick) isEvent()       {}
func (ReadIndex) isEvent()  {}
func (Recv) isEvent()       {}
func (Propose) isEvent()    {}
func (Compact) isEvent()    {}

// ChangeConfig asks a leader to move to a new list of servers. It must add or
// remove exactly one server; see Node.CheckChange for the other conditions. A
// request that cannot be accepted is ignored, so callers check first and
// retry later.
type ChangeConfig struct{ Peers []ID }

func (ChangeConfig) isEvent() {}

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

// SaveSnapshot asks the environment to store the snapshot durably and then
// discard every log entry up to Snapshot.Index (entries after it stay if the
// log has one at that index with Snapshot.Term, otherwise the whole log goes).
// It obeys the same ordering rule as PersistState: an acknowledgement that
// depends on it must not leave first. Writing the snapshot and dropping the
// prefix must be one atomic step, or a crash could lose entries that no
// snapshot covers.
type SaveSnapshot struct{ Snapshot Snapshot }

// RestoreSnapshot tells the state machine to throw away its state and load
// the snapshot. It is issued when a leader sends a snapshot that is ahead of
// everything this server has applied.
type RestoreSnapshot struct{ Snapshot Snapshot }

// Durable is everything a server finds on disk when it starts. Log holds the
// entries after Snapshot.Index (all of them when there is no snapshot). A
// restarted server's state machine must first be restored from Snapshot; the
// node then resumes delivering entries from Snapshot.Index+1.
type Durable struct {
	PersistState
	Snapshot Snapshot
	Log      []Entry
}

// Clone returns a deep copy that shares no memory with d.
func (d Durable) Clone() Durable {
	d.Log = CloneEntries(d.Log)
	d.Snapshot = d.Snapshot.Clone()
	return d
}

// Clone returns a copy that shares no memory with s.
func (s Snapshot) Clone() Snapshot {
	if s.Data != nil {
		s.Data = append([]byte{}, s.Data...)
	}
	s.Conf = append([]ID(nil), s.Conf...)
	return s
}

// ReadReady says the read named ID may now be answered from the state machine
// once it has applied every entry through Index. The core orders actions, so
// the Committed actions that bring the machine that far come earlier in the
// same list or in an earlier one: an environment that applies Committed
// immediately can answer at once.
type ReadReady struct {
	ID    uint64
	Index Index
	Lease bool // answered from the leader's lease, with no round of messages
}

// ReadFailed says the read named ID cannot be answered by this node: it is not
// the leader, or it stopped being one. The caller retries elsewhere.
type ReadFailed struct{ ID uint64 }

func (ReadReady) isAction()       {}
func (ReadFailed) isAction()      {}
func (Send) isAction()            {}
func (PersistState) isAction()    {}
func (AppendLog) isAction()       {}
func (Committed) isAction()       {}
func (SaveSnapshot) isAction()    {}
func (RestoreSnapshot) isAction() {}

// CloneEntries deep-copies entries, including their Data, keeping nil as nil.
func CloneEntries(es []Entry) []Entry {
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = e
		if e.Data != nil {
			out[i].Data = append([]byte{}, e.Data...)
		}
		if e.Conf != nil {
			out[i].Conf = append([]ID{}, e.Conf...)
		}
	}
	return out
}
