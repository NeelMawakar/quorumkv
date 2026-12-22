package raft

import (
	"reflect"
	"testing"
)

func entries(terms ...Term) []Entry {
	var es []Entry
	for i, t := range terms {
		es = append(es, Entry{Term: t, Index: Index(i + 1), Data: []byte{byte(i + 1)}})
	}
	return es
}

func nodeWithLog(t *testing.T, id ID, term Term, es []Entry) *Node {
	t.Helper()
	n, err := New(Config{ID: id, Peers: []ID{1, 2, 3}, MaxBatch: 3, Durable: Durable{PersistState: PersistState{Term: term}, Log: es}})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func lastReply(t *testing.T, acts []Action) Message {
	t.Helper()
	for i := len(acts) - 1; i >= 0; i-- {
		if s, ok := acts[i].(Send); ok && s.Msg.Kind == MsgAppendReply {
			return s.Msg
		}
	}
	t.Fatal("no append reply")
	return Message{}
}

func appendMsg(term Term, prevIdx Index, prevTerm Term, commit Index, es ...Entry) Recv {
	return Recv{Message{Kind: MsgAppend, From: 1, To: 2, Term: term, PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, Entries: es, LeaderCommit: commit}}
}

func TestFollowerAppendsAndPersistsBeforeReplying(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	acts := n.Step(appendMsg(1, 0, 0, 0, entries(1, 1)...))
	if _, ok := acts[0].(AppendLog); !ok {
		t.Fatalf("first action must persist the log, got %T", acts[0])
	}
	if r := lastReply(t, acts); !r.Granted || r.MatchIndex != 2 {
		t.Fatalf("reply %+v", r)
	}
	if n.Log().LastIndex() != 2 {
		t.Fatal("entries not appended")
	}
}

func TestFollowerRejectsMissingPrevWithHint(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1, 1))
	r := lastReply(t, n.Step(appendMsg(1, 5, 1, 0)))
	if r.Granted || r.Hint != 3 {
		t.Fatalf("log shorter than prev: want hint 3, got %+v", r)
	}
}

func TestFollowerRejectsTermMismatchWithFirstIndexOfThatTerm(t *testing.T) {
	n := nodeWithLog(t, 3, 3, entries(1, 2, 2, 2))
	r := lastReply(t, n.Step(appendMsg(3, 4, 3, 0)))
	if r.Granted || r.Hint != 2 {
		t.Fatalf("want hint 2 (first index of term 2), got %+v", r)
	}
}

func TestConflictingSuffixIsReplaced(t *testing.T) {
	n := nodeWithLog(t, 2, 2, entries(1, 1, 2, 2))
	acts := n.Step(appendMsg(3, 2, 1, 0, Entry{Term: 3, Index: 3, Data: []byte("new")}))
	var al AppendLog
	for _, a := range acts {
		if x, ok := a.(AppendLog); ok {
			al = x
		}
	}
	if al.After != 2 || len(al.Entries) != 1 {
		t.Fatalf("append-log %+v", al)
	}
	if n.Log().LastIndex() != 3 || n.Log().LastTerm() != 3 {
		t.Fatal("conflicting entries 3,4 should be replaced by one entry of term 3")
	}
}

// A delayed, shorter copy of an older message must not remove entries that a
// newer message already delivered (paper figure 2, rule 3's "if an existing
// entry conflicts" means conflicts only).
func TestStaleDuplicateDoesNotTruncate(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	n.Step(appendMsg(1, 0, 0, 0, entries(1, 1, 1)...))
	acts := n.Step(appendMsg(1, 0, 0, 0, entries(1)...)) // old message arrives late
	if n.Log().LastIndex() != 3 {
		t.Fatalf("log shrank to %d", n.Log().LastIndex())
	}
	for _, a := range acts {
		if _, bad := a.(AppendLog); bad {
			t.Fatal("rewrote the log for entries already held")
		}
	}
	if r := lastReply(t, acts); r.MatchIndex != 1 {
		t.Fatalf("must only claim what this message proves: %+v", r)
	}
}

// The commit index may not run past what the message proved: a stale tail
// beyond it might belong to an old leader.
func TestCommitIsCappedAtLastNewEntry(t *testing.T) {
	n := nodeWithLog(t, 2, 2, entries(1, 1, 2, 2)) // entries 3,4 are an unverified tail
	acts := n.Step(appendMsg(3, 2, 1, 4))
	if n.CommitIndex() != 2 {
		t.Fatalf("commit index %d, want 2", n.CommitIndex())
	}
	var got []Entry
	for _, a := range acts {
		if c, ok := a.(Committed); ok {
			got = append(got, c.Entries...)
		}
	}
	if len(got) != 2 || got[1].Index != 2 {
		t.Fatalf("committed %+v", got)
	}
}

func TestCommittedEntriesAreDeliveredOnce(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	n.Step(appendMsg(1, 0, 0, 0, entries(1, 1)...))
	a1 := n.Step(appendMsg(1, 2, 1, 2))
	a2 := n.Step(appendMsg(1, 2, 1, 2))
	count := func(as []Action) (c int) {
		for _, a := range as {
			if x, ok := a.(Committed); ok {
				c += len(x.Entries)
			}
		}
		return
	}
	if count(a1) != 2 || count(a2) != 0 {
		t.Fatalf("delivered %d then %d", count(a1), count(a2))
	}
}

func TestStaleLeaderGetsRejection(t *testing.T) {
	n := nodeWithLog(t, 2, 5, nil)
	r := lastReply(t, n.Step(appendMsg(4, 0, 0, 0)))
	if r.Granted || r.Term != 5 {
		t.Fatalf("%+v", r)
	}
}

func leaderOf3(t *testing.T, prior []Entry, term Term) (*Node, []Action) {
	t.Helper()
	n := nodeWithLog(t, 1, term-1, prior)
	n.role = PreCandidate
	n.votes = map[ID]bool{1: true, 2: true}
	acts := n.campaign() // term becomes `term`; one peer vote is not a quorum yet
	acts = append(acts, n.Step(Recv{Message{Kind: MsgVoteReply, From: 2, To: 1, Term: term, Granted: true}})...)
	if n.Role() != Leader {
		t.Fatal("not leader")
	}
	return n, acts
}

func TestNewLeaderAppendsNoOpAndPersistsItFirst(t *testing.T) {
	n, acts := leaderOf3(t, entries(1, 1), 2)
	if n.Log().LastIndex() != 3 || n.Log().LastTerm() != 2 {
		t.Fatal("no-op missing")
	}
	var al AppendLog
	var sends []Message
	seenAppend := false
	for _, a := range acts {
		switch a := a.(type) {
		case AppendLog:
			al, seenAppend = a, true
		case Send:
			if a.Msg.Kind == MsgAppend {
				if !seenAppend {
					t.Fatal("append sent before the no-op was persisted")
				}
				sends = append(sends, a.Msg)
			}
		}
	}
	if al.After != 2 || al.Entries[0].Data != nil {
		t.Fatalf("persisted %+v", al)
	}
	if len(sends) != 2 || sends[0].PrevLogIndex != 2 || len(sends[0].Entries) != 1 {
		t.Fatalf("sends %+v", sends)
	}
}

func TestProposeOnFollowerIsIgnored(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	if acts := n.Step(Propose{Data: []byte("x")}); acts != nil || n.Log().LastIndex() != 0 {
		t.Fatal("follower accepted a proposal")
	}
}

func TestProposeEmptyDataIsNotConfusedWithNoOp(t *testing.T) {
	n, _ := leaderOf3(t, nil, 1)
	n.Step(Propose{Data: nil})
	if n.log.entries[1].Data == nil {
		t.Fatal("client entry with empty data became a no-op")
	}
}

// Paper figure 8: an entry from an old term replicated on a majority is not
// committed by counting replicas; it commits only along with a current-term entry.
func TestLeaderDoesNotCommitOldTermEntryByCounting(t *testing.T) {
	n, _ := leaderOf3(t, entries(1, 2), 4)
	// Peer 2 acknowledges up to index 2 (the old-term entry) but not the no-op.
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 4, Granted: true, MatchIndex: 2}})
	if n.CommitIndex() != 0 {
		t.Fatalf("committed index %d from an earlier term by counting replicas", n.CommitIndex())
	}
	acts := n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 4, Granted: true, MatchIndex: 3}})
	if n.CommitIndex() != 3 {
		t.Fatalf("commit index %d, want 3", n.CommitIndex())
	}
	delivered := 0
	for _, a := range acts {
		if c, ok := a.(Committed); ok {
			delivered += len(c.Entries)
		}
	}
	if delivered != 3 {
		t.Fatalf("delivered %d entries, want 3", delivered)
	}
}

func TestLeaderBacksUpOnRejectionAndResendsInBatches(t *testing.T) {
	n, _ := leaderOf3(t, entries(1, 1, 1, 1, 1), 2) // log of 6 with the no-op
	acts := n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, PrevLogIndex: 5, Hint: 1}})
	m := acts[0].(Send).Msg
	if m.PrevLogIndex != 0 || len(m.Entries) != 3 { // MaxBatch is 3
		t.Fatalf("retry %+v", m)
	}
	// Accepting the first batch makes the leader send the next straight away.
	acts = n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, Granted: true, MatchIndex: 3}})
	var next Message
	for _, a := range acts {
		if s, ok := a.(Send); ok {
			next = s.Msg
		}
	}
	if next.PrevLogIndex != 3 || len(next.Entries) != 3 {
		t.Fatalf("next batch %+v", next)
	}
}

// A delayed rejection must not move nextIndex below what the follower has
// already acknowledged.
func TestDelayedRejectionCannotUndoProgress(t *testing.T) {
	n, _ := leaderOf3(t, entries(1, 1), 2)
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, Granted: true, MatchIndex: 3}})
	if acts := n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, PrevLogIndex: 1, Hint: 1}}); len(acts) != 0 {
		t.Fatalf("a rejection of an old request caused action %+v", acts)
	}
	if n.nextIndex[2] != 4 {
		t.Fatalf("nextIndex regressed to %d", n.nextIndex[2])
	}
}

func TestLeaderStepsDownOnHigherTermReply(t *testing.T) {
	n, _ := leaderOf3(t, nil, 2)
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: 9}})
	if n.Role() != Follower || n.Term() != 9 {
		t.Fatalf("role %v term %d", n.Role(), n.Term())
	}
}

func TestSingleServerCommitsImmediately(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1}})
	for i := 0; i < 20 && n.Role() != Leader; i++ {
		n.Step(Tick{})
	}
	acts := n.Step(Propose{Data: []byte("a")})
	var got []Entry
	for _, a := range acts {
		if c, ok := a.(Committed); ok {
			got = c.Entries
		}
	}
	if len(got) != 1 || string(got[0].Data) != "a" {
		t.Fatalf("committed %+v", got)
	}
}

func TestSentEntriesDoNotAliasTheLog(t *testing.T) {
	n, acts := leaderOf3(t, entries(1), 2)
	var sent []Entry
	for _, a := range acts {
		if s, ok := a.(Send); ok && s.Msg.Kind == MsgAppend {
			sent = s.Msg.Entries
			break
		}
	}
	want := append([]Entry(nil), sent...)
	n.Log().Truncate(0)
	n.Log().Append(9, []byte("zzz"))
	if !reflect.DeepEqual(sent, want) {
		t.Fatal("message entries changed when the log was rewritten")
	}
}

func TestNewRejectsMalformedDurableLog(t *testing.T) {
	bad := [][]Entry{
		{{Term: 1, Index: 2}},
		{{Term: 2, Index: 1}, {Term: 1, Index: 2}},
	}
	for _, l := range bad {
		if _, err := New(Config{ID: 1, Peers: []ID{1}, Durable: Durable{Log: l}}); err == nil {
			t.Fatalf("accepted %+v", l)
		}
	}
}

func TestDuplicateRejectionIsIgnored(t *testing.T) {
	n, _ := leaderOf3(t, entries(1, 1, 1), 2) // next[2] = 4, so prev = 3
	rej := Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, PrevLogIndex: 3, Hint: 2}}
	if len(n.Step(rej)) != 1 || n.nextIndex[2] != 2 {
		t.Fatalf("first rejection: next=%d", n.nextIndex[2])
	}
	if acts := n.Step(rej); len(acts) != 0 || n.nextIndex[2] != 2 {
		t.Fatalf("duplicate rejection moved nextIndex to %d / acted %v", n.nextIndex[2], acts)
	}
}

func TestDuplicateAckDoesNotResend(t *testing.T) {
	n, _ := leaderOf3(t, nil, 2)
	ack := Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, Granted: true, MatchIndex: 1}}
	n.Step(ack)
	if acts := n.Step(ack); len(acts) != 0 {
		t.Fatalf("duplicate ack caused %v", acts)
	}
}

func TestCommitIndexNeverMovesBackwards(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1, 1, 1, 1))
	n.Step(appendMsg(1, 0, 0, 4, entries(1, 1, 1, 1)...))
	if n.CommitIndex() != 4 {
		t.Fatal("setup")
	}
	n.Step(appendMsg(1, 0, 0, 4, entries(1)...)) // old, short message with a high commit
	if n.CommitIndex() != 4 {
		t.Fatalf("commit index fell to %d", n.CommitIndex())
	}
}

func TestLogOwnsItsBytes(t *testing.T) {
	n, _ := leaderOf3(t, nil, 1)
	buf := []byte("abc")
	acts := n.Step(Propose{Data: buf})
	buf[0] = 'X'
	if string(n.log.entries[1].Data) != "abc" {
		t.Fatal("log aliases the caller's buffer")
	}
	for _, a := range acts {
		if al, ok := a.(AppendLog); ok && string(al.Entries[0].Data) != "abc" {
			t.Fatal("persisted entry aliases the caller's buffer")
		}
	}
}
