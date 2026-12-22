package raft

import (
	"bytes"
	"testing"
)

// follower with entries 1..n all committed and delivered, as after a normal run.
func followerCommitted(t *testing.T, terms ...Term) *Node {
	t.Helper()
	n := nodeWithLog(t, 2, terms[len(terms)-1], entries(terms...))
	n.Step(appendMsg(terms[len(terms)-1], Index(len(terms)), terms[len(terms)-1], Index(len(terms))))
	if n.CommitIndex() != Index(len(terms)) {
		t.Fatalf("setup: commit %d", n.CommitIndex())
	}
	return n
}

func TestLogOffsetArithmetic(t *testing.T) {
	var l Log
	for i := 1; i <= 6; i++ {
		l.Append(Term((i+1)/2), []byte{byte(i)}) // terms 1 1 2 2 3 3
	}
	l.CompactTo(4, 2)
	if l.Offset() != 4 || l.LastIndex() != 6 || l.LastTerm() != 3 {
		t.Fatalf("offset %d last %d", l.Offset(), l.LastIndex())
	}
	if term, ok := l.Term(4); !ok || term != 2 {
		t.Fatalf("term at the offset must stay known: %d %v", term, ok)
	}
	if _, ok := l.Term(3); ok {
		t.Fatal("a compacted index has no known term")
	}
	if got := l.Entries(1, 6, 10); len(got) != 2 || got[0].Index != 5 {
		t.Fatalf("Entries must start after the offset: %+v", got)
	}
	if e := l.Append(3, nil); e.Index != 7 {
		t.Fatalf("append index %d", e.Index)
	}
	l.Truncate(5)
	if l.LastIndex() != 5 {
		t.Fatalf("after truncate %d", l.LastIndex())
	}
	if l.FirstIndexOfTerm(3, 5) != 5 { // must not scan into the compacted part
		t.Fatal("FirstIndexOfTerm crossed the offset")
	}
	l.CompactTo(5, 3)
	l.Truncate(5)
	if l.LastIndex() != 5 || len(l.entries) != 0 {
		t.Fatal("compacting the whole log leaves it empty at the offset")
	}
}

func TestCompactToWithADifferentTermDropsTheTail(t *testing.T) {
	var l Log
	l.Append(1, nil)
	l.Append(1, nil)
	l.Append(1, nil)
	l.CompactTo(2, 5) // the snapshot's entry 2 is not ours: nothing after it can be trusted
	if l.LastIndex() != 2 || l.LastTerm() != 5 {
		t.Fatalf("last %d term %d", l.LastIndex(), l.LastTerm())
	}
}

func TestTruncateBelowSnapshotPanics(t *testing.T) {
	var l Log
	l.Append(1, nil)
	l.Append(1, nil)
	l.CompactTo(2, 1)
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	l.Truncate(1)
}

func TestCompactSavesSnapshotAndDropsLog(t *testing.T) {
	n := followerCommitted(t, 1, 1, 2, 2)
	data := []byte("state")
	acts := n.Step(Compact{Index: 3, Data: data})
	data[0] = 'X' // the node must have its own copy
	ss, ok := acts[0].(SaveSnapshot)
	if len(acts) != 1 || !ok || ss.Snapshot.Index != 3 || ss.Snapshot.Term != 2 || string(ss.Snapshot.Data) != "state" {
		t.Fatalf("actions %+v", acts)
	}
	if n.Log().Offset() != 3 || n.Log().LastIndex() != 4 {
		t.Fatalf("offset %d last %d", n.Log().Offset(), n.Log().LastIndex())
	}
	if n.Step(Compact{Index: 2, Data: []byte("old")}) != nil || n.Step(Compact{Index: 3, Data: []byte("again")}) != nil {
		t.Fatal("a snapshot no newer than the last must be ignored")
	}
}

func TestCompactBeyondDeliveredEntriesPanics(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1, 1, 1)) // nothing committed
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	n.Step(Compact{Index: 2, Data: nil})
}

func TestRestartFromSnapshotResumesAfterIt(t *testing.T) {
	d := Durable{PersistState: PersistState{Term: 2}, Snapshot: Snapshot{Index: 10, Term: 2, Data: []byte("s")},
		Log: []Entry{{Term: 2, Index: 11, Data: []byte("a")}, {Term: 2, Index: 12, Data: []byte("b")}}}
	n, err := New(Config{ID: 2, Peers: []ID{1, 2, 3}, Durable: d})
	if err != nil {
		t.Fatal(err)
	}
	if n.CommitIndex() != 10 || n.Log().LastIndex() != 12 || n.Log().Offset() != 10 {
		t.Fatalf("commit %d last %d", n.CommitIndex(), n.Log().LastIndex())
	}
	// Entries 11 and 12 are delivered once the leader says they are committed; 1..10 never again.
	acts := n.Step(appendMsg(2, 12, 2, 12))
	var got []Entry
	for _, a := range acts {
		if c, ok := a.(Committed); ok {
			got = append(got, c.Entries...)
		}
	}
	if len(got) != 2 || got[0].Index != 11 {
		t.Fatalf("delivered %+v", got)
	}
}

func TestNewRejectsLogThatDoesNotFollowTheSnapshot(t *testing.T) {
	for _, d := range []Durable{
		{Snapshot: Snapshot{Index: 5, Term: 1}, Log: []Entry{{Term: 1, Index: 5}}},
		{Snapshot: Snapshot{Index: 5, Term: 1}, Log: []Entry{{Term: 1, Index: 7}}},
		{Snapshot: Snapshot{Index: 5, Term: 3}, Log: []Entry{{Term: 2, Index: 6}}},
	} {
		if _, err := New(Config{ID: 1, Peers: []ID{1}, Durable: d}); err == nil {
			t.Errorf("accepted %+v", d)
		}
	}
}

func installMsg(term Term, idx Index, st Term, data string) Recv {
	return Recv{Message{Kind: MsgInstallSnapshot, From: 1, To: 2, Term: term, Snapshot: Snapshot{Index: idx, Term: st, Data: []byte(data)}}}
}

func TestFollowerInstallsSnapshotAheadOfItsLog(t *testing.T) {
	n := followerCommitted(t, 1, 1)
	acts := n.Step(installMsg(1, 9, 1, "big"))
	if len(acts) != 3 {
		t.Fatalf("actions %+v", acts)
	}
	save, ok1 := acts[0].(SaveSnapshot)
	rest, ok2 := acts[1].(RestoreSnapshot)
	send, ok3 := acts[2].(Send)
	if !ok1 || !ok2 || !ok3 || save.Snapshot.Index != 9 || string(rest.Snapshot.Data) != "big" {
		t.Fatalf("order must be save, restore, reply: %+v", acts)
	}
	if !send.Msg.Granted || send.Msg.MatchIndex != 9 || send.Msg.Kind != MsgAppendReply {
		t.Fatalf("reply %+v", send.Msg)
	}
	if n.Log().LastIndex() != 9 || n.Log().Offset() != 9 || n.CommitIndex() != 9 {
		t.Fatalf("log %d offset %d commit %d", n.Log().LastIndex(), n.Log().Offset(), n.CommitIndex())
	}
	// The next append must attach after the snapshot and be delivered as 10.
	acts = n.Step(appendMsg(1, 9, 1, 10, Entry{Term: 1, Index: 10, Data: []byte("x")}))
	var delivered []Entry
	for _, a := range acts {
		if c, ok := a.(Committed); ok {
			delivered = c.Entries
		}
	}
	if len(delivered) != 1 || delivered[0].Index != 10 {
		t.Fatalf("delivered %+v", delivered)
	}
}

func TestFollowerKeepsLogSuffixWhenItMatchesTheSnapshot(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1, 1, 1, 1, 1)) // nothing committed yet
	acts := n.Step(installMsg(1, 3, 1, "s3"))
	if _, ok := acts[0].(SaveSnapshot); !ok {
		t.Fatalf("%+v", acts)
	}
	if n.Log().LastIndex() != 5 || n.Log().Offset() != 3 || n.CommitIndex() != 3 {
		t.Fatalf("suffix lost: last %d offset %d", n.Log().LastIndex(), n.Log().Offset())
	}
}

func TestFollowerDropsLogWhenSnapshotEntryDiffers(t *testing.T) {
	n := nodeWithLog(t, 2, 2, entries(1, 1, 1, 1)) // our entry 3 has term 1
	n.Step(installMsg(2, 3, 2, "s3"))              // the leader's entry 3 has term 2
	if n.Log().LastIndex() != 3 || n.Log().LastTerm() != 2 {
		t.Fatalf("a conflicting tail must go: last %d term %d", n.Log().LastIndex(), n.Log().LastTerm())
	}
}

func TestOldOrDuplicateSnapshotIsAcknowledgedAndIgnored(t *testing.T) {
	n := followerCommitted(t, 1, 1, 1, 1)
	acts := n.Step(installMsg(1, 2, 1, "stale"))
	if len(acts) != 1 {
		t.Fatalf("expected only a reply, got %+v", acts)
	}
	if r := acts[0].(Send).Msg; !r.Granted || r.MatchIndex != 2 {
		t.Fatalf("reply %+v", r)
	}
	if n.Log().Offset() != 0 || n.CommitIndex() != 4 {
		t.Fatal("a snapshot behind the commit index must change nothing")
	}
}

func TestSnapshotFromStaleTermIsRefused(t *testing.T) {
	n := followerCommitted(t, 1, 1)
	n.Step(Recv{Message{Kind: MsgVote, From: 3, Term: 5}}) // move to term 5
	acts := n.Step(installMsg(2, 9, 2, "old leader"))
	r := acts[0].(Send).Msg
	if r.Granted || r.Term != 5 || n.Log().Offset() != 0 {
		t.Fatalf("reply %+v", r)
	}
}

func TestSnapshotIsNotRetainedByAliasing(t *testing.T) {
	n := followerCommitted(t, 1)
	m := installMsg(1, 5, 1, "abc")
	n.Step(m)
	m.Msg.Snapshot.Data[0] = 'Z'
	if string(n.snap.Data) != "abc" {
		t.Fatal("node shares the message's bytes")
	}
}

func TestAppendReachingBelowOurSnapshotIsTrimmed(t *testing.T) {
	n := followerCommitted(t, 1, 1, 1, 1, 1, 1)
	n.Step(Compact{Index: 4, Data: []byte("s")})
	// A delayed append from before we compacted: prev=2, entries 3..6.
	es := entries(1, 1, 1, 1, 1, 1)[2:]
	acts := n.Step(appendMsg(1, 2, 1, 6, es...))
	r := lastReply(t, acts)
	if !r.Granted || r.MatchIndex != 6 {
		t.Fatalf("reply %+v", r)
	}
	if n.Log().LastIndex() != 6 {
		t.Fatalf("log %d", n.Log().LastIndex())
	}
	// And one that ends inside the snapshot proves a match only that far.
	r = lastReply(t, n.Step(appendMsg(1, 0, 0, 6, es[:2]...)))
	if !r.Granted || r.MatchIndex != 2 {
		t.Fatalf("reply %+v", r)
	}
	// A mismatch hint never points into compacted history.
	r = lastReply(t, n.Step(appendMsg(1, 5, 9, 6)))
	if r.Granted || r.Hint <= n.Log().Offset() {
		t.Fatalf("hint %d", r.Hint)
	}
}

// A leader that has compacted must send the snapshot to a follower that needs
// older entries, and then carry on with ordinary appends.
func TestLeaderSendsSnapshotToLaggingFollowerThenAppends(t *testing.T) {
	n, _ := leaderOf3(t, nil, 1)
	for i := 0; i < 5; i++ {
		n.Step(Propose{Data: []byte{byte(i)}})
	}
	// Follower 2 acknowledges everything so entries commit; 3 never answers.
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 1, Granted: true, MatchIndex: n.Log().LastIndex()}})
	if n.CommitIndex() != n.Log().LastIndex() {
		t.Fatalf("commit %d", n.CommitIndex())
	}
	n.Step(Compact{Index: n.CommitIndex(), Data: []byte("snap")})
	var sent []Message
	for i := 0; i < 2; i++ { // one heartbeat interval
		for _, a := range n.Step(Tick{}) {
			if s, ok := a.(Send); ok && s.Msg.To == 3 {
				sent = append(sent, s.Msg)
			}
		}
	}
	// Follower 3 is at nextIndex 1 (or the no-op's index): it needs the snapshot.
	if len(sent) != 1 || sent[0].Kind != MsgInstallSnapshot || !bytes.Equal(sent[0].Snapshot.Data, []byte("snap")) {
		t.Fatalf("sent to 3: %+v", sent)
	}
	// While that is in flight, further heartbeats are plain, empty appends anchored at the snapshot.
	var next Message
	for i := 0; i < 2; i++ {
		for _, a := range n.Step(Tick{}) {
			if s, ok := a.(Send); ok && s.Msg.To == 3 {
				next = s.Msg
			}
		}
	}
	if next.Kind != MsgAppend || len(next.Entries) != 0 || next.PrevLogIndex != n.Log().Offset() {
		t.Fatalf("while waiting: %+v", next)
	}
	// 3 acknowledges the snapshot; then a new proposal reaches it as an ordinary append.
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: 1, Granted: true, MatchIndex: n.Log().Offset()}})
	acts := n.Step(Propose{Data: []byte("after")})
	var toThree Message
	for _, a := range acts {
		if s, ok := a.(Send); ok && s.Msg.To == 3 {
			toThree = s.Msg
		}
	}
	if toThree.Kind != MsgAppend || len(toThree.Entries) != 1 || toThree.PrevLogIndex != n.Log().Offset() {
		t.Fatalf("after ack: %+v", toThree)
	}
}

func TestLeaderResendsSnapshotAfterTheWaitExpires(t *testing.T) {
	n, _ := leaderOf3(t, nil, 1)
	n.Step(Propose{Data: []byte("a")})
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 1, Granted: true, MatchIndex: n.Log().LastIndex()}})
	n.Step(Compact{Index: n.CommitIndex(), Data: []byte("snap")})
	count := 0
	for i := 0; i < 40; i++ {
		for _, a := range n.Step(Tick{}) {
			if s, ok := a.(Send); ok && s.Msg.To == 3 && s.Msg.Kind == MsgInstallSnapshot {
				count++
			}
		}
	}
	// ElectionTimeout is 10 ticks: a lost snapshot is retried, but not flooded.
	if count < 3 || count > 5 {
		t.Fatalf("snapshot sent %d times in 40 ticks", count)
	}
}
