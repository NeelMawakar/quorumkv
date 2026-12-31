package raft

import "testing"

// readLeader returns node 1 leading {1,2,3} in term 1, with its no-op (index
// 1) committed or not.
func readLeader(t *testing.T, commitNoop bool) *Node {
	t.Helper()
	n, _ := leaderOf3(t, nil, 1)
	if commitNoop {
		hbAck(n, 2, 1)
	}
	return n
}

// hbAck delivers a successful heartbeat answer from p for round seq that has
// matched the log through match.
func hbAck(n *Node, p ID, match Index) []Action {
	return n.Step(Recv{Message{Kind: MsgAppendReply, From: p, To: n.cfg.ID, Term: n.term,
		Granted: true, MatchIndex: match, Seq: n.round}})
}

func readsIn(acts []Action) (ready []ReadReady, failed []ReadFailed) {
	for _, a := range acts {
		switch a := a.(type) {
		case ReadReady:
			ready = append(ready, a)
		case ReadFailed:
			failed = append(failed, a)
		}
	}
	return
}

func TestReadIndexNeedsALeader(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	_, failed := readsIn(n.Step(ReadIndex{ID: 7}))
	if len(failed) != 1 || failed[0].ID != 7 {
		t.Fatalf("a follower must refuse: %v", failed)
	}
}

func TestReadWaitsForAMajorityToAnswerALaterRound(t *testing.T) {
	n := readLeader(t, true)
	before := n.round
	acts := n.Step(ReadIndex{ID: 1})
	if r, f := readsIn(acts); len(r)+len(f) != 0 {
		t.Fatal("answered before anyone confirmed leadership")
	}
	if n.round != before+1 {
		t.Fatalf("the read must start a new round: %d -> %d", before, n.round)
	}
	// An answer to the round that began before the request proves nothing.
	acts = n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: n.term, Granted: true, MatchIndex: 1, Seq: before}})
	if r, _ := readsIn(acts); len(r) != 0 {
		t.Fatal("an answer to an older round released the read")
	}
	r, _ := readsIn(hbAck(n, 3, 1))
	if len(r) != 1 || r[0].ID != 1 || r[0].Index != 1 {
		t.Fatalf("want ReadReady{1, index 1}, got %+v", r)
	}
	// Another answer from the same round releases nothing twice.
	if r, _ := readsIn(hbAck(n, 2, 1)); len(r) != 0 {
		t.Fatal("a read was released twice")
	}
}

func TestRejectionAlsoConfirmsLeadership(t *testing.T) {
	n := readLeader(t, true)
	n.Step(ReadIndex{ID: 1})
	acts := n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: n.term, Granted: false, Hint: 1,
		PrevLogIndex: n.nextIndex[3] - 1, Seq: n.round}})
	if r, _ := readsIn(acts); len(r) != 1 {
		t.Fatal("a follower that answers in our term follows us even if its log differs")
	}
}

func TestReadBeforeFirstCommitOfTheTermWaitsAndGetsTheLaterIndex(t *testing.T) {
	n := readLeader(t, false)
	n.Step(ReadIndex{ID: 1})
	if len(n.reads) != 1 || n.reads[0].index != 0 {
		t.Fatal("the read must wait: nothing of this term is committed")
	}
	// The no-op commits when node 2 stores it. The read is stamped with that
	// commit index and needs one more round.
	acts := hbAck(n, 2, 1)
	if r, _ := readsIn(acts); len(r) != 0 {
		t.Fatal("stamped reads still need a round")
	}
	if n.reads[0].index != 1 {
		t.Fatalf("read index %d, want 1", n.reads[0].index)
	}
	if r, _ := readsIn(hbAck(n, 3, 1)); len(r) != 1 || r[0].Index != 1 {
		t.Fatal("the read was not released by the next round")
	}
}

func TestReadIndexIsNotBelowAcknowledgedWrites(t *testing.T) {
	n := readLeader(t, true)
	n.Step(Propose{Data: []byte("w")})
	hbAck(n, 2, 2) // entry 2 now committed: a client could have been told so
	acts := n.Step(ReadIndex{ID: 1})
	_ = acts
	r, _ := readsIn(hbAck(n, 3, 2))
	if len(r) != 1 || r[0].Index < 2 {
		t.Fatalf("read index %+v must cover the committed write", r)
	}
}

func TestSteppingDownFailsWaitingReads(t *testing.T) {
	n := readLeader(t, true)
	n.Step(ReadIndex{ID: 1})
	n.Step(ReadIndex{ID: 2})
	acts := n.Step(Recv{Message{Kind: MsgAppend, From: 3, To: 1, Term: n.term + 1}})
	_, failed := readsIn(acts)
	if len(failed) != 2 || n.Role() != Follower {
		t.Fatalf("failed %v, role %v", failed, n.Role())
	}
	if len(n.reads) != 0 {
		t.Fatal("reads kept after losing leadership")
	}
}

func TestSingleServerReadsAnswerAtOnce(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1}})
	for i := 0; i < 30 && n.Role() != Leader; i++ {
		n.Step(Tick{})
	}
	if n.Role() != Leader {
		t.Fatal("no leader")
	}
	r, _ := readsIn(n.Step(ReadIndex{ID: 9}))
	if len(r) != 1 || r[0].Index != n.CommitIndex() {
		t.Fatalf("got %+v", r)
	}
}

func TestStaleOrForgedSeqIsIgnored(t *testing.T) {
	n := readLeader(t, true)
	n.Step(ReadIndex{ID: 1})
	// A sequence number from the future cannot be an answer to anything we sent.
	acts := n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: n.term, Granted: true, MatchIndex: 1, Seq: n.round + 5}})
	if r, _ := readsIn(acts); len(r) != 0 {
		t.Fatal("a future round number released a read")
	}
	// An answer from an old term is not an answer either.
	acts = n.Step(Recv{Message{Kind: MsgAppendReply, From: 3, To: 1, Term: n.term - 1, Granted: true, MatchIndex: 1, Seq: n.round}})
	if r, _ := readsIn(acts); len(r) != 0 {
		t.Fatal("an old-term answer released a read")
	}
}

func TestFollowersEchoSeq(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	m := appendMsg(1, 0, 0, 0)
	m.Msg.Seq = 12
	if r := lastReply(t, n.Step(m)); r.Seq != 12 {
		t.Fatalf("append reply seq %d", r.Seq)
	}
	m = appendMsg(1, 9, 1, 0) // rejected: log too short
	m.Msg.Seq = 13
	if r := lastReply(t, n.Step(m)); r.Seq != 13 || r.Granted {
		t.Fatalf("rejection seq %+v", r)
	}
}
