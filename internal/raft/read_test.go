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

// leaseLeader is readLeader with leases on (10 ticks of a 30-tick timeout) and
// a majority having answered the latest round, so the lease is live.
func leaseLeader(t *testing.T) *Node {
	t.Helper()
	n, err := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTimeout: 30, LeaseTicks: 10})
	if err != nil {
		t.Fatal(err)
	}
	n.role, n.term, n.votes = PreCandidate, 0, map[ID]bool{1: true, 2: true}
	n.campaign()
	n.Step(Recv{Message{Kind: MsgVoteReply, From: 2, To: 1, Term: n.term, Granted: true}})
	if n.Role() != Leader {
		t.Fatal("not leader")
	}
	return n
}

func TestLeaseNeedsACommitOfTheTermAndFreshAnswers(t *testing.T) {
	n := leaseLeader(t)
	if r, _ := readsIn(n.Step(ReadIndex{ID: 1})); len(r) != 0 {
		t.Fatal("a lease read before any commit of the term")
	}
	hbAck(n, 2, 1) // the no-op commits and node 2 has answered the latest round
	r, _ := readsIn(n.Step(ReadIndex{ID: 2}))
	if len(r) != 1 || !r[0].Lease {
		t.Fatalf("want an immediate lease read, got %+v", r)
	}
	// Time passes with no answers: the lease runs out after exactly 10 ticks.
	round := n.round
	for i := 0; i < 9; i++ {
		n.Step(Tick{})
	}
	if r, _ := readsIn(n.Step(ReadIndex{ID: 3})); len(r) != 1 || !r[0].Lease {
		t.Fatalf("lease should still hold 9 ticks after the answer: %+v (round %d -> %d)", r, round, n.round)
	}
	n.Step(Tick{}) // the 10th tick: the answered round began 10 ticks ago
	if r, _ := readsIn(n.Step(ReadIndex{ID: 4})); len(r) != 0 {
		t.Fatal("the lease outlived its length")
	}
	// The fallback round, once answered, serves the read and renews the lease.
	// Read 1 was queued before the commit and is served by the same round.
	if r, _ := readsIn(hbAck(n, 3, n.CommitIndex())); len(r) != 2 || r[0].Lease || r[1].Lease || r[1].ID != 4 {
		t.Fatalf("fallback reads not served by a round: %+v", r)
	}
	if r, _ := readsIn(n.Step(ReadIndex{ID: 5})); len(r) != 1 || !r[0].Lease {
		t.Fatal("an answered round must renew the lease")
	}
}

func TestLeaseCountsFromTheRoundsStartNotFromTheAnswer(t *testing.T) {
	n := leaseLeader(t)
	hbAck(n, 2, 1) // answers the round that began at tick 0
	for i := 0; i < 8; i++ {
		n.Step(Tick{})
	}
	started := n.round // the heartbeat round that began at tick 8
	for i := 0; i < 9; i++ {
		n.Step(Tick{})
	}
	if r, _ := readsIn(n.Step(ReadIndex{ID: 1})); len(r) != 0 {
		t.Fatal("the lease from tick 0 should have run out by tick 17")
	}
	// Node 2's slow answer to the tick-8 round arrives at tick 17. The lease it
	// grants runs from tick 8, so it is good for one more tick, not ten.
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: n.term, Granted: true, MatchIndex: 1, Seq: started}})
	if r, _ := readsIn(n.Step(ReadIndex{ID: 2})); len(r) != 1 || !r[0].Lease {
		t.Fatal("the answer should have renewed the lease")
	}
	n.Step(Tick{}) // tick 18: 18-8 = 10, expired
	if r, _ := readsIn(n.Step(ReadIndex{ID: 3})); len(r) != 0 && r[0].Lease {
		t.Fatal("a lease was extended by the time an answer arrived instead of the time its round began")
	}
}

func TestLeaseOffMeansEveryReadCostsARound(t *testing.T) {
	n := readLeader(t, true)
	if r, _ := readsIn(n.Step(ReadIndex{ID: 1})); len(r) != 0 {
		t.Fatal("leases are off by default")
	}
}

func TestVotesAreRefusedWhileALeaderIsHeardOnlyWithLeases(t *testing.T) {
	for _, lease := range []int{0, 10} {
		n, _ := New(Config{ID: 2, Peers: []ID{1, 2, 3}, ElectionTimeout: 30, LeaseTicks: lease})
		n.Step(Recv{Message{Kind: MsgAppend, From: 1, To: 2, Term: 1}})
		for i := 0; i < 5; i++ {
			n.Step(Tick{})
		}
		acts := n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 2, Term: 2, LastLogIndex: 5, LastLogTerm: 1}})
		if lease > 0 && (len(acts) != 0 || n.Term() != 1) {
			t.Fatalf("a follower hearing its leader must ignore the vote request and keep term 1: %v term %d", acts, n.Term())
		}
		if lease == 0 && n.Term() != 2 {
			t.Fatal("without leases the vote request is handled as before")
		}
		// After a full election timeout of silence the request is welcome.
		if lease > 0 {
			for i := 0; i < 30; i++ {
				n.Step(Tick{})
			}
			n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 2, Term: 2, LastLogIndex: 5, LastLogTerm: 1}})
			if n.Term() != 2 {
				t.Fatal("silence for a whole timeout must end the refusal")
			}
		}
	}
}

func TestLeaseConfigAndLeaseFor(t *testing.T) {
	for _, bad := range []int{-1, 10, 11} {
		if _, err := New(Config{ID: 1, Peers: []ID{1}, ElectionTimeout: 10, LeaseTicks: bad}); err == nil {
			t.Errorf("LeaseTicks %d accepted", bad)
		}
	}
	for _, tc := range []struct {
		et    int
		drift float64
		want  int
	}{{30, 0, 29}, {30, 0.5, 9}, {30, 0.6, 7}, {10, 0.9, 0}, {10, 0.1, 7}} {
		if got := LeaseFor(tc.et, tc.drift); got != tc.want {
			t.Errorf("LeaseFor(%d, %v) = %d, want %d", tc.et, tc.drift, got, tc.want)
		}
	}
}

func TestSteppingDownEndsTheLease(t *testing.T) {
	n := leaseLeader(t)
	hbAck(n, 2, 1)
	n.Step(Recv{Message{Kind: MsgAppend, From: 3, To: 1, Term: n.term + 1}})
	if r, f := readsIn(n.Step(ReadIndex{ID: 1})); len(r) != 0 || len(f) != 1 {
		t.Fatal("a deposed leader answered a read")
	}
}

func TestRestartedServerKeepsQuietForATimeout(t *testing.T) {
	// A follower that promised a leader and then crashed remembers nothing, so
	// for a whole election timeout after starting it must not help depose it.
	n, _ := New(Config{ID: 2, Peers: []ID{1, 2, 3}, ElectionTimeout: 30, LeaseTicks: 10, Durable: Durable{PersistState: PersistState{Term: 1}}})
	vote := Recv{Message{Kind: MsgVote, From: 3, To: 2, Term: 2, LastLogIndex: 5, LastLogTerm: 1}}
	if acts := n.Step(vote); len(acts) != 0 || n.Term() != 1 {
		t.Fatal("a freshly started server granted a vote")
	}
	for i := 0; i < 30; i++ {
		n.Step(Tick{})
	}
	n.Step(vote)
	if n.Term() != 2 {
		t.Fatal("after a full timeout the vote request must be handled")
	}
}

func TestCancelReadForgetsIt(t *testing.T) {
	n := readLeader(t, true)
	n.Step(ReadIndex{ID: 1})
	n.Step(ReadIndex{ID: 2})
	n.Step(CancelRead{ID: 1})
	n.Step(CancelRead{ID: 99}) // unknown: ignored
	r, _ := readsIn(hbAck(n, 3, 1))
	if len(r) != 1 || r[0].ID != 2 || len(n.reads) != 0 {
		t.Fatalf("got %+v, %d left", r, len(n.reads))
	}
}
