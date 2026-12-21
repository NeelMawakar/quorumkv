package raft

import "testing"

func sends(acts []Action, k Kind) (out []Message) {
	for _, a := range acts {
		if s, ok := a.(Send); ok && s.Msg.Kind == k {
			out = append(out, s.Msg)
		}
	}
	return
}

func tickN(n *Node, k int) (all []Action) {
	for i := 0; i < k; i++ {
		all = append(all, n.Step(Tick{})...)
	}
	return
}

func TestTimeoutStartsPreVoteWithoutChangingTerm(t *testing.T) {
	n := mustNew(t, 1)
	acts := tickN(n, 10)
	if n.Role() != PreCandidate || n.Term() != 0 || n.VotedFor() != 0 {
		t.Fatalf("role=%v term=%d vote=%d", n.Role(), n.Term(), n.VotedFor())
	}
	pv := sends(acts, MsgPreVote)
	if len(pv) != 2 || pv[0].Term != 1 {
		t.Fatalf("want 2 pre-votes for term 1, got %+v", pv)
	}
}

func TestPreVoteMajorityStartsRealElection(t *testing.T) {
	n := mustNew(t, 1)
	tickN(n, 10)
	acts := n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, To: 1, Term: 1, Granted: true}})
	if n.Role() != Candidate || n.Term() != 1 || n.VotedFor() != 1 {
		t.Fatalf("role=%v term=%d vote=%d", n.Role(), n.Term(), n.VotedFor())
	}
	if _, ok := acts[0].(PersistState); !ok {
		t.Fatal("term and self-vote must be persisted before the vote requests leave")
	}
	if len(sends(acts, MsgVote)) != 2 {
		t.Fatal("expected vote requests to both peers")
	}
}

func TestRejectedPreVotesDoNotAdvance(t *testing.T) {
	n := mustNew(t, 1)
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, To: 1, Term: 1, Granted: false}})
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 3, To: 1, Term: 1, Granted: false}})
	if n.Role() != PreCandidate || n.Term() != 0 {
		t.Fatalf("role=%v term=%d", n.Role(), n.Term())
	}
}

func TestDuplicateGrantsCountOnce(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1, 2, 3, 4, 5}})
	tickN(n, 10)
	for i := 0; i < 3; i++ { // the same peer, duplicated by the network
		n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, To: 1, Term: 1, Granted: true}})
	}
	if n.Role() != PreCandidate {
		t.Fatalf("two votes of five made us %v", n.Role())
	}
}

func TestVoteMajorityMakesLeaderAndHeartbeats(t *testing.T) {
	n := mustNew(t, 1)
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, Term: 1, Granted: true}})
	acts := n.Step(Recv{Message{Kind: MsgVoteReply, From: 2, Term: 1, Granted: true}})
	if n.Role() != Leader || len(sends(acts, MsgAppend)) != 2 {
		t.Fatalf("role=%v acts=%v", n.Role(), acts)
	}
	if got := len(sends(tickN(n, 2), MsgAppend)); got != 2 {
		t.Fatalf("heartbeat after interval: %d messages", got)
	}
}

func TestStaleVoteReplyIgnored(t *testing.T) {
	n := mustNew(t, 1)
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, Term: 1, Granted: true}})
	n.Step(Recv{Message{Kind: MsgVoteReply, From: 2, Term: 0, Granted: true}}) // old term
	if n.Role() != Candidate {
		t.Fatalf("stale reply elected us: %v", n.Role())
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1}})
	tickN(n, 10)
	if n.Role() != Leader || n.Term() != 1 {
		t.Fatalf("role=%v term=%d", n.Role(), n.Term())
	}
}

func TestHeartbeatSuppressesElectionAndPreVotes(t *testing.T) {
	n := mustNew(t, 2)
	n.Step(Recv{Message{Kind: MsgAppend, From: 1, To: 2, Term: 3}})
	if n.Term() != 3 || n.Leader() != 1 {
		t.Fatalf("term=%d leader=%d", n.Term(), n.Leader())
	}
	tickN(n, 9)
	if n.Role() != Follower {
		t.Fatal("election started before the timeout")
	}
	// While a leader is fresh, a pre-vote for a newer term is refused.
	m := reply(t, n.Step(Recv{Message{Kind: MsgPreVote, From: 3, To: 2, Term: 4}}))
	if m.Granted {
		t.Fatal("pre-vote granted while a leader is alive")
	}
	// After a silent timeout it is granted.
	tickN(n, 1)
	if m := reply(t, n.Step(Recv{Message{Kind: MsgPreVote, From: 3, To: 2, Term: 4}})); !m.Granted {
		t.Fatal("pre-vote refused although the leader went quiet")
	}
}

func TestStaleLeaderHeartbeatRejectedWithOurTerm(t *testing.T) {
	n := mustNew(t, 2)
	n.Step(Recv{Message{Kind: MsgVote, From: 3, Term: 5}})
	m := reply(t, n.Step(Recv{Message{Kind: MsgAppend, From: 1, To: 2, Term: 2}}))
	if m.Granted || m.Term != 5 || n.Leader() != 0 {
		t.Fatalf("%+v leader=%d", m, n.Leader())
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1}})
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, Term: 7}})
	if n.Role() != Follower || n.Term() != 7 {
		t.Fatalf("role=%v term=%d", n.Role(), n.Term())
	}
}

func TestCandidateYieldsToLeaderOfSameTerm(t *testing.T) {
	n := mustNew(t, 1)
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, Term: 1, Granted: true}})
	n.Step(Recv{Message{Kind: MsgAppend, From: 3, To: 1, Term: 1}})
	if n.Role() != Follower || n.Leader() != 3 {
		t.Fatalf("role=%v leader=%d", n.Role(), n.Leader())
	}
}

func TestRandomizedTimeoutRange(t *testing.T) {
	seen := map[int]bool{}
	for i := 0; i < 50; i++ {
		k := i
		n, _ := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTimeout: 10, Rand: func(m int) int { return k % m }})
		seen[n.electionTimeout] = true
		if n.electionTimeout < 10 || n.electionTimeout >= 20 {
			t.Fatalf("timeout %d outside [10,20)", n.electionTimeout)
		}
	}
	if len(seen) < 5 {
		t.Fatal("timeouts not varied")
	}
}

func TestTimingConfigValidated(t *testing.T) {
	for _, c := range []Config{
		{ID: 1, Peers: []ID{1}, ElectionTimeout: 3, HeartbeatInterval: 2},
		{ID: 1, Peers: []ID{1}, HeartbeatInterval: -1},
	} {
		if _, err := New(c); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}

func TestPreVoteReplyForWrongTermIgnored(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1, 2, 3}})
	tickN(n, 10)
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 2, Term: 5, Granted: true}}) // not term+1
	if n.Role() != PreCandidate {
		t.Fatalf("reply for another term counted: %v", n.Role())
	}
}
