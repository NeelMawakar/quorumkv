package raft

import (
	"reflect"
	"testing"
)

// committedLeader returns server 1 of {1,2,3}, leading term 2, with its no-op
// committed (server 2 acknowledged it).
func committedLeader(t *testing.T) *Node {
	t.Helper()
	n, _ := leaderOf3(t, nil, 2)
	n.Step(Recv{Message{Kind: MsgAppendReply, From: 2, To: 1, Term: 2, Granted: true, MatchIndex: n.Log().LastIndex()}})
	if n.CommitIndex() != 1 {
		t.Fatalf("no-op not committed: %d", n.CommitIndex())
	}
	return n
}

func ack(n *Node, from ID, idx Index) []Action {
	return n.Step(Recv{Message{Kind: MsgAppendReply, From: from, To: n.cfg.ID, Term: n.Term(), Granted: true, MatchIndex: idx}})
}

func TestAddServerTakesEffectWhenAppendedNotWhenCommitted(t *testing.T) {
	n := committedLeader(t)
	acts := n.Step(ChangeConfig{Peers: []ID{1, 2, 3, 4}})
	if al, ok := acts[0].(AppendLog); !ok || !reflect.DeepEqual(al.Entries[0].Conf, []ID{1, 2, 3, 4}) || al.Entries[0].Data != nil {
		t.Fatalf("first action must persist the configuration entry: %+v", acts[0])
	}
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("members %v: the new configuration applies as soon as it is in the log", n.Members())
	}
	if n.CommitIndex() != 1 {
		t.Fatal("must not be committed yet")
	}
	// The new server is sent the log at once.
	got := false
	for _, m := range sends(acts, MsgAppend) {
		got = got || m.To == 4
	}
	if !got {
		t.Fatal("new server gets no Append")
	}
	// Four servers need three copies: the leader and one other are not enough.
	ack(n, 2, 2)
	if n.CommitIndex() != 1 {
		t.Fatal("2 of 4 is not a majority")
	}
	acts = ack(n, 4, 2)
	if n.CommitIndex() != 2 {
		t.Fatalf("3 of 4 should commit, commit=%d", n.CommitIndex())
	}
	if c, ok := acts[0].(Committed); !ok || len(c.Entries) != 1 || len(c.Entries[0].Conf) != 4 {
		t.Fatalf("committed %+v", acts)
	}
}

func TestChangeMustBeOneServerAtATime(t *testing.T) {
	n := committedLeader(t)
	for _, bad := range [][]ID{{1, 2, 3}, {1, 2, 3, 4, 5}, {1, 4}, {2, 3, 4}, {1, 2, 3, 3, 4}, {1, 2, 3, 0}, nil} {
		if n.CheckChange(bad) == nil || n.Step(ChangeConfig{Peers: bad}) != nil {
			t.Errorf("%v must be refused", bad)
		}
	}
	if n.Log().LastIndex() != 1 {
		t.Fatal("a refused change must not touch the log")
	}
	if err := n.CheckChange([]ID{1, 2}); err != nil {
		t.Fatalf("removing one server is fine: %v", err)
	}
}

func TestOnlyOneChangeInFlight(t *testing.T) {
	n := committedLeader(t)
	n.Step(ChangeConfig{Peers: []ID{1, 2, 3, 4}})
	if n.CheckChange([]ID{1, 2, 3, 4, 5}) == nil {
		t.Fatal("a second change before the first commits is the unsafe case")
	}
	ack(n, 2, 2)
	ack(n, 3, 2)
	if err := n.CheckChange([]ID{1, 2, 3, 4, 5}); err != nil {
		t.Fatalf("after commit the next change is allowed: %v", err)
	}
}

func TestNewLeaderMustCommitItsOwnEntryFirst(t *testing.T) {
	n, _ := leaderOf3(t, nil, 2)
	if n.CheckChange([]ID{1, 2, 3, 4}) == nil {
		t.Fatal("a fresh leader has committed nothing in its term and must refuse")
	}
	ack(n, 2, 1)
	if err := n.CheckChange([]ID{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerRefusesChangeConfig(t *testing.T) {
	n := nodeWithLog(t, 2, 1, nil)
	if n.Step(ChangeConfig{Peers: []ID{1, 2, 3, 4}}) != nil || n.CheckChange([]ID{1, 2, 3, 4}) == nil {
		t.Fatal("only a leader changes the configuration")
	}
}

func TestFollowerAdoptsConfigurationOnAppendAndRevertsOnTruncation(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1))
	conf := Entry{Term: 1, Index: 2, Conf: []ID{1, 2, 3, 4}}
	n.Step(appendMsg(1, 1, 1, 0, conf))
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("members %v", n.Members())
	}
	// A new leader in term 2 overwrites index 2 with an ordinary entry: the
	// uncommitted configuration is gone and so is its effect.
	n.Step(Recv{Message{Kind: MsgAppend, From: 3, To: 2, Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Term: 2, Index: 2, Data: []byte("x")}}}})
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3}) {
		t.Fatalf("members %v after the change was truncated", n.Members())
	}
}

func TestRestartRecoversConfigurationFromLogAndSnapshot(t *testing.T) {
	es := entries(1, 1, 1)
	es[1].Data, es[1].Conf = nil, []ID{1, 2, 3, 4}
	n, err := New(Config{ID: 2, Peers: []ID{1, 2, 3}, Durable: Durable{Log: es}})
	if err != nil || !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("log: %v %v", n.Members(), err)
	}
	// After a snapshot the configuration travels with it.
	n, err = New(Config{ID: 2, Peers: []ID{1, 2, 3}, Durable: Durable{
		Snapshot: Snapshot{Index: 3, Term: 1, Data: []byte("s"), Conf: []ID{1, 2, 3, 4}}}})
	if err != nil || !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("snapshot: %v %v", n.Members(), err)
	}
}

func TestCompactCarriesTheConfigurationInTheSnapshot(t *testing.T) {
	es := entries(1, 1, 1, 1)
	es[1].Data, es[1].Conf = nil, []ID{1, 2, 3, 4}
	n, _ := New(Config{ID: 2, Peers: []ID{1, 2, 3}, Durable: Durable{Log: es}})
	n.Step(appendMsg(1, 4, 1, 4)) // learns commit 4, delivers 1..4
	acts := n.Step(Compact{Index: 4, Data: []byte("s")})
	if ss := acts[0].(SaveSnapshot); !reflect.DeepEqual(ss.Snapshot.Conf, []ID{1, 2, 3, 4}) {
		t.Fatalf("snapshot conf %v: the entry that set it is compacted away", ss.Snapshot.Conf)
	}
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("members changed by compaction: %v", n.Members())
	}
	// A snapshot taken before any change records the starting configuration.
	m := followerCommitted(t, 1, 1)
	if ss := m.Step(Compact{Index: 2, Data: []byte("s")})[0].(SaveSnapshot); !reflect.DeepEqual(ss.Snapshot.Conf, []ID{1, 2, 3}) {
		t.Fatalf("conf %v", ss.Snapshot.Conf)
	}
}

func TestInstallSnapshotBringsTheConfiguration(t *testing.T) {
	n, err := New(Config{ID: 4, Peers: []ID{1, 2, 3}, Join: true})
	if err != nil {
		t.Fatal(err)
	}
	if tickN(n, 100); n.Role() != Follower {
		t.Fatal("a joining server must stay quiet")
	}
	acts := n.Step(Recv{Message{Kind: MsgInstallSnapshot, From: 1, To: 4, Term: 3,
		Snapshot: Snapshot{Index: 5, Term: 3, Data: []byte("s"), Conf: []ID{1, 2, 3, 4}}}})
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("members %v acts %d", n.Members(), len(acts))
	}
	if tickN(n, 100); n.Role() == Follower {
		t.Fatal("now a member it may campaign")
	}
}

func TestJoiningServerNeverCampaignsUntilItIsAMember(t *testing.T) {
	n, _ := New(Config{ID: 4, Peers: []ID{1, 2, 3}, Join: true, ElectionTimeout: 4, HeartbeatInterval: 1})
	if len(tickN(n, 50)) != 0 || n.Role() != Follower || n.Term() != 0 {
		t.Fatal("a joiner must not send anything or change term")
	}
	if _, err := New(Config{ID: 4, Peers: []ID{1, 2, 3, 4}, Join: true}); err == nil {
		t.Fatal("a joiner listing itself is a configuration mistake")
	}
	// Still a follower that accepts the log.
	n.Step(Recv{Message{Kind: MsgAppend, From: 1, To: 4, Term: 2, Entries: []Entry{{Term: 2, Index: 1, Conf: []ID{1, 2, 3, 4}}}}})
	if !reflect.DeepEqual(n.Members(), []ID{1, 2, 3, 4}) {
		t.Fatalf("members %v", n.Members())
	}
}

func TestRemovedLeaderLeadsUntilCommitThenStepsDown(t *testing.T) {
	n := committedLeader(t)
	n.Step(ChangeConfig{Peers: []ID{2, 3}})
	if n.Role() != Leader {
		t.Fatal("must keep leading until the change commits")
	}
	// New configuration {2,3} needs both; the leader's own copy does not count.
	ack(n, 2, 2)
	if n.CommitIndex() != 1 {
		t.Fatal("the leader is not in the new configuration and must not count itself")
	}
	acts := ack(n, 3, 2)
	if n.CommitIndex() != 2 || n.Role() != Follower {
		t.Fatalf("commit=%d role=%v", n.CommitIndex(), n.Role())
	}
	if len(sends(acts, MsgAppend)) != 0 {
		t.Fatal("a server that stepped down must not keep sending as leader")
	}
	if tickN(n, 100); n.Role() != Follower || n.Term() != 2 {
		t.Fatal("a removed server must not start elections")
	}
}

func TestNonMemberCannotDisturbTheCluster(t *testing.T) {
	n := nodeWithLog(t, 2, 1, entries(1))
	before := n.Term()
	for _, k := range []Kind{MsgVote, MsgPreVote} {
		acts := n.Step(Recv{Message{Kind: k, From: 9, To: 2, Term: 50, LastLogIndex: 10, LastLogTerm: 9}})
		if acts != nil || n.Term() != before || n.VotedFor() != 0 {
			t.Fatalf("%v from a stranger changed state: term %d", k, n.Term())
		}
	}
}

func TestRemovingTheLastServerIsRefused(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1}})
	tickN(n, 100)
	if n.Role() != Leader {
		t.Fatal("setup")
	}
	if n.CheckChange(nil) == nil || n.CheckChange([]ID{2}) == nil {
		t.Fatal("empty or replacement-in-one-step must be refused")
	}
	if n.CheckChange([]ID{1, 2}) != nil {
		t.Fatal("a single server can grow to two")
	}
}

func TestConfigEntryIsCopiedAtEveryBoundary(t *testing.T) {
	n := committedLeader(t)
	acts := n.Step(ChangeConfig{Peers: []ID{1, 2, 3, 4}})
	acts[0].(AppendLog).Entries[0].Conf[0] = 99
	for _, m := range sends(acts, MsgAppend) {
		for _, e := range m.Entries {
			if len(e.Conf) > 0 {
				e.Conf[1] = 77
			}
		}
	}
	if es := n.Log().Entries(2, 2, 1); !reflect.DeepEqual(es[0].Conf, []ID{1, 2, 3, 4}) {
		t.Fatalf("log shares memory with actions: %v", es[0].Conf)
	}
}

func TestReAddedServerStartsFromNothing(t *testing.T) {
	n := committedLeader(t)
	ack(n, 3, 1)
	n.Step(ChangeConfig{Peers: []ID{1, 2}})
	ack(n, 2, 2)
	if n.CommitIndex() != 2 {
		t.Fatalf("commit %d", n.CommitIndex())
	}
	n.Step(ChangeConfig{Peers: []ID{1, 2, 3}})
	if n.matchIndex[3] != 0 || n.nextIndex[3] != n.Log().LastIndex()+1 {
		t.Fatalf("server 3 kept stale progress: match %d next %d", n.matchIndex[3], n.nextIndex[3])
	}
	ack(n, 2, 3) // 1 and 2 hold index 3; the stale ack from 3 must not count
	if n.CommitIndex() != 3 {
		t.Fatalf("1 and 2 are a majority of 3 once 2 acks; commit %d", n.CommitIndex())
	}
}

func TestVoteRepliesFromNonMembersDoNotCount(t *testing.T) {
	n, _ := New(Config{ID: 1, Peers: []ID{1, 2, 3}})
	n.role, n.votes = PreCandidate, map[ID]bool{1: true}
	n.Step(Recv{Message{Kind: MsgPreVoteReply, From: 9, To: 1, Term: 1, Granted: true}})
	if n.Role() != PreCandidate || n.votes[9] {
		t.Fatal("a stranger's pre-vote counted")
	}
	n.role, n.term, n.votes = Candidate, 1, map[ID]bool{1: true}
	n.Step(Recv{Message{Kind: MsgVoteReply, From: 9, To: 1, Term: 1, Granted: true}})
	if n.votes[9] || n.Role() != Candidate {
		t.Fatal("a stranger's vote counted")
	}
}

func TestInvalidDurableConfigurationIsRejected(t *testing.T) {
	for _, c := range [][]ID{{1, 1}, {0, 1}} {
		es := entries(1)
		es[0].Data, es[0].Conf = nil, c
		if _, err := New(Config{ID: 1, Peers: []ID{1}, Durable: Durable{Log: es}}); err == nil {
			t.Errorf("log config %v accepted", c)
		}
		if _, err := New(Config{ID: 1, Peers: []ID{1}, Durable: Durable{Snapshot: Snapshot{Index: 1, Term: 1, Conf: c}}}); err == nil {
			t.Errorf("snapshot config %v accepted", c)
		}
	}
}
