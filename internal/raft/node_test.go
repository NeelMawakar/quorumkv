package raft

import (
	"reflect"
	"testing"
)

func mustNew(t *testing.T, id ID) *Node {
	t.Helper()
	n, err := New(Config{ID: id, Peers: []ID{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNewValidates(t *testing.T) {
	bad := []Config{
		{ID: 0, Peers: []ID{1}},
		{ID: 4, Peers: []ID{1, 2, 3}},
		{ID: 1, Peers: []ID{1, 1}},
		{ID: 1, Peers: []ID{1, 0}},
	}
	for _, c := range bad {
		if _, err := New(c); err == nil {
			t.Errorf("New(%+v) accepted an invalid config", c)
		}
	}
}

func reply(t *testing.T, acts []Action) Message {
	t.Helper()
	for _, a := range acts {
		if s, ok := a.(Send); ok {
			return s.Msg
		}
	}
	t.Fatalf("no Send in %v", acts)
	return Message{}
}

func TestVoteGrantedOnceAndPersistedBeforeReply(t *testing.T) {
	n := mustNew(t, 1)
	acts := n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: 1}})
	// order: adopt term, persist vote, then reply
	last := -1
	persisted := -1
	for i, a := range acts {
		switch a.(type) {
		case PersistState:
			persisted = i
		case Send:
			last = i
		}
	}
	if persisted < 0 || last < persisted {
		t.Fatalf("reply must follow persistence: %v", acts)
	}
	if m := reply(t, acts); !m.Granted || m.Term != 1 {
		t.Fatalf("want grant in term 1, got %+v", m)
	}
	// A second candidate in the same term is refused...
	if m := reply(t, n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 1, Term: 1}})); m.Granted {
		t.Fatal("voted twice in one term")
	}
	// ...but a retransmission from the same candidate is granted again.
	if m := reply(t, n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: 1}})); !m.Granted {
		t.Fatal("repeat request from the same candidate should be granted")
	}
	if n.VotedFor() != 2 {
		t.Fatalf("votedFor = %d", n.VotedFor())
	}
}

func TestStaleTermVoteRefused(t *testing.T) {
	n := mustNew(t, 1)
	n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: 5}})
	m := reply(t, n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 1, Term: 4}}))
	if m.Granted || m.Term != 5 {
		t.Fatalf("stale request: %+v", m)
	}
}

func TestNewerTermResetsVote(t *testing.T) {
	n := mustNew(t, 1)
	n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: 1}})
	m := reply(t, n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 1, Term: 2}}))
	if !m.Granted || n.Term() != 2 || n.VotedFor() != 3 {
		t.Fatalf("got %+v term=%d vote=%d", m, n.Term(), n.VotedFor())
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	cases := []struct {
		name      string
		myTerms   []Term
		candTerm  Term
		candIndex Index
		want      bool
	}{
		{"empty vs empty", nil, 0, 0, true},
		{"candidate behind in index", []Term{1, 1}, 1, 1, false},
		{"equal", []Term{1, 1}, 1, 2, true},
		{"candidate longer, same term", []Term{1}, 1, 3, true},
		{"higher last term beats longer log", []Term{1, 1, 1}, 2, 1, true},
		{"lower last term loses despite length", []Term{2}, 1, 9, false},
	}
	for _, c := range cases {
		n := mustNew(t, 1)
		for _, tm := range c.myTerms {
			n.Log().Append(tm, nil)
		}
		m := reply(t, n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: 7, LastLogTerm: c.candTerm, LastLogIndex: c.candIndex}}))
		if m.Granted != c.want {
			t.Errorf("%s: granted=%v want %v", c.name, m.Granted, c.want)
		}
	}
}

func TestPreVoteChangesNothing(t *testing.T) {
	n := mustNew(t, 1)
	acts := n.Step(Recv{Message{Kind: MsgPreVote, From: 2, To: 1, Term: 9}})
	if n.Term() != 0 || n.VotedFor() != 0 {
		t.Fatal("pre-vote altered state")
	}
	for _, a := range acts {
		if _, ok := a.(PersistState); ok {
			t.Fatal("pre-vote must not persist anything")
		}
	}
	if m := reply(t, acts); !m.Granted || m.Term != 9 {
		t.Fatalf("%+v", m)
	}
	// A pre-vote for a term we have already reached is refused.
	n.Step(Recv{Message{Kind: MsgVote, From: 3, To: 1, Term: 9}})
	if m := reply(t, n.Step(Recv{Message{Kind: MsgPreVote, From: 2, To: 1, Term: 9}})); m.Granted {
		t.Fatal("pre-vote granted for a term not newer than ours")
	}
}

func TestStepIsDeterministic(t *testing.T) {
	run := func() []Action {
		n := mustNew(t, 1)
		var all []Action
		for _, term := range []Term{1, 1, 2} {
			all = append(all, n.Step(Recv{Message{Kind: MsgVote, From: 2, To: 1, Term: term}})...)
		}
		return all
	}
	a, b := run(), run()
	if len(a) != len(b) {
		t.Fatal("different lengths")
	}
	for i := range a {
		if !reflect.DeepEqual(a[i], b[i]) {
			t.Fatalf("action %d differs", i)
		}
	}
}

func TestLogBasics(t *testing.T) {
	var l Log
	if l.LastIndex() != 0 || l.LastTerm() != 0 {
		t.Fatal("empty log")
	}
	if _, ok := l.Term(1); ok {
		t.Fatal("index past end reported present")
	}
	if e := l.Append(3, []byte("x")); e.Index != 1 || e.Term != 3 {
		t.Fatalf("%+v", e)
	}
	if tm, ok := l.Term(1); !ok || tm != 3 || l.LastTerm() != 3 {
		t.Fatal("term lookup")
	}
}

func TestEntriesStopAtByteLimitButSendAtLeastOne(t *testing.T) {
	var l Log
	big := make([]byte, MaxBatchBytes/2+1)
	for i := 1; i <= 4; i++ {
		l.Append(1, big)
	}
	if got := len(l.Entries(1, 4, 64)); got != 1 {
		t.Errorf("got %d entries of %d bytes each, want 1 (two would pass the limit)", got, len(big))
	}
	l = Log{}
	l.Append(1, make([]byte, 3*MaxBatchBytes))
	l.Append(1, nil)
	if got := len(l.Entries(1, 2, 64)); got != 1 {
		t.Errorf("an oversized first entry must still be sent alone, got %d entries", got)
	}
	l = Log{}
	for i := 1; i <= 5; i++ {
		l.Append(1, []byte("x"))
	}
	if got := len(l.Entries(1, 5, 64)); got != 5 {
		t.Errorf("small entries: got %d, want 5", got)
	}
}
