package sim

import (
	"fmt"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func safeCluster(t *testing.T, seed uint64, size int, drop float64) (*World, *Safety) {
	t.Helper()
	var ids []raft.ID
	for i := 1; i <= size; i++ {
		ids = append(ids, raft.ID(i))
	}
	w, err := NewWorld(Options{Seed: seed, IDs: ids, New: electionFactory(seed, ids),
		MinDelay: 1, MaxDelay: 3, DropRate: drop, DupRate: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	s := &Safety{}
	s.Attach(w)
	return w, s
}

// propose gives a command to whichever server currently leads, if any.
func propose(w *World, cmd string) bool {
	if n, l := LeaderCount(w); n >= 1 {
		for _, id := range w.IDs() {
			if nd, ok := w.Process(id).(*raft.Node); ok && nd.Role() == raft.Leader {
				return w.Do(id, raft.Propose{Data: []byte(cmd)})
			}
		}
		_ = l
	}
	return false
}

func TestEveryServerReceivesTheSameCommittedLog(t *testing.T) {
	w, s := safeCluster(t, 3, 5, 0)
	w.RunUntil(100)
	for i := 0; i < 30; i++ {
		if !propose(w, fmt.Sprintf("cmd-%d", i)) {
			t.Fatal("no leader")
		}
		w.RunUntil(w.Now() + 2)
	}
	w.RunUntil(w.Now() + 100)
	if s.Err != nil {
		t.Fatal(s.Err)
	}
	ref := w.Applied(1)
	if len(ref) < 31 { // 30 commands plus the leader's no-op
		t.Fatalf("server 1 applied %d entries", len(ref))
	}
	for _, id := range w.IDs() {
		got := w.Applied(id)
		if len(got) != len(ref) {
			t.Fatalf("server %d applied %d entries, server 1 applied %d", id, len(got), len(ref))
		}
		for i := range got {
			if !same(got[i], ref[i]) {
				t.Fatalf("server %d differs at %d", id, i+1)
			}
		}
	}
}

// A crashed server comes back with its log from disk and catches up.
func TestRestartedServerKeepsItsLogAndCatchesUp(t *testing.T) {
	w, s := safeCluster(t, 5, 3, 0)
	w.RunUntil(100)
	propose(w, "a")
	w.RunUntil(w.Now() + 20)
	victim := raft.ID(1)
	if _, l := LeaderCount(w); l == victim {
		victim = 2
	}
	before := len(w.Durable(victim).Log)
	if before < 2 {
		t.Fatalf("log not on disk before crash: %d", before)
	}
	w.Crash(victim)
	for i := 0; i < 5; i++ {
		propose(w, fmt.Sprint("b", i))
		w.RunUntil(w.Now() + 5)
	}
	w.Restart(victim)
	if got := w.Process(victim).(*raft.Node).Log().LastIndex(); int(got) != before {
		t.Fatalf("restarted with %d entries, disk had %d", got, before)
	}
	w.RunUntil(w.Now() + 100)
	if s.Err != nil {
		t.Fatal(s.Err)
	}
	_, leader := LeaderCount(w)
	if got, want := len(w.Applied(victim)), len(w.Applied(leader)); got < 7 || got != want {
		t.Fatalf("victim applied %d entries, leader %d (want equal and at least 7)", got, want)
	}
}

// The main test: random loss, duplication, partitions, crashes and restarts,
// with clients proposing throughout. All five properties are checked after
// every step of every run; at the end the cluster must converge.
func TestReplicationSafetyAcrossSeeds(t *testing.T) {
	committed := 0
	for seed := uint64(1); seed <= 60; seed++ {
		w, s := safeCluster(t, seed, 5, 0.1)
		for round := 0; round < 20; round++ {
			for k := 0; k < 3; k++ {
				propose(w, fmt.Sprintf("s%d-r%d-%d", seed, round, k))
				w.RunUntil(w.Now() + 1 + int64(w.Rand().IntN(4)))
			}
			w.RunUntil(w.Now() + 10 + int64(w.Rand().IntN(20)))
			switch w.Rand().IntN(5) {
			case 0:
				ids := w.IDs()
				w.Rand().Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
				k := 1 + w.Rand().IntN(len(ids)-1)
				w.Partition(ids[:k], ids[k:])
			case 1:
				w.Heal()
			case 2, 3:
				w.Crash(w.IDs()[w.Rand().IntN(5)])
			case 4:
				w.Restart(w.IDs()[w.Rand().IntN(5)])
			}
		}
		w.Heal()
		for _, id := range w.IDs() {
			w.Restart(id)
		}
		w.RunUntil(w.Now() + 100)
		if !propose(w, "final") {
			t.Fatalf("seed %d: no leader after healing", seed)
		}
		w.RunUntil(w.Now() + 300)
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
		// Convergence: all servers hold identical logs and have applied all of it.
		ref := w.Process(1).(*raft.Node)
		for _, id := range w.IDs() {
			n := w.Process(id).(*raft.Node)
			if n.Log().LastIndex() != ref.Log().LastIndex() || n.CommitIndex() != ref.CommitIndex() ||
				len(w.Applied(id)) != int(n.CommitIndex()) {
				t.Fatalf("seed %d: server %d last=%d commit=%d applied=%d; server 1 last=%d commit=%d",
					seed, id, n.Log().LastIndex(), n.CommitIndex(), len(w.Applied(id)), ref.Log().LastIndex(), ref.CommitIndex())
			}
		}
		committed += s.Committed()
	}
	if committed < 200 {
		t.Fatalf("only %d entries committed across all runs; the test is not exercising replication", committed)
	}
	t.Logf("committed %d entries in total over 60 seeds", committed)
}

func TestReplicationRunsReplayExactly(t *testing.T) {
	run := func() uint64 {
		w, _ := safeCluster(t, 11, 5, 0.1)
		for i := 0; i < 10; i++ {
			w.RunUntil(w.Now() + 20)
			propose(w, fmt.Sprint(i))
			if i == 4 {
				_, l := LeaderCount(w)
				w.Crash(l)
			}
		}
		w.RunUntil(w.Now() + 200)
		return w.Digest()
	}
	if a, b := run(), run(); a != b {
		t.Fatal("replication run is not reproducible from its seed")
	}
}

func TestDiskIsNotAliasedToNodeMemory(t *testing.T) {
	w, _ := safeCluster(t, 3, 3, 0)
	w.RunUntil(100)
	propose(w, "x")
	w.RunUntil(w.Now() + 20)
	d := w.Durable(1).Log
	if len(d) == 0 {
		t.Fatal("empty disk")
	}
	snapshot := fmt.Sprint(d)
	n := w.Process(1).(*raft.Node)
	n.Log().Entries(2, 2, 1)[0].Data[0] = 'Z' // a copy: must not change the log either
	n.Log().Truncate(0)                       // scribbling over memory must not touch the "disk"
	if fmt.Sprint(w.Durable(1).Log) != snapshot {
		t.Fatal("disk shares memory with the node")
	}
}

// --- The checker must itself catch violations (synthetic snapshots). ---

func e(term raft.Term, idx raft.Index, d string) raft.Entry {
	return raft.Entry{Term: term, Index: idx, Data: []byte(d)}
}

func freshSafety() *Safety {
	s := &Safety{}
	s.leaders = map[raft.Term]raft.ID{}
	s.committed = map[raft.Index]raft.Entry{}
	s.ledLogs = map[raft.Term]ledLog{}
	s.lastCommit = map[raft.ID]raft.Index{}
	return s
}

func TestCheckerCatchesViolations(t *testing.T) {
	l1 := []raft.Entry{e(1, 1, "a"), e(1, 2, "b")}
	cases := []struct {
		name  string
		steps [][]view
		want  string
	}{
		{"two leaders", [][]view{{{1, true, 3, 0, nil, 0}, {2, true, 3, 0, nil, 0}}}, "election safety"},
		{"different commits", [][]view{
			{{1, false, 1, 1, []raft.Entry{e(1, 1, "a")}, 0}},
			{{2, false, 1, 1, []raft.Entry{e(1, 1, "z")}, 0}}}, "state machine safety"},
		{"commit beyond log", [][]view{{{1, false, 1, 3, l1, 0}}}, "beyond its log"},
		{"log matching", [][]view{{
			{1, false, 2, 0, []raft.Entry{e(1, 1, "a"), e(2, 2, "x")}, 0},
			{2, false, 2, 0, []raft.Entry{e(1, 1, "a"), e(2, 2, "y")}, 0}}}, "log matching"},
		{"log matching, differing prefix", [][]view{{
			{1, false, 2, 0, []raft.Entry{e(1, 1, "a"), e(2, 2, "x")}, 0},
			{2, false, 2, 0, []raft.Entry{e(2, 1, "a"), e(2, 2, "x")}, 0}}}, "log matching"},
		{"leader lacks committed entry", [][]view{
			{{1, false, 1, 2, l1, 0}},
			{{2, true, 2, 0, []raft.Entry{e(1, 1, "a")}, 0}}}, "leader completeness"},
		{"leader rewrites log", [][]view{
			{{1, true, 2, 0, []raft.Entry{e(1, 1, "a"), e(2, 2, "b")}, 0}},
			{{1, true, 2, 0, []raft.Entry{e(1, 1, "a"), e(2, 2, "c")}, 0}}}, "append-only"},
		{"leader shrinks log", [][]view{
			{{1, true, 2, 0, l1, 0}},
			{{1, true, 2, 0, l1[:1], 0}}}, "append-only"},
	}
	for _, c := range cases {
		s := freshSafety()
		var err error
		for _, st := range c.steps {
			if err = s.Check(st); err != nil {
				break
			}
		}
		if err == nil || !contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error mentioning %q", c.name, err, c.want)
		}
	}
	// Per-server checks.
	srv := freshSafety()
	srv.lastCommit = map[raft.ID]raft.Index{}
	srv.committed[1], srv.committed[2] = l1[0], l1[1]
	if err := srv.CheckServer(1, 2, 0, l1); err != nil {
		t.Fatalf("healthy server flagged: %v", err)
	}
	for name, f := range map[string]func() error{
		"commit regresses":    func() error { return srv.CheckServer(1, 1, 0, l1[:1]) },
		"applied past commit": func() error { return srv.CheckServer(2, 1, 0, l1) },
		"gap in applied":      func() error { return srv.CheckServer(3, 2, 0, l1[1:]) },
		"repeat in applied":   func() error { return srv.CheckServer(4, 2, 0, []raft.Entry{l1[0], l1[0]}) },
		"applied differs":     func() error { return srv.CheckServer(5, 2, 0, []raft.Entry{l1[0], e(1, 2, "other")}) },
	} {
		if f() == nil {
			t.Errorf("%s went unnoticed", name)
		}
	}
	// And a healthy snapshot passes.
	s := freshSafety()
	if err := s.Check([]view{{1, true, 1, 2, l1, 0}, {2, false, 1, 1, l1[:1], 0}, {3, false, 1, 0, nil, 0}}); err != nil {
		t.Fatalf("healthy cluster flagged: %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
