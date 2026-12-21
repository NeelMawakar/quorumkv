package sim

import (
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// raftFactory builds nodes whose election timers never fire, so tests drive
// them by injected messages only. Election behaviour is tested in election_test.go.
func raftFactory(peers []raft.ID) Factory {
	return func(id raft.ID, d raft.PersistState) Process {
		n, err := raft.New(raft.Config{ID: id, Peers: peers, Durable: d, ElectionTimeout: 1 << 30})
		if err != nil {
			panic(err)
		}
		return n
	}
}

func opts(seed uint64) Options {
	ids := []raft.ID{1, 2, 3}
	return Options{Seed: seed, IDs: ids, New: raftFactory(ids), MinDelay: 1, MaxDelay: 5, DropRate: 0.1, DupRate: 0.1}
}

// scenario drives votes, a partition, a crash and a restart, all from one seed.
func scenario(t *testing.T, seed uint64) *World {
	t.Helper()
	w, err := NewWorld(opts(seed))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		term := raft.Term(1 + i/8)
		from := raft.ID(1 + w.Rand().IntN(3))
		to := raft.ID(1 + w.Rand().IntN(3))
		w.Inject(raft.Message{Kind: raft.MsgVote, From: from, To: to, Term: term})
		w.RunUntil(w.Now() + 3)
		switch i {
		case 10:
			w.Partition([]raft.ID{1}, []raft.ID{2, 3})
		case 20:
			w.Heal()
			w.Crash(2)
		case 30:
			w.Restart(2)
		}
	}
	w.RunUntil(w.Now() + 50)
	return w
}

func TestSameSeedReplaysExactly(t *testing.T) {
	a, b := scenario(t, 42), scenario(t, 42)
	if a.Digest() != b.Digest() {
		t.Fatal("same seed produced different traces")
	}
	ta, tb := a.Trace(), b.Trace()
	if len(ta) != len(tb) || len(ta) == 0 {
		t.Fatalf("trace lengths %d vs %d", len(ta), len(tb))
	}
	for i := range ta {
		if ta[i] != tb[i] {
			t.Fatalf("record %d differs: %v vs %v", i, ta[i], tb[i])
		}
	}
}

func TestDifferentSeedsDiffer(t *testing.T) {
	seen := map[uint64]bool{}
	for s := uint64(1); s <= 5; s++ {
		seen[scenario(t, s).Digest()] = true
	}
	if len(seen) < 5 {
		t.Fatalf("only %d distinct traces from 5 seeds", len(seen))
	}
}

func TestPartitionBlocksAndHealRestores(t *testing.T) {
	o := opts(7)
	o.DropRate, o.DupRate = 0, 0
	w, _ := NewWorld(o)
	w.Partition([]raft.ID{1}, []raft.ID{2, 3})
	w.Inject(raft.Message{Kind: raft.MsgVote, From: 1, To: 2, Term: 1})
	w.Inject(raft.Message{Kind: raft.MsgVote, From: 3, To: 2, Term: 1})
	w.RunUntil(20)
	// 2 voted for 3 (the only reachable candidate), not for 1.
	if got := w.Durable(2).VotedFor; got != 3 {
		t.Fatalf("server 2 voted for %d, want 3", got)
	}
	w.Heal()
	w.Inject(raft.Message{Kind: raft.MsgVote, From: 1, To: 3, Term: 2})
	w.RunUntil(40)
	if w.Durable(3).Term != 2 || w.Durable(3).VotedFor != 1 {
		t.Fatalf("after heal: %+v", w.Durable(3))
	}
}

func TestCrashLosesInFlightKeepsDisk(t *testing.T) {
	o := opts(3)
	o.DropRate, o.DupRate = 0, 0
	w, _ := NewWorld(o)
	w.Inject(raft.Message{Kind: raft.MsgVote, From: 1, To: 2, Term: 4})
	w.RunUntil(10)
	if w.Durable(2).Term != 4 {
		t.Fatal("vote not persisted")
	}
	w.Inject(raft.Message{Kind: raft.MsgVote, From: 3, To: 2, Term: 9})
	w.Crash(2)
	w.RunUntil(30)
	if w.Process(2) != nil || w.Durable(2).Term != 4 {
		t.Fatal("crashed server must be down and its message lost")
	}
	w.Restart(2)
	n := w.Process(2).(*raft.Node)
	if n.Term() != 4 || n.VotedFor() != 1 {
		t.Fatalf("restart lost durable state: term=%d vote=%d", n.Term(), n.VotedFor())
	}
	// Crashing a server twice, or restarting a running one, is harmless.
	w.Crash(1)
	w.Crash(1)
	w.Restart(3)
}

func TestObserveSeesEveryStepAndTimeNeverGoesBack(t *testing.T) {
	w, _ := NewWorld(opts(11))
	var last int64
	steps := 0
	w.Observe = func(w *World) {
		steps++
		if w.Now() < last {
			t.Fatalf("time went backwards: %d < %d", w.Now(), last)
		}
		last = w.Now()
	}
	w.RunUntil(100)
	if steps < 300 || last > 100 {
		t.Fatalf("steps=%d last=%d", steps, last)
	}
}

func TestOptionValidation(t *testing.T) {
	good := opts(1)
	bads := []func(*Options){
		func(o *Options) { o.New = nil },
		func(o *Options) { o.IDs = nil },
		func(o *Options) { o.MinDelay = 0 },
		func(o *Options) { o.MaxDelay = 0 },
		func(o *Options) { o.DropRate = 1.5 },
		func(o *Options) { o.DupRate = -1 },
	}
	for i, mod := range bads {
		o := good
		mod(&o)
		if _, err := NewWorld(o); err == nil {
			t.Errorf("case %d accepted", i)
		}
	}
}

func countDelivered(w *World, text string) int {
	n := 0
	for _, r := range w.Trace() {
		if r.Text == text {
			n++
		}
	}
	return n
}

func TestLossAndDuplicationHappen(t *testing.T) {
	const sends = 400
	run := func(drop, dup float64) int {
		o := opts(5)
		o.DropRate, o.DupRate = drop, dup
		w, _ := NewWorld(o)
		for i := 0; i < sends; i++ {
			w.Inject(raft.Message{Kind: raft.MsgPreVote, From: 1, To: 2, Term: 1})
		}
		w.RunUntil(50)
		return countDelivered(w, "deliver PreVote 1->2 t=1")
	}
	if got := run(0, 0); got != sends {
		t.Fatalf("fault-free run delivered %d of %d", got, sends)
	}
	// Expected deliveries: sends * 0.5 survive * 1.5 copies = 300, wide margin.
	if got := run(0.5, 0.5); got < 220 || got > 380 || got == sends {
		t.Fatalf("delivered %d, want about 300", got)
	}
	if got := run(0.5, 0); got >= sends*3/4 {
		t.Fatalf("loss had no effect: %d", got)
	}
	if got := run(0, 1); got != 2*sends {
		t.Fatalf("dup rate 1 delivered %d, want %d", got, 2*sends)
	}
}
