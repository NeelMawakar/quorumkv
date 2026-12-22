package sim

import (
	"fmt"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func durableCluster(t *testing.T, seed uint64, drop float64, mod func(*Options)) (*World, *Safety) {
	t.Helper()
	ids := []raft.ID{1, 2, 3, 4, 5}
	o := Options{Seed: seed, IDs: ids, New: electionFactory(seed, ids), MinDelay: 1, MaxDelay: 3, DropRate: drop, DupRate: 0.05}
	if mod != nil {
		mod(&o)
	}
	w, err := NewWorld(o)
	if err != nil {
		t.Fatal(err)
	}
	s := &Safety{}
	s.Attach(w)
	return w, s
}

func chaos(w *World, seed uint64, rounds int) {
	for round := 0; round < rounds; round++ {
		for k := 0; k < 3; k++ {
			propose(w, fmt.Sprintf("s%d-r%d-%d", seed, round, k))
			w.RunUntil(w.Now() + 1 + int64(w.Rand().IntN(4)))
		}
		w.RunUntil(w.Now() + 10 + int64(w.Rand().IntN(20)))
		switch w.Rand().IntN(4) {
		case 0:
			ids := w.IDs()
			w.Rand().Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			k := 1 + w.Rand().IntN(len(ids)-1)
			w.Partition(ids[:k], ids[k:])
		case 1:
			w.Heal()
		case 2:
			w.Crash(w.IDs()[w.Rand().IntN(5)])
		case 3:
			w.Restart(w.IDs()[w.Rand().IntN(5)])
		}
	}
	w.Heal()
	for _, id := range w.IDs() {
		w.Restart(id)
	}
}

// converge runs until quiet and reports whether all servers agree.
func converge(w *World) error {
	w.opt.CrashRate, w.opt.CrashAt = 0, nil // faults stop; the cluster must now settle
	w.Heal()
	for _, id := range w.IDs() {
		w.Restart(id)
	}
	w.RunUntil(w.Now() + 150)
	if !propose(w, "final") {
		return fmt.Errorf("no leader after healing")
	}
	w.RunUntil(w.Now() + 300)
	ref := w.Process(1).(*raft.Node)
	for _, id := range w.IDs() {
		n := w.Process(id).(*raft.Node)
		if n.Log().LastIndex() != ref.Log().LastIndex() || n.CommitIndex() != ref.CommitIndex() ||
			w.AppliedBase(id)+raft.Index(len(w.Applied(id))) != n.CommitIndex() {
			return fmt.Errorf("server %d last=%d commit=%d applied=%d+%d; server 1 last=%d commit=%d",
				id, n.Log().LastIndex(), n.CommitIndex(), w.AppliedBase(id), len(w.Applied(id)), ref.Log().LastIndex(), ref.CommitIndex())
		}
	}
	return w.SMErr
}

// Servers crash in the middle of a step at random, with torn and garbled
// unsynced writes, while the network misbehaves.
func TestSafeUnderCrashesAtRandomPoints(t *testing.T) {
	mid := 0
	for seed := uint64(1); seed <= 60; seed++ {
		w, s := durableCluster(t, seed, 0.1, func(o *Options) { o.CrashRate = 0.003 })
		chaos(w, seed, 20)
		if err := converge(w); err != nil || s.Err != nil {
			t.Fatalf("seed %d: converge=%v safety=%v", seed, err, s.Err)
		}
		for _, r := range w.Trace() {
			if len(r.Text) > 9 && r.Text[:9] == "crash(mid" {
				mid++
			}
		}
	}
	if mid < 100 {
		t.Fatalf("only %d mid-step crashes happened; the test is not exercising them", mid)
	}
	t.Logf("%d mid-step crashes over 60 seeds", mid)
}

// Try crashing one server before every single action it performs in a scripted
// run, then restarting it. Every crash point must leave the cluster safe and
// able to converge.
func TestEveryCrashPoint(t *testing.T) {
	script := func(w *World) {
		w.RunUntil(40)
		for i := 0; i < 4; i++ {
			propose(w, fmt.Sprint("c", i))
			w.RunUntil(w.Now() + 5)
		}
		w.RunUntil(w.Now() + 15)
	}
	total := map[raft.ID]int{}
	{
		w, _ := durableCluster(t, 21, 0, nil)
		script(w)
		for _, id := range w.IDs() {
			total[id] = w.actions[id]
		}
	}
	points := 0
	for _, victim := range []raft.ID{1, 2, 3} {
		for k := 1; k <= total[victim]; k++ {
			victim, k := victim, k
			w, s := durableCluster(t, 21, 0, func(o *Options) {
				o.CrashAt = func(id raft.ID, n int) bool { return id == victim && n == k }
			})
			script(w)
			w.Restart(victim)
			if err := converge(w); err != nil || s.Err != nil {
				t.Fatalf("crash of server %d before its action %d: converge=%v safety=%v", victim, k, err, s.Err)
			}
			points++
		}
	}
	t.Logf("tried %d crash points", points)
}

// The planted bug: acknowledge without syncing. The safety checker itself
// (not just the convergence check) must catch it, and the very same seeds must
// pass when syncing is on, otherwise the failures say nothing about syncing.
func TestSkippingTheSyncIsCaught(t *testing.T) {
	caught := 0
	for seed := uint64(1); seed <= 60; seed++ {
		run := func(noSync bool) (*Safety, error) {
			w, s := durableCluster(t, seed, 0.1, func(o *Options) { o.CrashRate = 0.003; o.NoSync = noSync })
			chaos(w, seed, 20)
			return s, converge(w)
		}
		if s, err := run(false); s.Err != nil || err != nil {
			t.Fatalf("seed %d fails even with syncing: safety=%v converge=%v", seed, s.Err, err)
		}
		if s, _ := run(true); s.Err != nil {
			caught++
			if caught == 1 {
				t.Logf("first catch, seed %d: %v", seed, s.Err)
			}
		}
	}
	if caught == 0 {
		t.Fatal("a server that never syncs went unnoticed in 60 seeds")
	}
	t.Logf("planted no-sync bug flagged by the safety checker in %d of 60 seeds", caught)
}

func TestTornWritesAreDroppedOnRestart(t *testing.T) {
	w, _ := durableCluster(t, 5, 0, nil)
	w.RunUntil(100)
	propose(w, "x")
	w.RunUntil(w.Now() + 20)
	before := w.Durable(2)
	s := w.servers[2]
	s.pending = []byte{0, 0, 0, 40, 1, 2, 3} // half a record: a torn write
	w.Crash(2)
	w.Restart(2)
	if got := w.Process(2).(*raft.Node).Log().LastIndex(); int(got) != len(before.Log) {
		t.Fatalf("recovered %d entries, disk had %d", got, len(before.Log))
	}
	// The garbage must have been cut off, so new appends stay readable.
	w.RunUntil(w.Now() + 50)
	propose(w, "y")
	w.RunUntil(w.Now() + 50)
	w.Crash(2)
	w.Restart(2)
	if len(w.Durable(2).Log) < len(before.Log)+1 {
		t.Fatal("entries written after a torn tail were lost")
	}
}
