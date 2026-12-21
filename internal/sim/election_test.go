package sim

import (
	"math/rand/v2"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// electionFactory gives each node its own seeded random source, so timeouts
// are randomized but the whole run still follows from the world's seed.
func electionFactory(seed uint64, peers []raft.ID) Factory {
	incarnation := map[raft.ID]uint64{}
	return func(id raft.ID, d raft.PersistState) Process {
		incarnation[id]++
		r := rand.New(rand.NewPCG(seed^uint64(id)<<32, incarnation[id]))
		n, err := raft.New(raft.Config{ID: id, Peers: peers, Durable: d, Rand: r.IntN})
		if err != nil {
			panic(err)
		}
		return n
	}
}

func cluster(t *testing.T, seed uint64, size int, drop float64) (*World, *ElectionSafety) {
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
	cs := &ElectionSafety{}
	cs.Attach(w)
	return w, cs
}

func TestElectsExactlyOneLeader(t *testing.T) {
	for _, size := range []int{1, 3, 5} {
		w, cs := cluster(t, 1, size, 0)
		w.RunUntil(200)
		if cs.Err != nil {
			t.Fatal(cs.Err)
		}
		if n, _ := LeaderCount(w); n != 1 {
			t.Fatalf("size %d: %d leaders", size, n)
		}
	}
}

// Many seeds with message loss, duplication, random partitions and crashes:
// the safety property must hold in every one, and a leader must exist once
// the network is healed.
func TestElectionSafetyAndLivenessAcrossSeeds(t *testing.T) {
	for seed := uint64(1); seed <= 300; seed++ {
		w, cs := cluster(t, seed, 5, 0.1)
		for round := 0; round < 12; round++ {
			w.RunUntil(w.Now() + 20 + int64(w.Rand().IntN(30)))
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
		w.RunUntil(w.Now() + 300)
		if cs.Err != nil {
			t.Fatalf("seed %d: %v", seed, cs.Err)
		}
		if n, _ := LeaderCount(w); n != 1 {
			t.Fatalf("seed %d: %d leaders after healing", seed, n)
		}
	}
}

// A server cut off from the cluster must not inflate its term, because
// pre-vote fails without a majority. When it returns it must not disturb the
// leader. Without pre-vote it would return with a huge term and force an
// election.
func TestIsolatedServerDoesNotDisruptLeader(t *testing.T) {
	w, cs := cluster(t, 9, 3, 0)
	w.RunUntil(100)
	_, leader := LeaderCount(w)
	var loner raft.ID
	for _, id := range w.IDs() {
		if id != leader {
			loner = id
			break
		}
	}
	termBefore := w.Process(leader).(*raft.Node).Term()
	var rest []raft.ID
	for _, id := range w.IDs() {
		if id != loner {
			rest = append(rest, id)
		}
	}
	w.Partition([]raft.ID{loner}, rest)
	w.RunUntil(w.Now() + 500)
	ln := w.Process(loner).(*raft.Node)
	if ln.Term() != termBefore {
		t.Fatalf("isolated server's term rose from %d to %d", termBefore, ln.Term())
	}
	w.Heal()
	w.RunUntil(w.Now() + 100)
	if cs.Err != nil {
		t.Fatal(cs.Err)
	}
	if n, l := LeaderCount(w); n != 1 || l != leader {
		t.Fatalf("leader changed after the isolated server returned: %d leaders, leader %d (was %d)", n, l, leader)
	}
	if got := w.Process(leader).(*raft.Node).Term(); got != termBefore {
		t.Fatalf("term moved from %d to %d", termBefore, got)
	}
}

func TestLeaderCrashTriggersNewLeaderInHigherTerm(t *testing.T) {
	w, cs := cluster(t, 4, 5, 0)
	w.RunUntil(100)
	_, old := LeaderCount(w)
	oldTerm := w.Process(old).(*raft.Node).Term()
	w.Crash(old)
	w.RunUntil(w.Now() + 200)
	n, l := LeaderCount(w)
	if n != 1 || l == old || w.Process(l).(*raft.Node).Term() <= oldTerm {
		t.Fatalf("leaders=%d new=%d old=%d", n, l, old)
	}
	// The old leader returns as a follower of the newer term.
	w.Restart(old)
	w.RunUntil(w.Now() + 100)
	if w.Process(old).(*raft.Node).Role() != raft.Follower || cs.Err != nil {
		t.Fatalf("old leader role %v, err %v", w.Process(old).(*raft.Node).Role(), cs.Err)
	}
}

// Each server below is a one-server cluster, so each elects itself in term 1.
// The checker must flag it, otherwise a passing run proves nothing.
func TestCheckerCatchesTwoLeadersInOneTerm(t *testing.T) {
	ids := []raft.ID{1, 2}
	w, _ := NewWorld(Options{Seed: 1, IDs: ids, MinDelay: 1, MaxDelay: 1,
		New: func(id raft.ID, d raft.PersistState) Process {
			n, _ := raft.New(raft.Config{ID: id, Peers: []raft.ID{id}, ElectionTimeout: 4, HeartbeatInterval: 1})
			return n
		}})
	cs := &ElectionSafety{}
	cs.Attach(w)
	w.RunUntil(50)
	if cs.Err == nil {
		t.Fatal("two leaders in term 1 went unnoticed")
	}
}

func TestElectionRunsReplayExactly(t *testing.T) {
	run := func() uint64 {
		w, _ := cluster(t, 77, 5, 0.1)
		w.RunUntil(100)
		_, l := LeaderCount(w)
		w.Crash(l)
		w.Partition(w.IDs()[:2], w.IDs()[2:])
		w.RunUntil(300)
		w.Heal()
		w.Restart(l)
		w.RunUntil(500)
		return w.Digest()
	}
	if a, b := run(), run(); a != b {
		t.Fatal("election run is not reproducible from its seed")
	}
}
