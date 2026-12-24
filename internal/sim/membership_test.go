package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// memberFactory starts servers 1..initial as the founding cluster. Every other
// server in the universe starts as a quiet joiner, which becomes a voter only
// when a configuration entry in its log (or snapshot) says so.
func memberFactory(seed uint64, initial []raft.ID) Factory {
	incarnation := map[raft.ID]uint64{}
	return func(id raft.ID, d raft.Durable) Process {
		incarnation[id]++
		r := rand.New(rand.NewPCG(seed^uint64(id)<<32, incarnation[id]))
		n, err := raft.New(raft.Config{ID: id, Peers: initial, Join: !slices.Contains(initial, id), Durable: d, Rand: r.IntN})
		if err != nil {
			panic(err)
		}
		return n
	}
}

func memberCluster(t *testing.T, seed uint64, universe int, founders []raft.ID, mod func(*Options)) (*World, *Safety) {
	t.Helper()
	var ids []raft.ID
	for i := 1; i <= universe; i++ {
		ids = append(ids, raft.ID(i))
	}
	o := Options{Seed: seed, IDs: ids, New: memberFactory(seed, founders), MinDelay: 1, MaxDelay: 3, DupRate: 0.05}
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

func leaderNode(w *World) *raft.Node {
	for _, id := range w.IDs() {
		if n, ok := w.Process(id).(*raft.Node); ok && n.Role() == raft.Leader {
			return n
		}
	}
	return nil
}

// change asks the current leader (if any, and if it accepts) to add or remove
// one server, and reports whether a configuration entry was appended.
func change(w *World, add bool, id raft.ID) bool {
	l := leaderNode(w)
	if l == nil {
		return false
	}
	want := l.Members()
	if add == slices.Contains(want, id) {
		return false
	}
	if add {
		want = append(want, id)
	} else {
		want = slices.DeleteFunc(want, func(p raft.ID) bool { return p == id })
	}
	if l.CheckChange(want) != nil {
		return false
	}
	for _, p := range w.IDs() {
		if w.Process(p) == Process(l) {
			return w.Do(p, raft.ChangeConfig{Peers: want})
		}
	}
	return false
}

// settle lets a quiet, healed cluster finish, then checks that every current
// member holds the same committed log and that the cluster still accepts writes.
func settle(w *World) error {
	w.opt.CrashRate, w.opt.CrashAt = 0, nil
	w.Heal()
	for _, id := range w.IDs() {
		w.Restart(id)
	}
	w.RunUntil(w.Now() + 200)
	if !propose(w, "final") {
		return fmt.Errorf("no leader after healing")
	}
	w.RunUntil(w.Now() + 300)
	l := leaderNode(w)
	if l == nil {
		return fmt.Errorf("no leader after the final write")
	}
	for _, id := range l.Members() {
		n := w.Process(id).(*raft.Node)
		if n.Log().LastIndex() != l.Log().LastIndex() || n.CommitIndex() != l.CommitIndex() ||
			w.AppliedBase(id)+raft.Index(len(w.Applied(id))) != n.CommitIndex() {
			return fmt.Errorf("member %d last=%d commit=%d; leader last=%d commit=%d",
				id, n.Log().LastIndex(), n.CommitIndex(), l.Log().LastIndex(), l.CommitIndex())
		}
		if !slices.Equal(n.Members(), l.Members()) {
			return fmt.Errorf("member %d believes %v, leader %v", id, n.Members(), l.Members())
		}
	}
	return w.SMErr
}

func committedConfigs(s *Safety) int { return len(s.confs) }

func TestAddedServerCatchesUpAndVotes(t *testing.T) {
	w, s := memberCluster(t, 1, 4, []raft.ID{1, 2, 3}, nil)
	w.RunUntil(80)
	for i := 0; i < 10; i++ {
		propose(w, fmt.Sprint("before", i))
		w.RunUntil(w.Now() + 2)
	}
	w.RunUntil(w.Now() + 20)
	if n := w.Process(4).(*raft.Node); len(n.Members()) != 3 || n.Role() != raft.Follower || n.Term() != 0 {
		t.Fatalf("a joiner must stay quiet before it is added: %v term %d", n.Members(), n.Term())
	}
	if !change(w, true, 4) {
		t.Fatal("the leader refused to add server 4")
	}
	w.RunUntil(w.Now() + 100)
	n4 := w.Process(4).(*raft.Node)
	if !slices.Equal(n4.Members(), []raft.ID{1, 2, 3, 4}) || n4.CommitIndex() < 11 {
		t.Fatalf("server 4 members %v commit %d", n4.Members(), n4.CommitIndex())
	}
	// With 4 members a majority is 3. Cut off two of the old ones: the cluster
	// must stall unless 4 really counts as a voter.
	l := leaderNode(w)
	var old []raft.ID
	for _, id := range []raft.ID{1, 2, 3} {
		if w.Process(id) != Process(l) {
			old = append(old, id)
		}
	}
	w.Partition([]raft.ID{old[0], 4, raft.ID(l.Leader())}, []raft.ID{old[1]})
	before := l.CommitIndex()
	propose(w, "with4")
	w.RunUntil(w.Now() + 60)
	if l.CommitIndex() <= before {
		t.Fatal("three of four servers, including the new one, must be able to commit")
	}
	if s.Err != nil {
		t.Fatal(s.Err)
	}
	if committedConfigs(s) != 1 {
		t.Fatalf("saw %d committed configuration entries", committedConfigs(s))
	}
}

func TestRemovedLeaderHandsOverAndStaysQuiet(t *testing.T) {
	w, s := memberCluster(t, 2, 4, []raft.ID{1, 2, 3, 4}, nil)
	w.RunUntil(100)
	l := leaderNode(w)
	old := l.Leader()
	if !change(w, false, old) {
		t.Fatal("refused to remove the leader")
	}
	w.RunUntil(w.Now() + 150)
	nl := leaderNode(w)
	if nl == nil || nl.Leader() == old {
		t.Fatalf("no new leader after removing %d", old)
	}
	if on := w.Process(old).(*raft.Node); on.Role() == raft.Leader || slices.Contains(nl.Members(), old) {
		t.Fatalf("removed server %d still leads or is still a member", old)
	}
	// The removed server, probing for a leader, must not push the term up.
	term := nl.Term()
	w.RunUntil(w.Now() + 500)
	if leaderNode(w).Term() != term {
		t.Fatalf("a removed server disturbed the cluster: term %d to %d", term, leaderNode(w).Term())
	}
	if !propose(w, "after") {
		t.Fatal("cluster cannot take writes")
	}
	w.RunUntil(w.Now() + 50)
	if s.Err != nil {
		t.Fatal(s.Err)
	}
}

func TestMembershipSurvivesSnapshots(t *testing.T) {
	// The server added late can only learn the configuration from a snapshot.
	w, s := memberCluster(t, 3, 4, []raft.ID{1, 2, 3}, func(o *Options) { o.SnapshotEvery = 4 })
	w.RunUntil(80)
	for i := 0; i < 30; i++ {
		propose(w, fmt.Sprint("c", i))
		w.RunUntil(w.Now() + 3)
	}
	if !change(w, true, 4) {
		t.Fatal("refused to add")
	}
	for i := 0; i < 30; i++ {
		propose(w, fmt.Sprint("d", i))
		w.RunUntil(w.Now() + 3)
	}
	w.RunUntil(w.Now() + 100)
	if s.Err != nil || w.SMErr != nil {
		t.Fatalf("safety=%v state=%v", s.Err, w.SMErr)
	}
	n4 := w.Process(4).(*raft.Node)
	if !slices.Equal(n4.Members(), []raft.ID{1, 2, 3, 4}) || n4.CommitIndex() < 60 {
		t.Fatalf("members %v commit %d", n4.Members(), n4.CommitIndex())
	}
	// A restart reads the configuration back from disk (snapshot or log).
	for _, id := range []raft.ID{1, 4} {
		w.Crash(id)
		w.Restart(id)
	}
	w.RunUntil(w.Now() + 100)
	if m := w.Process(4).(*raft.Node).Members(); !slices.Equal(m, []raft.ID{1, 2, 3, 4}) {
		t.Fatalf("after restart server 4 believes %v", m)
	}
	if err := settle(w); err != nil || s.Err != nil {
		t.Fatalf("settle=%v safety=%v", err, s.Err)
	}
	installed := false
	for _, d := range w.Stream(4) {
		installed = installed || (!d.Start && d.Snapshot.Index > 0)
	}
	if !installed {
		t.Fatal("server 4 was never sent a snapshot, so the test did not exercise snapshot configuration")
	}
}

// Random additions and removals while the network drops, duplicates and
// partitions, and servers crash mid-step with torn writes. Safety is checked
// after every step; at the end the members must agree and the cluster must
// still make progress.
func TestRandomMembershipChangesUnderFaults(t *testing.T) {
	seeds := 40
	if testing.Short() {
		seeds = 8
	}
	var changes, removedLeaders int
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		w, s := memberCluster(t, seed, 7, []raft.ID{1, 2, 3}, func(o *Options) {
			o.DropRate, o.CrashRate = 0.05, 0.002
			if seed%2 == 0 {
				o.SnapshotEvery = 6
			}
		})
		w.RunUntil(80)
		for round := 0; round < 60; round++ {
			propose(w, fmt.Sprintf("s%d-%d", seed, round))
			w.RunUntil(w.Now() + 2 + int64(w.Rand().IntN(6)))
			switch w.Rand().IntN(8) {
			case 0, 1:
				id := raft.ID(1 + w.Rand().IntN(7))
				add := w.Rand().IntN(2) == 0
				if l := leaderNode(w); l != nil && !add && len(l.Members()) <= 2 {
					break
				}
				leads := false
				if l := leaderNode(w); l != nil {
					leads = l.Leader() == id
				}
				if change(w, add, id) {
					changes++
					if !add && leads {
						removedLeaders++
					}
				}
			case 2:
				ids := w.IDs()
				w.Rand().Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
				k := 1 + w.Rand().IntN(len(ids)-1)
				w.Partition(ids[:k], ids[k:])
			case 3:
				w.Heal()
			case 4:
				w.Crash(raft.ID(1 + w.Rand().IntN(7)))
			case 5:
				w.Restart(raft.ID(1 + w.Rand().IntN(7)))
			}
			if s.Err != nil {
				t.Fatalf("seed %d: %v", seed, s.Err)
			}
		}
		if err := settle(w); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if s.Err != nil {
			t.Fatalf("seed %d: %v", seed, s.Err)
		}
	}
	t.Logf("%d seeds: %d configuration changes appended, %d of them removing the sitting leader", seeds, changes, removedLeaders)
	if changes < seeds && !testing.Short() { // a short run has too few seeds for a rate threshold
		t.Fatalf("only %d changes over %d seeds: the test is not exercising membership", changes, seeds)
	}
	if changes == 0 {
		t.Fatalf("only %d changes over %d seeds: the test is not exercising membership", changes, seeds)
	}
}

func TestMembershipRunsReplayExactly(t *testing.T) {
	run := func() uint64 {
		w, _ := memberCluster(t, 7, 5, []raft.ID{1, 2, 3}, nil)
		w.RunUntil(80)
		change(w, true, 4)
		w.RunUntil(w.Now() + 60)
		change(w, true, 5)
		w.RunUntil(w.Now() + 60)
		return w.Digest()
	}
	if a, b := run(), run(); a != b {
		t.Fatalf("digests differ: %x vs %x", a, b)
	}
}
