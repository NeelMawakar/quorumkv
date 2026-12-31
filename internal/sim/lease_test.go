package sim

import (
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// leaseScenario cuts a leader off with one other server while the three
// servers it leaves behind run fast clocks and the leader a slow one. It
// returns whether the stale leader still answered a lease read after the
// majority had committed a write under a new leader, and how many reads the
// stale leader answered while a newer leader was already writing.
func leaseScenario(t *testing.T, seed uint64, lease int, drift float64) (staleReads int, safety error) {
	t.Helper()
	ids := []raft.ID{1, 2, 3, 4, 5}
	rate := map[raft.ID]float64{}
	nodes := map[raft.ID]*raft.Node{}
	factory := func(id raft.ID, d raft.Durable) Process {
		n, err := raft.New(raft.Config{ID: id, Peers: ids, Durable: d, ElectionTimeout: 30, LeaseTicks: lease,
			Rand: func(k int) int { return int((seed*7 + uint64(id)*13) % uint64(k)) }})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		return n
	}
	w, err := NewWorld(Options{Seed: seed, IDs: ids, New: factory, MinDelay: 1, MaxDelay: 2, ClockRate: rate})
	if err != nil {
		t.Fatal(err)
	}
	s := &Safety{}
	s.Attach(w)
	w.RunUntil(400)
	var old raft.ID
	for _, id := range ids {
		if nodes[id].Role() == raft.Leader {
			old = id
		}
	}
	if old == 0 {
		t.Fatal("no leader")
	}
	// The clocks start to drift only now, with the leader's the slow one.
	for _, id := range ids {
		rate[id] = 1 + drift
	}
	rate[old] = 1 - drift
	// Let the lease settle, then cut the leader (and one friend) off.
	w.RunUntil(w.Now() + 50)
	var rest, cut []raft.ID
	cut = append(cut, old)
	for _, id := range ids {
		switch {
		case id == old:
		case len(cut) < 2:
			cut = append(cut, id)
		default:
			rest = append(rest, id)
		}
	}
	w.Partition(cut, rest)
	next := raft.ID(0)
	for step := 0; step < 400; step++ {
		w.RunUntil(w.Now() + 1)
		if next == 0 {
			for _, id := range rest {
				if nodes[id].Role() == raft.Leader {
					next = id
					w.Do(next, raft.Propose{Data: []byte("w")})
				}
			}
			continue
		}
		// A write has been proposed under the new leader. Once it is committed
		// there, nobody may be told an older state: the old leader must not
		// answer a read from its lease.
		if nodes[next].CommitIndex() <= nodes[old].CommitIndex() {
			continue
		}
		if nodes[old].Role() != raft.Leader {
			break
		}
		for _, a := range w.drain(old, raft.ReadIndex{ID: uint64(step)}) {
			if r, ok := a.(raft.ReadReady); ok && r.Lease {
				staleReads++
			}
		}
	}
	return staleReads, s.Err
}

func (w *World) drain(id raft.ID, ev raft.Event) []raft.Action {
	s := w.servers[id]
	acts := s.proc.Step(ev)
	w.apply(id, s, acts)
	return acts
}

func TestStaleLeaderAnswersFromLeaseOnlyIfLeaseTrustsClocks(t *testing.T) {
	const drift = 0.4
	unsafeStale, safeStale := 0, 0
	for seed := uint64(1); seed <= 40; seed++ {
		n, err := leaseScenario(t, seed, 29, drift) // as long as the timeout allows: trusts the clocks
		if err != nil {
			t.Fatal(err)
		}
		unsafeStale += n
		n, err = leaseScenario(t, seed, raft.LeaseFor(30, drift), drift)
		if err != nil {
			t.Fatal(err)
		}
		safeStale += n
	}
	t.Logf("stale lease answers after a newer leader committed: %d with a lease of 29 ticks, %d with %d ticks", unsafeStale, safeStale, raft.LeaseFor(30, drift))
	if unsafeStale == 0 {
		t.Error("the unsafe lease never answered stale: the scenario does not exercise the clock assumption")
	}
	if safeStale != 0 {
		t.Errorf("a lease sized for %.0f%% drift answered %d stale reads", drift*100, safeStale)
	}
}
