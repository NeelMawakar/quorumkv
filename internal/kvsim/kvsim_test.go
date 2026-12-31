package kvsim

import (
	"github.com/neelmawakar/quorumkv/internal/kv"
	"os"
	"strconv"
	"testing"
	"time"
)

// seeds is how many random simulations each check runs. The default keeps
// `go test -race` quick; QUORUMKV_SEEDS=2000 runs the big version.
// Under the race detector (ten times slower) it runs a third as many.
func seeds(def int) int {
	if s := os.Getenv("QUORUMKV_SEEDS"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			return n
		}
	}
	if raceEnabled { // the simulator is single-threaded, so the race detector only slows it
		def /= 3
	}
	if testing.Short() {
		def /= 4
	}
	return max(def, 4)
}

func TestCorrectClusterIsLinearizable(t *testing.T) {
	for _, faults := range []bool{false, true} {
		n, dups, pending := seeds(100), 0, 0
		start := time.Now()
		for seed := 1; seed <= n; seed++ {
			o := Run(Config{Seed: uint64(seed), Faults: faults})
			if o.Failed() {
				t.Fatalf("seed %d faults=%v: lin=%s safety=%v reply=%v state=%v unfinished=%d",
					seed, faults, o.Lin, o.SafetyErr, o.ReplyErr, o.StateErr, o.Unfinished)
			}
			dups += o.Duplicates
			for _, op := range o.History {
				if op.Pending {
					pending++
				}
			}
		}
		t.Logf("faults=%v: %d simulations linearizable (%d duplicate log entries suppressed, %d unanswered operations) in %v",
			faults, n, dups, pending, time.Since(start).Round(time.Millisecond))
		if faults && dups == 0 {
			t.Fatal("no retry ever reached the log; the run is too gentle to test sessions")
		}
	}
}

func withSeed(c Config, seed int) Config { c.Seed = uint64(seed); return c }

func TestRunsReplayExactly(t *testing.T) {
	a := Run(Config{Seed: 17, Faults: true})
	b := Run(Config{Seed: 17, Faults: true})
	if a.TraceDigest != b.TraceDigest || len(a.History) != len(b.History) {
		t.Fatal("same seed gave different runs")
	}
	for i := range a.History {
		if a.History[i].Call != b.History[i].Call || a.History[i].Return != b.History[i].Return {
			t.Fatalf("histories differ at %d", i)
		}
	}
	if c := Run(Config{Seed: 18, Faults: true}); c.TraceDigest == a.TraceDigest {
		t.Fatal("different seeds gave the same run")
	}
}

// Each planted bug must be caught. For the bugs that break what clients see,
// the linearizability check itself must find them, not merely some other
// tripwire. NoSync breaks Raft's own guarantee, so the safety checker is the
// one expected to fire; the table says what is required of which check.
func TestPlantedBugsAreCaught(t *testing.T) {
	for _, tc := range []struct {
		cfg    Config
		minLin float64 // share of runs whose history must be found not linearizable
		minAny float64 // share of runs in which any check must fail
	}{
		{Config{Bug: NoSessions, Faults: true, RetryAfter: 3, Clients: 5, OpsPerClient: 30}, 0.1, 0.1},
		{Config{Bug: LocalReads}, 0.5, 0.5},
		{Config{Bug: EarlyAck, Faults: true, Intensity: 5, Keys: 1, OpsPerClient: 30}, 0.05, 0.05},
		{Config{Bug: NoSync, Faults: true, Intensity: 5}, 0, 0.2},
	} {
		n, linCaught, anyCaught := seeds(60), 0, 0
		for seed := 1; seed <= n; seed++ {
			o := Run(withSeed(tc.cfg, seed))
			if o.Lin.Truncated {
				t.Fatalf("%v seed %d: the search gave up", tc.cfg.Bug, seed)
			}
			if !o.Lin.OK {
				linCaught++
			}
			if o.Failed() {
				anyCaught++
			}
		}
		t.Logf("bug %-11v: not linearizable in %2d of %d runs; some check failed in %2d", tc.cfg.Bug, linCaught, n, anyCaught)
		if testing.Short() { // a handful of seeds cannot support a detection-rate threshold, but a bug caught never is a failure
			if tc.minAny > 0 && anyCaught == 0 {
				t.Errorf("bug %v: never caught", tc.cfg.Bug)
			}
			continue
		}
		if float64(linCaught) < tc.minLin*float64(n) || float64(anyCaught) < tc.minAny*float64(n) || (tc.minAny > 0 && anyCaught == 0) {
			t.Errorf("bug %v: caught too rarely", tc.cfg.Bug)
		}
	}
}

// With every server compacting its log after only a few entries, so that
// restarts load snapshots and lagging servers are sent them, clients must
// still see a linearizable store, with all servers converging to one state.
func TestLinearizableWithSnapshots(t *testing.T) {
	n, snaps, installs, dups := seeds(100), 0, 0, 0
	start := time.Now()
	for seed := 1; seed <= n; seed++ {
		o := Run(Config{Seed: uint64(seed), Faults: true, Intensity: 2, SnapshotEvery: 4, OpsPerClient: 20})
		if o.Failed() {
			t.Fatalf("seed %d: lin=%s safety=%v reply=%v state=%v unfinished=%d", seed, o.Lin, o.SafetyErr, o.ReplyErr, o.StateErr, o.Unfinished)
		}
		snaps, installs, dups = snaps+o.Snapshots, installs+o.Installs, dups+o.Duplicates
	}
	t.Logf("%d simulations linearizable; %d snapshots taken, %d installed from a leader, %d retries suppressed, in %v",
		n, snaps, installs, dups, time.Since(start).Round(time.Millisecond))
	if snaps < n || installs == 0 {
		t.Fatalf("%d snapshots and %d installs: the run is too gentle to test them", snaps, installs)
	}
}

// A snapshot that forgets the session table lets a restored server run a
// retry twice. The checks must notice.
func TestPlantedSnapshotBugIsCaught(t *testing.T) {
	n, linCaught, anyCaught := seeds(60), 0, 0
	for seed := 1; seed <= n; seed++ {
		o := Run(Config{Seed: uint64(seed), Bug: SnapshotNoSessions, Faults: true, Intensity: 2, SnapshotEvery: 3,
			RetryAfter: 3, Clients: 5, OpsPerClient: 30})
		if !o.Lin.OK {
			linCaught++
		}
		if o.Failed() {
			anyCaught++
		}
	}
	t.Logf("bug snapshot-no-sessions: not linearizable in %d of %d runs; some check failed in %d (the replica-agreement checks fire first)", linCaught, n, anyCaught)
	if anyCaught == 0 {
		t.Fatal("a snapshot without sessions went unnoticed")
	}
}

func TestSnapshotRunsReplayExactly(t *testing.T) {
	c := Config{Seed: 5, Faults: true, SnapshotEvery: 4}
	if a, b := Run(c), Run(c); a.TraceDigest != b.TraceDigest || a.Snapshots != b.Snapshots {
		t.Fatal("same seed gave different runs")
	}
}

func TestRecordingDoesNotChangeTheRun(t *testing.T) {
	a := Run(Config{Seed: 21, Faults: true, SnapshotEvery: 5})
	b := Run(Config{Seed: 21, Faults: true, SnapshotEvery: 5, Record: true})
	if a.TraceDigest != b.TraceDigest || len(a.History) != len(b.History) || a.Timeline != nil {
		t.Fatal("recording changed the run, or a timeline appeared without Record")
	}
	if b.Timeline == nil || len(b.Timeline.Events) == 0 || len(b.Timeline.Frames) == 0 {
		t.Fatal("no timeline recorded")
	}
}

func TestParseBugRoundTrips(t *testing.T) {
	for b := Bug(0); b <= SnapshotNoSessions; b++ {
		if got, err := ParseBug(b.String()); err != nil || got != b {
			t.Fatalf("%v: got %v, %v", b, got, err)
		}
	}
	if _, err := ParseBug("nope"); err == nil {
		t.Fatal("unknown bug accepted")
	}
}

// Gets that go through ReadIndex, not the log, must still be linearizable
// under crashes, partitions and loss.
func TestReadIndexReadsAreLinearizable(t *testing.T) {
	for _, faults := range []bool{false, true} {
		n, reads := seeds(100), 0
		for seed := 1; seed <= n; seed++ {
			o := Run(Config{Seed: uint64(seed), Faults: faults, ReadIndexReads: true, SnapshotEvery: 10, Intensity: 2})
			if o.Failed() {
				t.Fatalf("seed %d faults=%v: lin=%s safety=%v reply=%v state=%v unfinished=%d",
					seed, faults, o.Lin, o.SafetyErr, o.ReplyErr, o.StateErr, o.Unfinished)
			}
			for _, op := range o.History {
				if c, ok := op.Input.(kv.Command); ok && c.Op == kv.Get && !op.Pending {
					reads++
				}
			}
		}
		t.Logf("faults=%v: %d simulations, %d ReadIndex Gets answered, all linearizable", faults, n, reads)
		if reads == 0 {
			t.Fatal("no Get was answered by ReadIndex")
		}
	}
}

// A leader that answers without confirming it still leads must be caught.
func TestUnconfirmedReadsAreCaught(t *testing.T) {
	n, caught := seeds(80), 0
	for seed := 1; seed <= n; seed++ {
		o := Run(Config{Seed: uint64(seed), Faults: true, ReadIndexReads: true, Bug: UnconfirmedReads, Intensity: 5, Keys: 1, OpsPerClient: 30})
		if o.Lin.Truncated {
			t.Fatalf("seed %d: the search gave up", seed)
		}
		if !o.Lin.OK {
			caught++
		}
	}
	t.Logf("unconfirmed reads: not linearizable in %d of %d runs", caught, n)
	if caught == 0 {
		t.Fatal("the planted bug was never caught")
	}
}

// leaseConfig is a run whose clocks differ by up to 60% (a lease of 7 ticks
// against an election timeout of 30), in which the leader is cut off from the
// others for 90 ticks in every 150, so there are deposed leaders to ask.
func leaseConfig(bug Bug) Config {
	return Config{Lease: true, CutLeaders: true, Drift: 0.6, ElectionTicks: 30, Keys: 1, Clients: 6, OpsPerClient: 40, Bug: bug}
}

func TestLeaseReadsAreLinearizableDespiteDriftingClocks(t *testing.T) {
	n, lease, round := seeds(60), 0, 0
	for seed := 1; seed <= n; seed++ {
		cfg := leaseConfig(NoBug)
		cfg.Faults, cfg.Intensity = seed%2 == 0, 3 // every other run adds crashes, loss and random partitions
		o := Run(withSeed(cfg, seed))
		if o.Failed() {
			t.Fatalf("seed %d: lin=%s safety=%v reply=%v state=%v unfinished=%d", seed, o.Lin, o.SafetyErr, o.ReplyErr, o.StateErr, o.Unfinished)
		}
		lease, round = lease+o.LeaseReads, round+o.RoundReads
	}
	t.Logf("%d simulations: %d Gets answered from a lease, %d after a round; all linearizable", n, lease, round)
	if lease == 0 || round == 0 {
		t.Fatalf("both read paths must be used, got %d lease and %d round reads", lease, round)
	}
}

// A lease as long as the election timeout assumes clocks agree. With drifting
// clocks a deposed leader keeps answering and the checker must see it.
func TestLeaseThatTrustsClocksIsCaught(t *testing.T) {
	n, caught := seeds(60), 0
	for seed := 1; seed <= n; seed++ {
		o := Run(withSeed(leaseConfig(UnsafeLease), seed))
		if o.Lin.Truncated {
			t.Fatalf("seed %d: the search gave up", seed)
		}
		if !o.Lin.OK {
			caught++
		}
	}
	t.Logf("unsafe lease: not linearizable in %d of %d runs", caught, n)
	if caught == 0 {
		t.Fatal("the planted bug was never caught")
	}
}

// The same long lease on clocks that agree is harmless: the bug is the
// assumption, not the lease.
func TestLongLeaseIsFineWhenClocksAgree(t *testing.T) {
	for seed := 1; seed <= seeds(30); seed++ {
		cfg := leaseConfig(UnsafeLease)
		cfg.Drift = 0 // clocks agree; LeaseFor is the whole timeout and the bug makes it one tick short of it
		if o := Run(withSeed(cfg, seed)); o.Failed() {
			t.Fatalf("seed %d failed with agreeing clocks: lin=%s safety=%v", seed, o.Lin, o.SafetyErr)
		}
	}
}
