package sim

import (
	"fmt"
	"strings"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func snapCluster(t *testing.T, seed uint64, drop float64, every int, mod func(*Options)) (*World, *Safety) {
	return durableCluster(t, seed, drop, func(o *Options) {
		o.SnapshotEvery = every
		if mod != nil {
			mod(o)
		}
	})
}

// installs counts snapshots that servers were handed mid-run by a leader.
func installs(w *World) (n int) {
	for _, id := range w.IDs() {
		for _, d := range w.Stream(id) {
			if !d.Start && d.Snapshot.Index > 0 {
				n++
			}
		}
	}
	return n
}

func compactions(w *World) (n int) {
	for _, r := range w.Trace() {
		if strings.HasPrefix(r.Text, "compact ") {
			n++
		}
	}
	return n
}

// A server cut off while the others compact cannot be caught up from the log
// any more; it must get a snapshot, load it, and then follow the log again.
func TestPartitionedServerCatchesUpFromASnapshot(t *testing.T) {
	w, s := snapCluster(t, 4, 0, 5, nil)
	w.RunUntil(60)
	w.Partition([]raft.ID{5}, []raft.ID{1, 2, 3, 4})
	for i := 0; i < 40; i++ {
		propose(w, fmt.Sprint("cmd", i))
		w.RunUntil(w.Now() + 3)
	}
	_, l := LeaderCount(w)
	if off := w.Process(l).(*raft.Node).Log().Offset(); off < 20 {
		t.Fatalf("leader compacted only through %d; the test needs the log to be gone", off)
	}
	if w.Process(5).(*raft.Node).CommitIndex() > 10 {
		t.Fatal("the isolated server should be far behind")
	}
	w.Heal()
	w.RunUntil(w.Now() + 100)
	propose(w, "after")
	w.RunUntil(w.Now() + 100)
	if s.Err != nil || w.SMErr != nil {
		t.Fatalf("safety=%v state=%v", s.Err, w.SMErr)
	}
	if installs(w) == 0 {
		t.Fatal("server 5 never received a snapshot")
	}
	if err := converge(w); err != nil {
		t.Fatal(err)
	}
	// Its state machine really did jump: it holds fewer entries than the commit index.
	if w.AppliedBase(5) < 20 {
		t.Fatalf("server 5 state machine base %d: it replayed instead of restoring", w.AppliedBase(5))
	}
}

// A restarted server must load its snapshot and replay only what follows it.
func TestRestartLoadsSnapshotThenReplaysTheTail(t *testing.T) {
	w, s := snapCluster(t, 9, 0, 4, nil)
	w.RunUntil(60)
	for i := 0; i < 30; i++ {
		propose(w, fmt.Sprint("c", i))
		w.RunUntil(w.Now() + 3)
	}
	w.RunUntil(w.Now() + 30)
	disk := w.Durable(2)
	if disk.Snapshot.Index == 0 || len(disk.Log) >= 30 {
		t.Fatalf("server 2 disk: snapshot %d, %d entries; compaction did not happen", disk.Snapshot.Index, len(disk.Log))
	}
	w.Crash(2)
	w.Restart(2)
	st := w.Stream(2)
	if last := st[len(st)-1]; !last.Start || last.Snapshot.Index != disk.Snapshot.Index {
		t.Fatalf("restart delivery %+v", last)
	}
	w.RunUntil(w.Now() + 50)
	if err := converge(w); err != nil || s.Err != nil {
		t.Fatalf("converge=%v safety=%v", err, s.Err)
	}
	if w.AppliedBase(2) != disk.Snapshot.Index {
		t.Fatalf("replayed from %d, snapshot was %d", w.AppliedBase(2), disk.Snapshot.Index)
	}
}

// The compacted file really is smaller than one holding the whole history.
func TestCompactionKeepsTheDiskSmall(t *testing.T) {
	run := func(every int) int {
		w, _ := snapCluster(t, 2, 0, every, nil)
		w.RunUntil(60)
		for i := 0; i < 200; i++ {
			propose(w, fmt.Sprintf("a-fairly-long-command-payload-%d", i))
			w.RunUntil(w.Now() + 2)
		}
		w.RunUntil(w.Now() + 50)
		return len(w.servers[1].synced)
	}
	plain, compacted := run(0), run(10)
	if compacted*3 > plain {
		t.Fatalf("disk with compaction is %d bytes, without %d", compacted, plain)
	}
	t.Logf("log file: %d bytes without compaction, %d with a snapshot every 10 entries", plain, compacted)
}

// Random loss, duplication, partitions, crashes (also mid-step) and restarts
// with frequent compaction. The five safety properties, the state-hash check
// and convergence must hold on every seed, and snapshots must really be
// installed along the way.
func TestSafetyWithSnapshotsAcrossSeeds(t *testing.T) {
	var inst, comp int
	for seed := uint64(1); seed <= 60; seed++ {
		w, s := snapCluster(t, seed, 0.1, 3, func(o *Options) { o.CrashRate = 0.002 })
		chaos(w, seed, 24)
		if err := converge(w); err != nil || s.Err != nil || w.SMErr != nil {
			t.Fatalf("seed %d: converge=%v safety=%v state=%v", seed, err, s.Err, w.SMErr)
		}
		inst += installs(w)
		comp += compactions(w)
	}
	if comp < 500 || inst < 10 {
		t.Fatalf("%d compactions and %d snapshot installs in 60 seeds: the test is not exercising snapshots", comp, inst)
	}
	t.Logf("%d compactions and %d snapshot installs over 60 seeds", comp, inst)
}

// Crash one server before each action it performs in a run full of
// compactions and a snapshot transfer, then restart it.
func TestEveryCrashPointWithSnapshots(t *testing.T) {
	script := func(w *World) {
		w.RunUntil(40)
		w.Partition([]raft.ID{4, 5}, []raft.ID{1, 2, 3})
		for i := 0; i < 10; i++ {
			propose(w, fmt.Sprint("c", i))
			w.RunUntil(w.Now() + 4)
		}
		w.Heal()
		w.RunUntil(w.Now() + 40)
	}
	total := map[raft.ID]int{}
	{
		w, _ := snapCluster(t, 21, 0, 2, nil)
		script(w)
		if installs(w) == 0 {
			t.Fatal("the script does not make anyone install a snapshot")
		}
		for _, id := range w.IDs() {
			total[id] = w.actions[id]
		}
	}
	points := 0
	for _, victim := range []raft.ID{1, 4} { // a likely leader, and a server that needs a snapshot
		for k := 1; k <= total[victim]; k++ {
			victim, k := victim, k
			w, s := snapCluster(t, 21, 0, 2, func(o *Options) {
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

// The state-hash check must catch a snapshot that does not stand for the
// committed prefix it claims to.
func TestWrongSnapshotContentIsCaught(t *testing.T) {
	w, _ := snapCluster(t, 4, 0, 5, nil)
	w.RunUntil(60)
	for i := 0; i < 12; i++ {
		propose(w, fmt.Sprint("x", i))
		w.RunUntil(w.Now() + 3)
	}
	if w.SMErr != nil {
		t.Fatal(w.SMErr)
	}
	// A "snapshot" that says it covers index 8 but carries another state.
	w.load(w.servers[3], raft.Snapshot{Index: 8, Term: 1, Data: encodeSM(8, 12345)})
	if w.SMErr == nil || !strings.Contains(w.SMErr.Error(), "state hash") {
		t.Fatalf("SMErr = %v", w.SMErr)
	}
}

// Runs with snapshots replay exactly from their seed.
func TestSnapshotRunsReplayExactly(t *testing.T) {
	run := func() uint64 {
		w, _ := snapCluster(t, 13, 0.1, 3, func(o *Options) { o.CrashRate = 0.002 })
		chaos(w, 13, 15)
		return w.Digest()
	}
	if a, b := run(), run(); a != b {
		t.Fatal("not reproducible")
	}
}

// Safety checker on hand-built snapshot views.
func TestCheckerUnderstandsCompactedLogs(t *testing.T) {
	l := []raft.Entry{e(1, 1, "a"), e(1, 2, "b"), e(2, 3, "c"), e(2, 4, "d")}
	ok := freshSafety()
	// Server 1 compacted through 2; server 2 holds everything; they agree.
	if err := ok.Check([]view{{1, true, 2, 4, l[2:], 2}, {2, false, 2, 3, l[:3], 0}}); err != nil {
		t.Fatalf("healthy compacted cluster flagged: %v", err)
	}
	// Leader compaction advancing is not shrinking.
	if err := ok.Check([]view{{1, true, 2, 4, l[3:], 3}}); err != nil {
		t.Fatalf("leader compacting its front flagged: %v", err)
	}
	bad := freshSafety()
	bad.Check([]view{{2, false, 2, 3, l[:3], 0}})
	if err := bad.Check([]view{{1, false, 2, 4, []raft.Entry{e(2, 3, "OTHER"), l[3]}, 2}}); err == nil {
		t.Fatal("a compacted server that disagrees with a committed entry must be caught")
	}
	if err := freshSafety().Check([]view{{1, false, 1, 1, l[2:], 2}}); err == nil {
		t.Fatal("a snapshot beyond the commit index must be caught")
	}
	// CheckServer: entries follow the snapshot base.
	srv := freshSafety()
	if err := srv.CheckServer(1, 4, 2, l[2:]); err != nil {
		t.Fatalf("healthy: %v", err)
	}
	if err := freshSafety().CheckServer(1, 4, 2, l[1:]); err == nil {
		t.Fatal("entries overlapping the snapshot must be caught")
	}
	if err := freshSafety().CheckServer(1, 3, 2, l[2:]); err == nil {
		t.Fatal("applied past commit must be caught")
	}
}
