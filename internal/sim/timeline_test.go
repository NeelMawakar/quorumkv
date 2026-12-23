package sim

import (
	"strings"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func timelineWorld(t *testing.T, record bool) *World {
	t.Helper()
	ids := []raft.ID{1, 2, 3}
	w, err := NewWorld(Options{Seed: 9, IDs: ids, MinDelay: 1, MaxDelay: 3, DropRate: 0.1, DupRate: 0.05, Timeline: record,
		New: func(id raft.ID, d raft.Durable) Process {
			n, err := raft.New(raft.Config{ID: id, Peers: ids, Durable: d, Rand: func(k int) int { return int(id) * 3 % k }})
			if err != nil {
				t.Fatal(err)
			}
			return n
		}})
	if err != nil {
		t.Fatal(err)
	}
	w.RunUntil(60)
	if n, l := LeaderCount(w); n != 1 {
		t.Fatalf("want one leader, have %d", n)
	} else {
		w.Crash(l)
	}
	w.Partition([]raft.ID{1}, []raft.ID{2, 3})
	w.RunUntil(120)
	w.Heal()
	for _, id := range ids {
		w.Restart(id)
	}
	w.RunUntil(200)
	return w
}

func TestTimelineDoesNotChangeTheRun(t *testing.T) {
	a, b := timelineWorld(t, false), timelineWorld(t, true)
	if a.Digest() != b.Digest() {
		t.Fatal("recording a timeline changed the run")
	}
	if a.Timeline() != nil {
		t.Fatal("timeline present although it was not asked for")
	}
}

func TestTimelineMatchesTheTrace(t *testing.T) {
	w := timelineWorld(t, true)
	tl := w.Timeline()
	count := map[string]int{}
	for i, e := range tl.Events {
		count[e.Kind]++
		if i > 0 && e.T < tl.Events[i-1].T {
			t.Fatalf("events out of order at %d: %d after %d", i, e.T, tl.Events[i-1].T)
		}
		if e.Kind == "send" && e.Arrive <= e.T {
			t.Fatalf("message arrives at %d, sent at %d", e.Arrive, e.T)
		}
	}
	// Every text trace line about delivery, loss, crashes and partitions has a structured twin.
	text := map[string]int{}
	for _, r := range w.Trace() {
		switch {
		case strings.HasPrefix(r.Text, "deliver "):
			text["deliver"]++
		case strings.HasPrefix(r.Text, "drop(loss)"):
			text["lost"]++
		case strings.HasPrefix(r.Text, "drop(partition)"):
			text["cut"]++
		case strings.HasPrefix(r.Text, "crash"):
			text["crash"]++
		case strings.HasPrefix(r.Text, "restart"):
			text["restart"]++
		case strings.HasPrefix(r.Text, "partition"):
			text["partition"]++
		case strings.HasPrefix(r.Text, "heal"):
			text["heal"]++
		}
	}
	for k, n := range text {
		if count[k] != n {
			t.Errorf("%s: trace has %d, timeline %d", k, n, count[k])
		}
	}
	if count["send"] == 0 || count["crash"] == 0 || count["cut"] == 0 && count["partition"] == 0 {
		t.Fatalf("the scripted faults are missing from the timeline: %v", count)
	}
	if tl.End != 200 {
		t.Fatalf("end = %d", tl.End)
	}
}

func TestTimelineFramesTrackServerState(t *testing.T) {
	w := timelineWorld(t, true)
	tl := w.Timeline()
	sawLeader, sawDown := false, false
	for i, f := range tl.Frames {
		if len(f.Nodes) != 3 {
			t.Fatalf("frame %d has %d nodes", i, len(f.Nodes))
		}
		if i > 0 {
			if f.T < tl.Frames[i-1].T || sameNodes(f.Nodes, tl.Frames[i-1].Nodes) {
				t.Fatalf("frame %d repeats or precedes the one before", i)
			}
		}
		for _, n := range f.Nodes {
			sawLeader = sawLeader || n.Role == "leader"
			sawDown = sawDown || !n.Up
			if !n.Up && n.Role != "" {
				t.Fatalf("a crashed server has a role: %+v", n)
			}
		}
	}
	if !sawLeader || !sawDown {
		t.Fatalf("leader seen %v, crash seen %v", sawLeader, sawDown)
	}
	// The last frame is the live state.
	last := tl.Frames[len(tl.Frames)-1]
	for _, n := range last.Nodes {
		live := w.Process(n.ID).(*raft.Node)
		if !n.Up || n.Term != live.Term() || n.Role != live.Role().String() || n.Commit != live.CommitIndex() {
			t.Fatalf("last frame %+v differs from server %d: %v term %d", n, n.ID, live.Role(), live.Term())
		}
	}
}

func TestTimelineRecordsMessagesThatReachACrashedServer(t *testing.T) {
	tl := timelineWorld(t, true).Timeline()
	dead := 0
	for _, e := range tl.Events {
		if e.Kind == "dead" {
			dead++
			if e.Msg == "" || e.To == 0 {
				t.Fatalf("incomplete event %+v", e)
			}
		}
	}
	if dead == 0 {
		t.Fatal("a leader crashed with traffic in flight, yet no message was recorded as arriving at a dead server")
	}
}
