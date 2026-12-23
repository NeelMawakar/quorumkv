package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

// pageData pulls the JSON back out of a generated page.
func pageData(t *testing.T, page string) replayData {
	t.Helper()
	const head = "const D = "
	i := strings.Index(page, head)
	if i < 0 {
		t.Fatal("no data in page")
	}
	dec := json.NewDecoder(strings.NewReader(page[i+len(head):]))
	var d replayData
	if err := dec.Decode(&d); err != nil {
		t.Fatalf("embedded data is not JSON: %v", err)
	}
	return d
}

func replayPageFor(t *testing.T, args ...string) (string, replayData) {
	t.Helper()
	var out bytes.Buffer
	if err := runReplay(append(args, "-out", "-"), &out); err != nil {
		t.Fatal(err)
	}
	return out.String(), pageData(t, out.String())
}

func TestReplayPageHoldsTheRun(t *testing.T) {
	page, d := replayPageFor(t, "-seed", "3")
	if d.Seed != 3 || d.Verdict != "ok" || d.Timeline == nil || len(d.Timeline.Servers) != 5 || len(d.Timeline.Events) == 0 {
		t.Fatalf("unexpected data: seed %d verdict %s", d.Seed, d.Verdict)
	}
	if d.Problems == nil {
		t.Fatal("problems must be an empty list, not null: the page maps over it")
	}
	if strings.Contains(page, "/*DATA*/") {
		t.Fatal("marker left in page")
	}
	// Same seed, same bytes: the page is as reproducible as the run.
	page2, _ := replayPageFor(t, "-seed", "3")
	if page != page2 {
		t.Fatal("same seed produced a different page")
	}
}

func TestReplayShowsAPlantedBugBeingCaught(t *testing.T) {
	failed := false
	for seed := 1; seed <= 12 && !failed; seed++ {
		_, d := replayPageFor(t, "-seed", strconv.Itoa(seed), "-bug", "early-ack")
		failed = d.Verdict == "FAILED" && len(d.Problems) > 0
	}
	if !failed {
		t.Fatal("early-ack never reported a problem in the replay")
	}
}

func TestReplayRejectsBadInput(t *testing.T) {
	var out bytes.Buffer
	for _, args := range [][]string{{"-bug", "nonsense"}, {"-servers", "0"}, {"-ops", "-1"}, {"-nope"}} {
		if err := runReplay(append(args, "-out", "-"), &out); err == nil {
			t.Fatalf("%v accepted", args)
		}
	}
}

func TestReplayDataCannotCloseTheScriptElement(t *testing.T) {
	page, err := renderReplay(replayData{Problems: []string{"</script><script>alert(1)</script> & <b>"}})
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(page, "</script>"); n != 1 {
		t.Fatalf("%d closing script tags, want 1", n)
	}
}
