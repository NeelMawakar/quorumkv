package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/neelmawakar/quorumkv/internal/kvsim"
	"github.com/neelmawakar/quorumkv/internal/sim"
)

//go:embed replay.html
var replayPage string

// replayData is what the page reads: the run's settings, what the checkers
// said, and the timeline.
type replayData struct {
	Seed      uint64        `json:"seed,string"` // a string: JavaScript numbers lose digits above 2^53
	Bug       string        `json:"bug"`
	Faults    bool          `json:"faults"`
	Verdict   string        `json:"verdict"`
	Problems  []string      `json:"problems"`
	Ops       int           `json:"ops"`
	Digest    string        `json:"digest"`
	Snapshots int           `json:"snapshots"`
	Timeline  *sim.Timeline `json:"timeline"`
}

// runReplay runs one simulation with the structured timeline on and writes
// it, with the viewer, as a single self-contained HTML file.
func runReplay(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	seed := fs.Uint64("seed", 1, "simulation seed; the same seed always gives the same run")
	servers := fs.Int("servers", 5, "number of servers")
	clients := fs.Int("clients", 4, "number of clients")
	ops := fs.Int("ops", 12, "operations per client")
	faults := fs.Bool("faults", true, "crashes, restarts, partitions and message loss")
	snap := fs.Int("snapshot-every", 0, "snapshot after this many applied entries (0: never)")
	bugName := fs.String("bug", "none", "plant a bug to watch it get caught: no-sessions, local-reads, early-ack, no-sync, snapshot-no-sessions, unconfirmed-reads, unsafe-lease")
	out := fs.String("out", "replay.html", "output file (- for standard output)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	bug, err := kvsim.ParseBug(*bugName)
	if err != nil {
		return err
	}
	if *servers < 1 || *clients < 1 || *ops < 1 {
		return fmt.Errorf("replay: -servers, -clients and -ops must be positive")
	}
	o := kvsim.Run(kvsim.Config{Seed: *seed, Servers: *servers, Clients: *clients, OpsPerClient: *ops,
		Faults: *faults, SnapshotEvery: *snap, Bug: bug, Record: true})
	d := replayData{Seed: *seed, Bug: bug.String(), Faults: *faults, Ops: len(o.History),
		Digest: fmt.Sprintf("%016x", o.TraceDigest), Snapshots: o.Snapshots, Timeline: o.Timeline, Verdict: "ok", Problems: []string{}}
	if o.Failed() {
		d.Verdict = "FAILED"
	}
	if !o.Lin.OK {
		d.Problems = append(d.Problems, o.Lin.String())
	}
	for _, e := range []error{o.SafetyErr, o.ReplyErr, o.StateErr} {
		if e != nil {
			d.Problems = append(d.Problems, e.Error())
		}
	}
	if o.Unfinished > 0 {
		d.Problems = append(d.Problems, fmt.Sprintf("%d clients did not finish", o.Unfinished))
	}
	page, err := renderReplay(d)
	if err != nil {
		return err
	}
	if *out == "-" {
		_, err = io.WriteString(stdout, page)
		return err
	}
	if err := os.WriteFile(*out, []byte(page), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "wrote %s: seed %d, %s, %d events, %d state changes, %d operations\n",
		*out, *seed, d.Verdict, len(d.Timeline.Events), len(d.Timeline.Frames), d.Ops)
	for _, p := range d.Problems {
		fmt.Fprintln(stdout, "  problem:", p)
	}
	return nil
}

// renderReplay puts the data into the page. encoding/json escapes <, > and &,
// so the data cannot close the script element.
func renderReplay(d replayData) (string, error) {
	b, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	const marker = "/*DATA*/null"
	if strings.Count(replayPage, marker) != 1 {
		return "", fmt.Errorf("replay page has no data marker")
	}
	return strings.Replace(replayPage, marker, string(b), 1), nil
}
