package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestBenchCommandRunsARealCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real server processes")
	}
	var out bytes.Buffer
	args := []string{"-base-port", fmt.Sprint(freeBase(t, 3)), "-tick", "20ms", "-duration", "300ms", "-clients", "1,3", "-failovers", "1"}
	if err := runBench(args, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	s := out.String()
	for _, want := range []string{"## Environment", "- cpu:", "## Throughput and latency", "| 1 |", "| 3 |", "## Failover", "1. "} {
		if !strings.Contains(s, want) {
			t.Errorf("output lacks %q:\n%s", want, s)
		}
	}
}

func TestBenchRejectsBadFlags(t *testing.T) {
	for _, args := range [][]string{{"-n", "2"}, {"-clients", "x"}, {"-clients", "0"}} {
		if err := runBench(args, &bytes.Buffer{}); err == nil {
			t.Errorf("%v accepted", args)
		}
	}
}

func TestMedian(t *testing.T) {
	if got := median([]time.Duration{1, 2, 9}); got != 2 {
		t.Errorf("odd: %v", got)
	}
	if got := median([]time.Duration{171, 181}); got != 176 {
		t.Errorf("even: %v", got)
	}
}
