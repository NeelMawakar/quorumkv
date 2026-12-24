package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/neelmawakar/quorumkv/internal/bench"
)

// runBench starts a real local cluster (separate server processes, real
// files, real fsync) and measures it through the client library. Output is
// Markdown, so it can be pasted into the README together with the machine
// description it prints first.
func runBench(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	n := fs.Int("n", 3, "number of servers")
	base := fs.Int("base-port", 7101, "server i listens on 127.0.0.1:base-port+i-1")
	dir := fs.String("dir", "", "data directory; its disk decides fsync cost (default: a temporary directory)")
	tick := fs.Duration("tick", 50*time.Millisecond, "logical tick of the servers; elections take 10-20 ticks")
	dur := fs.Duration("duration", 5*time.Second, "length of each throughput run")
	clients := fs.String("clients", "1,4,16,64", "comma-separated client counts for the throughput runs")
	size := fs.Int("value-size", 128, "bytes per value")
	rounds := fs.Int("failovers", 5, "how many times to kill the leader (0 skips)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *n < 3 || *n > 9 {
		return fmt.Errorf("-n must be between 3 and 9 (failover needs a surviving majority)")
	}
	var counts []int
	for _, f := range strings.Split(*clients, ",") {
		c, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || c < 1 {
			return fmt.Errorf("bad -clients entry %q", f)
		}
		counts = append(counts, c)
	}
	exe := serverExe
	var err error
	if exe == "" {
		if exe, err = os.Executable(); err != nil {
			return err
		}
	}
	root := *dir
	if root == "" {
		if root, err = os.MkdirTemp("", "quorumkv-bench-"); err != nil {
			return err
		}
		defer os.RemoveAll(root)
	}
	var spec, addrs []string
	for i := 1; i <= *n; i++ {
		a := fmt.Sprintf("127.0.0.1:%d", *base+i-1)
		spec = append(spec, fmt.Sprintf("%d=%s", i, a))
		addrs = append(addrs, a)
	}
	sup := &supervisor{exe: exe, root: root, peers: strings.Join(spec, ","), tick: *tick, procs: map[int]*exec.Cmd{}, out: io.Discard}
	defer sup.stopAll()
	for i := 1; i <= *n; i++ {
		if err := sup.start(i); err != nil {
			return err
		}
	}

	fmt.Fprintf(out, "## Environment\n\n")
	fmt.Fprintf(out, "- date: %s\n- cpu: %s, %d logical CPUs, %s/%s\n- go: %s\n- data directory: %s (%s)\n",
		time.Now().UTC().Format("2006-01-02"), cpuModel(), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH,
		runtime.Version(), root, fsType(root))
	fmt.Fprintf(out, "- cluster: %d server processes on loopback, tick %v (election timeout 10-20 ticks = %v-%v, heartbeat every 2 ticks)\n",
		*n, *tick, 10**tick, 20**tick)
	fmt.Fprintf(out, "- workload: closed loop, one Put at a time per client, %d-byte values, %v per run\n\n", *size, *dur)

	fmt.Fprintf(out, "## Throughput and latency\n\n| clients | commits/s | p50 | p95 | p99 | max | errors |\n|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, c := range counts {
		r, err := bench.RunThroughput(addrs, c, *size, *dur)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "| %d | %.0f | %s | %s | %s | %s | %d |\n", r.Clients, r.OpsPerSecond(), ms(r.P50), ms(r.P95), ms(r.P99), ms(r.Max), r.Errors)
	}

	if *rounds > 0 {
		kill := func(addr string) error { return sup.signal(indexOf(addrs, addr)+1, 9) }
		restart := func(addr string) error { return sup.start(indexOf(addrs, addr) + 1) }
		fo, err := bench.Failover(addrs, *rounds, 2*time.Second, kill, restart)
		fmt.Fprintf(out, "\n## Failover\n\nTime from the leader's SIGKILL until a write sent afterwards commits, %d rounds:\n\n", len(fo))
		for i, d := range fo {
			fmt.Fprintf(out, "%d. %s\n", i+1, ms(d))
		}
		if len(fo) > 0 {
			s := append([]time.Duration(nil), fo...)
			sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
			fmt.Fprintf(out, "\nmin %s, median %s, max %s\n", ms(s[0]), ms(median(s)), ms(s[len(s)-1]))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func indexOf(list []string, s string) int {
	for i, v := range list {
		if v == s {
			return i
		}
	}
	return -1
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2f ms", float64(d)/float64(time.Millisecond)) }

// cpuModel reads the processor name on Linux and says "unknown" elsewhere.
func cpuModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == "model name" {
			return strings.TrimSpace(v)
		}
	}
	return "unknown"
}

// fsType names the file system holding dir, found by the longest matching
// mount point in /proc/mounts, or "unknown".
func fsType(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "unknown"
	}
	if r, err := filepath.EvalSymlinks(abs); err == nil {
		abs = r
	}
	b, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return "unknown"
	}
	best, typ := -1, "unknown"
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		m := f[1]
		if (abs == m || strings.HasPrefix(abs, strings.TrimSuffix(m, "/")+"/")) && len(m) > best {
			best, typ = len(m), f[2]
		}
	}
	return typ
}

// median of sorted durations; for an even count, the mean of the middle two.
func median(s []time.Duration) time.Duration {
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}
