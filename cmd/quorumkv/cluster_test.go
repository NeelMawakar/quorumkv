package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neelmawakar/quorumkv/internal/client"
	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/kvsim"
	"github.com/neelmawakar/quorumkv/internal/lin"
)

var binary string // the built quorumkv, shared by the tests

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "quorumkv-bin")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "quorumkv")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build failed: %v\n%s", err, out)
		os.Exit(1)
	}
	serverExe = binary
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// freeBase finds n consecutive free loopback ports.
func freeBase(t *testing.T, n int) int {
	t.Helper()
	for try := 0; try < 100; try++ {
		base := 20000 + rand.Intn(30000)
		var lns []net.Listener
		ok := true
		for i := 0; i < n; i++ {
			ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				ok = false
				break
			}
			lns = append(lns, ln)
		}
		for _, ln := range lns {
			ln.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free ports")
	return 0
}

// startCluster runs the cluster command in-process with a pipe for its
// stdin, so the test can type "kill 2" the way a person would.
type liveCluster struct {
	addrs   []string
	stdin   *io.PipeWriter
	out     *syncBuf
	done    chan error
	command sync.Mutex
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func startCluster(t *testing.T, n int) *liveCluster {
	t.Helper()
	base := freeBase(t, n)
	pr, pw := io.Pipe()
	lc := &liveCluster{stdin: pw, out: &syncBuf{}, done: make(chan error, 1)}
	for i := 0; i < n; i++ {
		lc.addrs = append(lc.addrs, fmt.Sprintf("127.0.0.1:%d", base+i))
	}
	go func() {
		lc.done <- runCluster([]string{"-n", fmt.Sprint(n), "-base-port", fmt.Sprint(base), "-dir", t.TempDir(), "-tick", "20ms"}, pr, lc.out)
	}()
	t.Cleanup(func() {
		fmt.Fprintln(pw, "quit")
		select {
		case <-lc.done:
		case <-time.After(15 * time.Second):
			t.Error("cluster did not shut down")
		}
	})
	waitOut(t, lc, "commands:")
	return lc
}

func waitOut(t *testing.T, lc *liveCluster, want string) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if strings.Contains(lc.out.String(), want) {
			return
		}
	}
	t.Fatalf("never saw %q in:\n%s", want, lc.out.String())
}

// do sends one supervisor command and waits for it to be acknowledged.
func (lc *liveCluster) do(t *testing.T, line, ack string) {
	t.Helper()
	lc.command.Lock()
	defer lc.command.Unlock()
	before := strings.Count(lc.out.String(), ack)
	fmt.Fprintln(lc.stdin, line)
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if strings.Count(lc.out.String(), ack) > before {
			return
		}
	}
	t.Fatalf("%q was not acknowledged with %q:\n%s", line, ack, lc.out.String())
}

func cli(t *testing.T, lc *liveCluster, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	var o, e bytes.Buffer
	full := append([]string{args[0], "-servers", strings.Join(lc.addrs, ","), "-timeout", "20s"}, args[1:]...)
	err := runClient(full[0], full[1:], &o, &e)
	if err != nil {
		if x, ok := err.(exitError); ok {
			return o.String(), e.String(), int(x)
		}
		return o.String(), err.Error(), 1
	}
	return o.String(), e.String(), 0
}

func TestCommandLineAgainstACluster(t *testing.T) {
	lc := startCluster(t, 3)
	if out, errs, code := cli(t, lc, "put", "color", "blue"); code != 0 || out != "OK\n" {
		t.Fatalf("put: %q %q %d", out, errs, code)
	}
	if out, _, code := cli(t, lc, "get", "color"); code != 0 || out != "blue\n" {
		t.Fatalf("get: %q %d", out, code)
	}
	if _, errs, code := cli(t, lc, "get", "nothing"); code != 3 || !strings.Contains(errs, "not found") {
		t.Fatalf("get missing: %q %d", errs, code)
	}
	if _, errs, code := cli(t, lc, "cas", "color", "red", "green"); code != 3 || !strings.Contains(errs, `"blue"`) {
		t.Fatalf("cas with the wrong expectation: %q %d", errs, code)
	}
	if _, _, code := cli(t, lc, "cas", "color", "blue", "green"); code != 0 {
		t.Fatalf("cas with the right expectation: %d", code)
	}
	if _, _, code := cli(t, lc, "cas", "-absent", "fresh", "1"); code != 0 {
		t.Fatalf("cas -absent: %d", code)
	}
	if _, _, code := cli(t, lc, "cas", "-absent", "fresh", "2"); code != 3 {
		t.Fatalf("second cas -absent: %d", code)
	}
	// Kill a server with SIGKILL while the cluster runs; commands keep working.
	lc.do(t, "kill 1", "server 1 stopped")
	if _, errs, code := cli(t, lc, "put", "color", "after-kill"); code != 0 {
		t.Fatalf("put with one server down: %q", errs)
	}
	// Bring it back; then kill a different one, so the restarted server's log is needed.
	lc.do(t, "start 1", "server 1 started")
	lc.do(t, "kill 2", "server 2 stopped")
	if out, errs, code := cli(t, lc, "get", "color"); code != 0 || out != "after-kill\n" {
		t.Fatalf("get after restarting 1 and killing 2: %q %q %d", out, errs, code)
	}
	if _, _, code := cli(t, lc, "delete", "color"); code != 0 {
		t.Fatal("delete")
	}
	if _, _, code := cli(t, lc, "delete", "color"); code != 3 {
		t.Fatal("second delete should say not found")
	}
	// A usage error is an error, not a "not found".
	if _, _, code := cli(t, lc, "put", "only-key"); code != 1 {
		t.Errorf("wrong argument count gave code %d", code)
	}
}

func TestServerRejectsBadArguments(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-id", "1"},
		{"-id", "1", "-peers", "1=a:1", "-data", ""},
		{"-id", "1", "-peers", "x=a:1", "-data", "d"},
		{"-id", "1", "-peers", "1=a:1,1=b:2", "-data", "d"},
		{"-id", "2", "-peers", "1=127.0.0.1:1", "-data", t.TempDir()},
	} {
		if err := runServer(args); err == nil {
			t.Errorf("runServer(%v) succeeded", args)
		}
	}
}

// TestKillingServersKeepsHistoryLinearizable is the point of the item: real
// processes, real sockets and real files, with SIGKILL arriving at random
// moments while clients read and write, and then the same checker that judged
// the simulated runs judges what the clients saw.
func TestKillingServersKeepsHistoryLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 15 seconds")
	}
	lc := startCluster(t, 3)
	var clock atomic.Int64
	var mu sync.Mutex
	var history []lin.Op
	var completed, pending atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	keys := []string{"a", "b", "c"}
	for ci := 1; ci <= 4; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(ci)))
			c, err := client.New(lc.addrs, client.Options{ID: uint64(ci), AttemptTimeout: 2 * time.Second})
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				cmd := kv.Command{Key: keys[rng.Intn(len(keys))]}
				val := []byte(fmt.Sprintf("c%d-%d", ci, n))
				switch r := rng.Intn(10); {
				case r < 4:
					cmd.Op = kv.Get
				case r < 7:
					cmd.Op, cmd.Value = kv.Put, val
				case r < 8:
					cmd.Op = kv.Delete
				default:
					cmd.Op, cmd.Value, cmd.ExpectAbsent = kv.CAS, val, true
					if rng.Intn(2) == 0 {
						cmd.ExpectAbsent, cmd.Expect = false, []byte(fmt.Sprintf("c%d-%d", rng.Intn(4)+1, rng.Intn(n+1)))
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				call := clock.Add(1)
				res, err := c.Do(ctx, cmd)
				ret := clock.Add(1)
				cancel()
				op := lin.Op{Client: uint64(ci), Call: call, Input: cmd}
				if err != nil {
					// No reply: it may or may not have run.
					op.Pending = true
					pending.Add(1)
				} else {
					op.Return, op.Output = ret, res
					completed.Add(1)
				}
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
				if err != nil {
					return // a session whose command is unresolved must not send another
				}
			}
		}(ci)
	}
	// Chaos: kill one server at a time, always leaving a majority, restart it a little later.
	rng := rand.New(rand.NewSource(99))
	kills := 0
	end := time.Now().Add(12 * time.Second)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(300+rng.Intn(700)) * time.Millisecond)
		i := rng.Intn(3) + 1
		lc.do(t, fmt.Sprintf("kill %d", i), fmt.Sprintf("server %d stopped", i))
		kills++
		time.Sleep(time.Duration(200+rng.Intn(800)) * time.Millisecond)
		lc.do(t, fmt.Sprintf("start %d", i), fmt.Sprintf("server %d started", i))
	}
	close(stop)
	wg.Wait()
	res := lin.Check(kvsim.Model, history)
	t.Logf("%d servers killed with SIGKILL; %d operations completed, %d unresolved; linearizable=%v", kills, completed.Load(), pending.Load(), res.OK)
	if !res.OK {
		t.Fatalf("history is not linearizable: %v", res)
	}
	if completed.Load() < 50 {
		t.Errorf("only %d operations completed: the cluster made too little progress to prove anything", completed.Load())
	}
	if kills < 3 {
		t.Errorf("only %d kills", kills)
	}
}
