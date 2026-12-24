package bench

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/wire"
)

func TestPercentileNearestRank(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, time.Duration(i))
	}
	for _, c := range []struct {
		p    float64
		want time.Duration
	}{{0, 1}, {1, 1}, {50, 50}, {95, 95}, {99, 99}, {99.5, 100}, {100, 100}} {
		if got := Percentile(s, c.p); got != c.want {
			t.Errorf("p%v = %v, want %v", c.p, got, c.want)
		}
	}
	if Percentile(nil, 50) != 0 {
		t.Error("percentile of nothing should be 0")
	}
	if got := Percentile([]time.Duration{7}, 99); got != 7 {
		t.Errorf("single sample: got %v", got)
	}
}

// fakeServer answers every command with handle(cmd). It stands in for a
// cluster so the measurements can be checked against known behaviour.
func fakeServer(t *testing.T, handle func(cmd kv.Command) wire.Response) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				for {
					_, p, err := wire.ReadFrame(conn)
					if err != nil {
						return
					}
					cmd, _ := wire.DecodeRequest(p)
					r := handle(cmd)
					r.Client, r.Seq = cmd.Client, cmd.Seq
					wire.WriteFrame(conn, wire.TypeResponse, wire.EncodeResponse(r))
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func TestRunThroughputCountsCommitsAndOrdersPercentiles(t *testing.T) {
	var served atomic.Int64
	addr := fakeServer(t, func(kv.Command) wire.Response {
		served.Add(1)
		time.Sleep(2 * time.Millisecond)
		return wire.Response{Status: wire.StatusOK}
	})
	r, err := RunThroughput([]string{addr}, 3, 16, 400*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if r.Errors != 0 || r.Ops == 0 {
		t.Fatalf("ops %d errors %d", r.Ops, r.Errors)
	}
	// 3 clients, each at most one command per 2ms, so at most ~600 in 400ms.
	if r.Ops > 700 {
		t.Errorf("%d ops in 400ms from 3 closed-loop clients with a 2ms server is impossible", r.Ops)
	}
	if int64(r.Ops) > served.Load() {
		t.Errorf("reported %d commits but the server only saw %d", r.Ops, served.Load())
	}
	if !(r.P50 >= 2*time.Millisecond && r.P50 <= r.P95 && r.P95 <= r.P99 && r.P99 <= r.Max) {
		t.Errorf("latencies out of order: p50 %v p95 %v p99 %v max %v", r.P50, r.P95, r.P99, r.Max)
	}
	if r.Duration < 400*time.Millisecond || r.OpsPerSecond() <= 0 {
		t.Errorf("duration %v, ops/s %v", r.Duration, r.OpsPerSecond())
	}
}

func TestRunThroughputRejectsBadInput(t *testing.T) {
	for _, c := range [][3]int{{0, 1, 1}, {1, -1, 1}, {1, 1, 0}} {
		if _, err := RunThroughput([]string{"127.0.0.1:1"}, c[0], c[1], time.Duration(c[2])*time.Millisecond); err == nil {
			t.Errorf("clients=%d size=%d dur=%dms accepted", c[0], c[1], c[2])
		}
	}
}

// Server A leads until it is killed. Server B refuses (redirecting to A)
// until 200ms after the kill, and then leads. The measured failover must be
// about 200ms, and the kill must target A, the leader the client saw.
func TestFailoverMeasuresTimeUntilANewLeaderCommits(t *testing.T) {
	var killedAt atomic.Int64 // unix nanos, 0 while A lives
	const election = 200 * time.Millisecond
	var a, b string
	a = fakeServer(t, func(kv.Command) wire.Response {
		if killedAt.Load() != 0 {
			time.Sleep(50 * time.Millisecond)
			return wire.Response{Status: wire.StatusBusy} // stands in for a dead process
		}
		return wire.Response{Status: wire.StatusOK}
	})
	b = fakeServer(t, func(kv.Command) wire.Response {
		if k := killedAt.Load(); k != 0 && time.Since(time.Unix(0, k)) >= election {
			return wire.Response{Status: wire.StatusOK}
		}
		return wire.Response{Status: wire.StatusNotLeader, Leader: a}
	})
	var killed, restarted []string
	got, err := Failover([]string{b, a}, 2, 10*time.Millisecond,
		func(addr string) error {
			killed = append(killed, addr)
			killedAt.Store(time.Now().UnixNano())
			return nil
		},
		func(addr string) error {
			restarted = append(restarted, addr)
			killedAt.Store(0) // A is back and leads again
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d rounds, want 2", len(got))
	}
	for i, d := range got {
		if d < election-20*time.Millisecond || d > election+800*time.Millisecond {
			t.Errorf("round %d: failover %v, want about %v", i, d, election)
		}
	}
	if len(killed) != 2 || killed[0] != a || len(restarted) != 2 || restarted[0] != a {
		t.Errorf("killed %v restarted %v, want the leader %s each round", killed, restarted, a)
	}
}

func TestFailoverReportsAKillError(t *testing.T) {
	a := fakeServer(t, func(kv.Command) wire.Response { return wire.Response{Status: wire.StatusOK} })
	got, err := Failover([]string{a}, 3, 0, func(string) error { return net.ErrClosed }, func(string) error { return nil })
	if err == nil || len(got) != 0 {
		t.Fatalf("got %v, %v; want the kill error and no results", got, err)
	}
}
