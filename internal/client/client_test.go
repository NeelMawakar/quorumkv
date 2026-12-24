package client

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/wire"
)

func TestNoServersMeansContextError(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close() // nothing listens here now
	c, err := New([]string{addr}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, _, err := c.Get(ctx, "k"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Error("Do ignored the context deadline")
	}
	if _, err := New(nil, Options{}); err == nil {
		t.Error("a client with no addresses was created")
	}
}

// fake is a server that replies as the test scripts, to check how the client
// reacts to redirects, stale replies and retries.
func fake(t *testing.T, handle func(cmd kv.Command, n int) []wire.Response) (addr string, seen *[]kv.Command) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var cmds []kv.Command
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
					cmds = append(cmds, cmd)
					for _, r := range handle(cmd, len(cmds)) {
						wire.WriteFrame(conn, wire.TypeResponse, wire.EncodeResponse(r))
					}
				}
			}()
		}
	}()
	return ln.Addr().String(), &cmds
}

func TestFollowsLeaderHintAndKeepsSequenceNumberOnRetry(t *testing.T) {
	leader, leaderSeen := fake(t, func(c kv.Command, n int) []wire.Response {
		if n == 1 { // pretend the first reply was lost: answer busy, the client must retry the same command
			return []wire.Response{{Client: c.Client, Seq: c.Seq, Status: wire.StatusBusy}}
		}
		return []wire.Response{
			{Client: c.Client, Seq: c.Seq - 1, Status: wire.StatusOK}, // a late reply to an older command is ignored
			{Client: c.Client, Seq: c.Seq, Status: wire.StatusOK, Result: kv.Result{OK: true}},
		}
	})
	follower, _ := fake(t, func(c kv.Command, n int) []wire.Response {
		return []wire.Response{{Client: c.Client, Seq: c.Seq, Status: wire.StatusNotLeader, Leader: leader}}
	})
	c, _ := New([]string{follower, leader}, Options{ID: 77})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got := c.Leader(); got != "" {
		t.Errorf("Leader() = %q before any command, want empty", got)
	}
	if err := c.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := c.Leader(); got != leader {
		t.Errorf("Leader() = %q, want the server that answered (%q), not the follower (%q)", got, leader, follower)
	}
	cmds := *leaderSeen
	if len(cmds) != 2 || cmds[0].Seq != 1 || cmds[1].Seq != 1 || cmds[0].Client != 77 {
		t.Fatalf("leader saw %+v, want the same command (client 77, seq 1) twice", cmds)
	}
	if err := c.Put(ctx, "k", []byte("w")); err != nil {
		t.Fatal(err)
	}
	if got := (*leaderSeen)[len(*leaderSeen)-1].Seq; got != 2 {
		t.Errorf("the next command has seq %d, want 2", got)
	}
}

func TestServerRejectionIsAnError(t *testing.T) {
	addr, _ := fake(t, func(c kv.Command, n int) []wire.Response {
		return []wire.Response{{Client: c.Client, Seq: c.Seq, Status: wire.StatusOK, Result: kv.Result{Stale: true}}}
	})
	c, _ := New([]string{addr}, Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Put(ctx, "k", nil); err == nil {
		t.Fatal("a stale reply was reported as success")
	}
}

// A server that takes commands only after a delay: with a small MaxBackoff
// the client notices soon after it becomes ready; it must not sleep through
// a long back-off first.
func TestMaxBackoffBoundsTheDelayAfterRecovery(t *testing.T) {
	var readyAt atomic.Int64
	readyAt.Store(time.Now().Add(450 * time.Millisecond).UnixNano())
	addr, _ := fake(t, func(c kv.Command, n int) []wire.Response {
		if time.Now().UnixNano() < readyAt.Load() {
			return []wire.Response{{Client: c.Client, Seq: c.Seq, Status: wire.StatusBusy}}
		}
		return []wire.Response{{Client: c.Client, Seq: c.Seq, Status: wire.StatusOK}}
	})
	c, _ := New([]string{addr}, Options{MaxBackoff: 10 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Put(ctx, "k", nil); err != nil {
		t.Fatal(err)
	}
	if late := time.Since(time.Unix(0, readyAt.Load())); late > 100*time.Millisecond {
		t.Errorf("committed %v after the server was ready; a 10ms back-off cap should be much closer", late)
	}
	// With the default, the same wait ends on a doubling schedule (20, 60, 140, 300, 600ms...),
	// so the command is only retried at 600ms: the cap is what made the difference above.
	readyAt.Store(time.Now().Add(450 * time.Millisecond).UnixNano())
	d, _ := New([]string{addr}, Options{})
	start := time.Now()
	if err := d.Put(ctx, "k", nil); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 550*time.Millisecond {
		t.Errorf("default back-off retried after %v; expected the schedule to overshoot to about 600ms", time.Since(start))
	}
}
