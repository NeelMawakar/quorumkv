// Package bench measures a running quorumkv cluster from the outside, the way
// a client sees it: how many commands per second it commits, how long each
// takes, and how long writes stop when the leader is killed.
//
// It knows nothing about processes. Failover gets two callbacks that stop and
// restart a server, so tests can use in-process servers and the command line
// can use real ones.
package bench

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/neelmawakar/quorumkv/internal/client"
)

// Percentile returns the p-th percentile (0..100) of sorted durations using
// the nearest-rank method: the smallest value with at least p% of the samples
// at or below it. It returns 0 for an empty slice.
func Percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(p/100*float64(len(sorted)) + 0.999999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// Throughput is the outcome of one closed-loop run.
type Throughput struct {
	Clients            int
	ValueSize          int
	Duration           time.Duration // measured wall time
	Ops                int           // commands that committed
	Errors             int           // commands that did not commit before their deadline
	P50, P95, P99, Max time.Duration
}

// OpsPerSecond is committed commands per second of wall time.
func (t Throughput) OpsPerSecond() float64 {
	if t.Duration <= 0 {
		return 0
	}
	return float64(t.Ops) / t.Duration.Seconds()
}

// RunThroughput starts clients sessions, each issuing one Put at a time (a
// closed loop: the next starts when the last committed) to its own key for
// duration, and returns the count and latency distribution. Latencies are
// measured per command from send to commit, including client-side retries.
func RunThroughput(addrs []string, clients, valueSize int, duration time.Duration) (Throughput, error) {
	if clients < 1 || valueSize < 0 || duration <= 0 {
		return Throughput{}, fmt.Errorf("bench: need clients >= 1, value size >= 0 and a positive duration")
	}
	cs := make([]*client.Client, clients)
	for i := range cs {
		c, err := client.New(addrs, client.Options{})
		if err != nil {
			return Throughput{}, err
		}
		defer c.Close()
		cs[i] = c
	}
	value := make([]byte, valueSize)
	// Warm up: the first command finds the leader and opens connections.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	for i, c := range cs {
		if err := c.Put(ctx, fmt.Sprintf("bench-%d", i), value); err != nil {
			cancel()
			return Throughput{}, fmt.Errorf("bench: warm-up put: %w", err)
		}
	}
	cancel()

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		lat  []time.Duration
		errs int
	)
	start := time.Now()
	end := start.Add(duration)
	for i, c := range cs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("bench-%d", i)
			var mine []time.Duration
			bad := 0
			for time.Now().Before(end) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				t0 := time.Now()
				err := c.Put(ctx, key, value)
				d := time.Since(t0)
				cancel()
				if err != nil {
					bad++
					continue
				}
				mine = append(mine, d)
			}
			mu.Lock()
			lat = append(lat, mine...)
			errs += bad
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	r := Throughput{Clients: clients, ValueSize: valueSize, Duration: elapsed, Ops: len(lat), Errors: errs}
	if len(lat) > 0 {
		r.P50, r.P95, r.P99, r.Max = Percentile(lat, 50), Percentile(lat, 95), Percentile(lat, 99), lat[len(lat)-1]
	}
	return r, nil
}

// Failover kills the current leader rounds times and measures how long the
// cluster takes to commit a write again.
//
// A prober client writes in a loop and retries every 10ms at most, so that
// its own back-off does not add to the figure. Each round it waits for a commit, takes
// the address of the server that answered (the leader) from the client, calls
// kill, and records the time from kill's return until the next commit of a
// command that was sent after kill returned. kill must return only once the
// server is really gone, so such a commit comes from a new leader; the figure leaves out the few milliseconds kill itself
// takes. Then restart brings the server back and Failover waits settle
// before the next round, so the cluster is whole again.
func Failover(addrs []string, rounds int, settle time.Duration, kill, restart func(addr string) error) ([]time.Duration, error) {
	c, err := client.New(addrs, client.Options{AttemptTimeout: 500 * time.Millisecond, DialTimeout: 200 * time.Millisecond, MaxBackoff: 10 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	stop := make(chan struct{})
	type commit struct{ started, done time.Time }
	commits := make(chan commit, 1024) // successful commits, in order
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			started := time.Now()
			err := c.Put(ctx, "failover", []byte("x"))
			cancel()
			if err != nil {
				continue
			}
			select {
			case commits <- commit{started, time.Now()}:
			default: // nobody is reading right now; drop the oldest
				select {
				case <-commits:
				default:
				}
				select {
				case commits <- commit{started, time.Now()}:
				default:
				}
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()

	// next waits for a commit whose command was sent after the given time.
	next := func(after time.Time, timeout time.Duration) (time.Time, error) {
		deadline := time.After(timeout)
		for {
			select {
			case cm := <-commits:
				if cm.started.After(after) {
					return cm.done, nil
				}
			case <-deadline:
				return time.Time{}, fmt.Errorf("bench: no commit within %v", timeout)
			}
		}
	}
	var out []time.Duration
	for r := 0; r < rounds; r++ {
		if _, err := next(time.Now(), 30*time.Second); err != nil {
			return out, err
		}
		leader := c.Leader()
		if leader == "" {
			return out, fmt.Errorf("bench: client does not know the leader")
		}
		if err := kill(leader); err != nil {
			return out, err
		}
		t0 := time.Now()
		t1, err := next(t0, 60*time.Second)
		if err != nil {
			return out, err
		}
		out = append(out, t1.Sub(t0))
		if err := restart(leader); err != nil {
			return out, err
		}
		time.Sleep(settle)
	}
	return out, nil
}
