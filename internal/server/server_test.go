package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/neelmawakar/quorumkv/internal/client"
	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/wire"
)

// testCluster runs real servers on loopback TCP with real files. Ticks are
// short so that elections take tens of milliseconds.
type testCluster struct {
	t       *testing.T
	peers   map[raft.ID]string
	dirs    map[raft.ID]string
	servers map[raft.ID]*Server
	mod     func(*Config)
}

func newCluster(t *testing.T, n int, mod func(*Config)) *testCluster {
	t.Helper()
	c := &testCluster{t: t, peers: map[raft.ID]string{}, dirs: map[raft.ID]string{}, servers: map[raft.ID]*Server{}, mod: mod}
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.peers[raft.ID(i)] = ln.Addr().String()
		ln.Close() // the address stays reserved well enough for a test; servers listen again below
		c.dirs[raft.ID(i)] = t.TempDir()
	}
	for id := range c.peers {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Close()
		}
	})
	return c
}

func (c *testCluster) start(id raft.ID) *Server {
	c.t.Helper()
	cfg := Config{ID: id, Peers: c.peers, Dir: c.dirs[id], Tick: 10 * time.Millisecond, RequestTimeout: 3 * time.Second}
	if c.mod != nil {
		c.mod(&cfg)
	}
	var s *Server
	var err error
	for i := 0; i < 50; i++ { // the port may need a moment after a previous owner closed
		if s, err = Start(cfg); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("start %d: %v", id, err)
	}
	c.servers[id] = s
	return s
}

func (c *testCluster) stop(id raft.ID) {
	c.t.Helper()
	if err := c.servers[id].Close(); err != nil {
		c.t.Fatalf("close %d: %v", id, err)
	}
	delete(c.servers, id)
}

func (c *testCluster) addrs() []string {
	var out []string
	for i := 1; i <= len(c.peers); i++ {
		out = append(out, c.peers[raft.ID(i)])
	}
	return out
}

func (c *testCluster) leader() *Server {
	c.t.Helper()
	var l *Server
	waitFor(c.t, 5*time.Second, "a leader", func() bool {
		l = nil
		for _, s := range c.servers {
			if s.Status().Role == raft.Leader {
				if l != nil {
					return false // two in different terms may exist briefly; wait for one
				}
				l = s
			}
		}
		return l != nil
	})
	return l
}

func (c *testCluster) client() *client.Client {
	c.t.Helper()
	cl, err := client.New(c.addrs(), client.Options{AttemptTimeout: 2 * time.Second})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(cl.Close)
	return cl
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c *testCluster) converged(want raft.Index) {
	c.t.Helper()
	waitFor(c.t, 10*time.Second, fmt.Sprintf("all servers to apply %d", want), func() bool {
		for _, s := range c.servers {
			if s.Status().Applied < want {
				return false
			}
		}
		return true
	})
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestPutGetDeleteCASOverTCP(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	ctx := ctxT(t)
	if err := cl.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := cl.Get(ctx, "a"); err != nil || !ok || string(v) != "1" {
		t.Fatalf("get a = %q %v %v", v, ok, err)
	}
	if _, ok, _ := cl.Get(ctx, "missing"); ok {
		t.Error("found a key that was never written")
	}
	if sw, _, _, err := cl.CAS(ctx, "a", []byte("1"), false, []byte("2")); err != nil || !sw {
		t.Fatalf("cas with the right value: %v %v", sw, err)
	}
	sw, cur, found, err := cl.CAS(ctx, "a", []byte("1"), false, []byte("3"))
	if err != nil || sw || !found || string(cur) != "2" {
		t.Fatalf("cas with a stale value: swapped=%v current=%q found=%v err=%v", sw, cur, found, err)
	}
	if sw, _, _, _ := cl.CAS(ctx, "b", nil, true, []byte("x")); !sw {
		t.Error("create-if-absent failed")
	}
	if existed, err := cl.Delete(ctx, "a"); err != nil || !existed {
		t.Fatalf("delete: %v %v", existed, err)
	}
	if _, ok, _ := cl.Get(ctx, "a"); ok {
		t.Error("deleted key still there")
	}
	// Every server ends with the same log, whichever one the client talked to.
	last := c.leader().Status().CommitIndex
	c.converged(last)
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	var follower string
	for id, s := range c.servers {
		if s != l {
			follower = c.peers[id]
		}
	}
	waitFor(t, 3*time.Second, "followers to learn the leader", func() bool {
		for _, s := range c.servers {
			if s.Status().Leader == 0 {
				return false
			}
		}
		return true
	})
	conn, err := net.Dial("tcp", follower)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wire.WriteFrame(conn, wire.TypeRequest, wire.EncodeRequest(kv.Command{Client: 9, Seq: 1, Op: kv.Put, Key: "k", Value: []byte("v")}))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, p, err := wire.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	r, err := wire.DecodeResponse(p)
	if err != nil || r.Status != wire.StatusNotLeader || r.Leader != c.peers[l.Status().ID] {
		t.Fatalf("response = %+v (%v), want not-leader pointing at %s", r, err, c.peers[l.Status().ID])
	}
}

func TestRetriedCommandRunsOnce(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	conn, err := net.Dial("tcp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ask := func(cmd kv.Command) wire.Response {
		t.Helper()
		wire.WriteFrame(conn, wire.TypeRequest, wire.EncodeRequest(cmd))
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, p, err := wire.ReadFrame(conn)
		if err != nil {
			t.Fatal(err)
		}
		r, err := wire.DecodeResponse(p)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	cas := kv.Command{Client: 7, Seq: 1, Op: kv.CAS, Key: "n", Value: []byte("1"), ExpectAbsent: true}
	first, second := ask(cas), ask(cas) // the same command twice, as a client does when a reply is lost
	if !first.Result.OK || !second.Result.OK {
		t.Fatalf("a retried CAS must get the first reply again, got %+v then %+v", first.Result, second.Result)
	}
	ask(kv.Command{Client: 7, Seq: 2, Op: kv.Put, Key: "n", Value: []byte("2")})
	if r := ask(cas); !r.Result.Stale {
		t.Errorf("a command older than the client's latest must be reported stale, got %+v", r.Result)
	}
	if r := ask(kv.Command{Client: 7, Seq: 3, Op: kv.Get, Key: "n"}); string(r.Result.Value) != "2" {
		t.Errorf("value = %q, want 2: the replayed CAS must not have run again", r.Result.Value)
	}
}

func TestSurvivesLeaderFailureAndRestart(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	ctx := ctxT(t)
	for i := 0; i < 10; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), []byte("before")); err != nil {
			t.Fatal(err)
		}
	}
	old := c.leader().Status().ID
	c.stop(old)
	// The client finds the new leader by itself.
	for i := 10; i < 20; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), []byte("after")); err != nil {
			t.Fatalf("put after leader failure: %v", err)
		}
	}
	c.start(old)
	c.converged(c.leader().Status().CommitIndex)
	for i := 0; i < 20; i++ {
		want := "before"
		if i >= 10 {
			want = "after"
		}
		if v, ok, err := cl.Get(ctx, fmt.Sprintf("k%d", i)); err != nil || !ok || string(v) != want {
			t.Fatalf("k%d = %q %v %v, want %s", i, v, ok, err, want)
		}
	}
}

func TestWholeClusterRestartKeepsData(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	ctx := ctxT(t)
	for i := 0; i < 15; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range c.servers {
		c.stop(id)
	}
	for id := range c.peers {
		c.start(id)
	}
	for i := 0; i < 15; i++ {
		if v, ok, err := cl.Get(ctx, fmt.Sprintf("k%d", i)); err != nil || !ok || len(v) != 1 || v[0] != byte(i) {
			t.Fatalf("k%d after restart = %v %v %v", i, v, ok, err)
		}
	}
}

func TestLaggingFollowerCatchesUpFromSnapshot(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = 5 })
	cl := c.client()
	ctx := ctxT(t)
	cl.Put(ctx, "warm", []byte("up"))
	c.converged(c.leader().Status().CommitIndex)
	var down raft.ID
	for id, s := range c.servers {
		if s.Status().Role != raft.Leader {
			down = id
			break
		}
	}
	c.stop(down)
	for i := 0; i < 40; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%02d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	l := c.leader()
	if l.Status().Snapshots == 0 {
		t.Fatal("the leader never took a snapshot, so this test would not exercise snapshot transfer")
	}
	s := c.start(down)
	c.converged(l.Status().CommitIndex)
	if s.Status().Snapshots > l.Status().Snapshots {
		t.Log("the follower also snapshotted on its own")
	}
	// Client reads go through the log, so they cannot show what this one
	// server holds. Look at its state machine directly; nothing is writing now.
	waitFor(t, 5*time.Second, "restarted follower to hold every key", func() bool {
		for i := 0; i < 40; i++ {
			if v, ok := s.m.Read(fmt.Sprintf("k%02d", i)); !ok || string(v) != "v" {
				return false
			}
		}
		return true
	})
}

func TestLogFileIsCompactedAfterSnapshots(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.SnapshotEvery = 10; cfg.CompactBytes = 2048 })
	cl := c.client()
	ctx := ctxT(t)
	payload := make([]byte, 100)
	for i := 0; i < 120; i++ {
		if err := cl.Put(ctx, "same-key", payload); err != nil {
			t.Fatal(err)
		}
	}
	c.converged(c.leader().Status().CommitIndex)
	// 120 entries of ~140 bytes would be 17 kB uncompacted.
	for id, dir := range c.dirs {
		fi, err := os.Stat(filepath.Join(dir, "wal.log"))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() > 8000 {
			t.Errorf("server %d: log file is %d bytes after 120 writes; compaction is not running", id, fi.Size())
		}
	}
	// And a compacted file still recovers.
	id := c.leader().Status().ID
	c.stop(id)
	c.start(id)
	if v, ok, err := cl.Get(ctx, "same-key"); err != nil || !ok || len(v) != 100 {
		t.Fatalf("after restart from a compacted log: %v %v", ok, err)
	}
}

func TestDataDirectoryIsLocked(t *testing.T) {
	c := newCluster(t, 3, nil)
	cfg := Config{ID: 1, Peers: c.peers, Dir: c.dirs[1]}
	if s, err := Start(cfg); err == nil {
		s.Close()
		t.Fatal("a second server started on a directory that is in use")
	}
}

func TestBadInputIsIgnored(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	send := func(frames ...func(net.Conn)) {
		conn, err := net.Dial("tcp", l.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		for _, f := range frames {
			f(conn)
		}
		// The server must hang up on a peer that misbehaves.
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := wire.ReadFrame(conn); err == nil {
			t.Error("server answered garbage")
		}
	}
	send(func(c net.Conn) { c.Write([]byte{0xff, 0xff, 0xff, 0xff, 1}) })                 // absurd length
	send(func(c net.Conn) { wire.WriteFrame(c, wire.TypeRaft, []byte("not a message")) }) // undecodable
	send(func(c net.Conn) { wire.WriteFrame(c, 99, nil) })                                // unknown type
	send(func(c net.Conn) {                                                               // a well-formed message from a server nobody knows
		wire.WriteFrame(c, wire.TypeRaft, wire.EncodeMessage(raft.Message{Kind: raft.MsgVote, From: 42, To: l.Status().ID, Term: 1000}))
	})
	if got := l.Status().Term; got >= 1000 {
		t.Errorf("a stranger's message moved the term to %d", got)
	}
	if err := c.client().Put(ctxT(t), "still", []byte("works")); err != nil {
		t.Fatal(err)
	}
}

// ask sends one raw request to the server at addr and returns its answer.
func ask(t *testing.T, addr string, cmd kv.Command) wire.Response {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wire.WriteFrame(conn, wire.TypeRequest, wire.EncodeRequest(cmd))
	conn.SetReadDeadline(time.Now().Add(4 * time.Second))
	_, p, err := wire.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	r, err := wire.DecodeResponse(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestGetsSkipTheLogByDefault(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	if err := cl.Put(ctxT(t), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	l := c.leader()
	before := l.Status().CommitIndex
	for i := 0; i < 20; i++ {
		if v, ok, err := cl.Get(ctxT(t), "a"); err != nil || !ok || string(v) != "1" {
			t.Fatalf("get = %q %v %v", v, ok, err)
		}
	}
	if after := l.Status().CommitIndex; after != before {
		t.Errorf("20 Gets moved the commit index from %d to %d: they went through the log", before, after)
	}
}

func TestLogReadsOptionPutsGetsInTheLog(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.LogReads = true })
	cl := c.client()
	if err := cl.Put(ctxT(t), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	before := c.leader().Status().CommitIndex
	for i := 0; i < 5; i++ {
		if _, _, err := cl.Get(ctxT(t), "a"); err != nil {
			t.Fatal(err)
		}
	}
	if after := c.leader().Status().CommitIndex; after < before+5 {
		t.Errorf("commit index %d -> %d, want at least 5 more", before, after)
	}
}

func TestFollowerRefusesGetAndLeaderSeesLatestWrite(t *testing.T) {
	c := newCluster(t, 3, nil)
	cl := c.client()
	l := c.leader()
	var follower *Server
	for _, s := range c.servers {
		if s != l {
			follower = s
		}
	}
	for i := 0; i < 10; i++ {
		v := []byte(fmt.Sprint(i))
		if err := cl.Put(ctxT(t), "k", v); err != nil {
			t.Fatal(err)
		}
		// The write is acknowledged, so a read that starts now must see it.
		r := ask(t, l.Addr(), kv.Command{Client: 99, Seq: uint64(i + 1), Op: kv.Get, Key: "k"})
		if r.Status != wire.StatusOK || string(r.Result.Value) != string(v) {
			t.Fatalf("after Put %d the leader answered %+v", i, r)
		}
	}
	if r := ask(t, follower.Addr(), kv.Command{Client: 99, Seq: 50, Op: kv.Get, Key: "k"}); r.Status != wire.StatusNotLeader {
		t.Fatalf("a follower answered a Get: %+v", r)
	}
}

func TestLeaseReadsAnswerWithoutARoundAndStayCorrect(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.ClockDrift = 0.2; cfg.ElectionTicks = 20 })
	cl := c.client()
	l := c.leader()
	for i := 0; i < 20; i++ {
		v := []byte(fmt.Sprint(i))
		if err := cl.Put(ctxT(t), "k", v); err != nil {
			t.Fatal(err)
		}
		got, ok, err := cl.Get(ctxT(t), "k")
		if err != nil || !ok || string(got) != string(v) {
			t.Fatalf("after Put %d, Get = %q %v %v", i, got, ok, err)
		}
	}
	before := l.Status().CommitIndex
	for i := 0; i < 20; i++ {
		if _, _, err := cl.Get(ctxT(t), "k"); err != nil {
			t.Fatal(err)
		}
	}
	if l.Status().CommitIndex != before {
		t.Error("Gets changed the commit index")
	}
}

func TestClockDriftTooLargeIsRejected(t *testing.T) {
	_, err := Start(Config{ID: 1, Peers: map[raft.ID]string{1: "127.0.0.1:0"}, Dir: t.TempDir(), ClockDrift: 0.95})
	if err == nil {
		t.Fatal("a drift that leaves no room for a lease was accepted")
	}
}

func TestReadsAreAnsweredWhenTheServerStops(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	for _, id := range []raft.ID{1, 2, 3} { // cut the leader off: it can no longer confirm anything
		if c.servers[id] != l {
			c.stop(id)
		}
	}
	conn, err := net.Dial("tcp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	wire.WriteFrame(conn, wire.TypeRequest, wire.EncodeRequest(kv.Command{Client: 5, Seq: 1, Op: kv.Get, Key: "k"}))
	time.Sleep(200 * time.Millisecond)
	l.Close()
	conn.SetReadDeadline(time.Now().Add(2 * time.Second)) // far below the 3 s request timeout
	// An answer or a closed connection is fine; waiting out the deadline is not.
	if _, _, err := wire.ReadFrame(conn); err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatalf("a pending read was left hanging when the server closed: %v", err)
		}
	}
}
