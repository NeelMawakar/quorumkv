// Package server runs one quorumkv server: it owns a raft.Node, a write-ahead
// log on disk, a key-value state machine, and the TCP plumbing that connects
// them to peers and clients.
//
// The consensus core is a pure function from events to actions. This package
// is the "environment" the core was designed for. One goroutine (loop) owns
// the node, the log and the state machine and is the only one that touches
// them; everything else (connections, timers) only hands it events through a
// channel. That keeps the concurrency easy to reason about: there are no
// locks around Raft state, and the order in which actions are carried out is
// the order the core returned them.
//
// Two rules from the paper are enforced here, because only the environment
// can: nothing leaves the machine, and no client is answered, until the log
// writes that came before it in the same batch are fsynced.
package server

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/wal"
	"github.com/neelmawakar/quorumkv/internal/wire"
)

// Config describes one server.
type Config struct {
	ID raft.ID
	// Peers maps every server in the cluster, this one included, to its
	// address. The address of this server is where it listens, unless
	// Listener is set.
	Peers map[raft.ID]string
	// Listener, if set, is used instead of listening on Peers[ID]. Tests use
	// it to bind port 0 first and learn the address.
	Listener net.Listener
	// Dir holds the write-ahead log. It is created if missing.
	Dir string

	// Tick is the length of one logical time unit. Default 50ms, so with the
	// default 10 election ticks a leader failure is noticed after 0.5-1 s.
	Tick time.Duration
	// ElectionTicks and HeartbeatTicks are passed to the Raft node (defaults 10 and 2).
	ElectionTicks, HeartbeatTicks int
	// SnapshotEvery is how many applied entries to wait before snapshotting
	// the state machine and dropping the log. Default 1000; negative disables.
	SnapshotEvery int
	// CompactBytes is the log file size above which the file is rewritten
	// after a snapshot. Default 4 MiB.
	CompactBytes int64
	// RequestTimeout is how long a client waits for its command to commit
	// before being told to retry. Default 5s.
	RequestTimeout time.Duration
	// ClockDrift, if positive, turns on lease reads: the leader answers a Get
	// with no round of messages while a majority has answered a heartbeat
	// recently. It is the largest fraction by which any server's clock may
	// run fast or slow compared with true time; the lease is sized from it by raft.LeaseFor, and
	// safety depends on it being true. Zero (the default) keeps leases off.
	ClockDrift float64
	// LogReads sends every Get through the log like a write. By default a Get
	// uses ReadIndex: it skips the log and costs one round of heartbeats.
	LogReads bool
	// Logf receives one-line diagnostics; nil discards them.
	Logf func(format string, args ...any)
}

// Status is a point-in-time view of a server, for operators and tests.
type Status struct {
	ID          raft.ID
	Role        raft.Role
	Term        raft.Term
	Leader      raft.ID
	CommitIndex raft.Index
	Applied     raft.Index
	Snapshots   int // snapshots taken since start
	// Err is the fatal error that stopped the server, if any. A server that
	// cannot write its log must stop rather than keep answering.
	Err error
}

// Server is a running server.
type Server struct {
	cfg  Config
	ln   net.Listener
	lock *os.File
	node *raft.Node
	log  *wal.File
	m    *kv.Machine
	path string

	events chan event
	stop   chan struct{}
	wg     sync.WaitGroup
	once   sync.Once

	peers map[raft.ID]*peer

	mu     sync.Mutex
	status Status
	conns  map[net.Conn]struct{}

	// Owned by loop.
	waiters   map[cmdKey][]*waiter
	reads     map[uint64]*readWaiter // ReadIndex Gets in flight, by the ID given to the core
	nextRead  uint64
	snapAt    raft.Index
	snapshots int
	dirty     bool // log writes since the last fsync
	fatal     error
}

type cmdKey struct{ client, seq uint64 }

type waiter struct {
	reply    chan wire.Response
	deadline time.Time
}

type readWaiter struct {
	reply    chan wire.Response
	cmd      kv.Command
	deadline time.Time
}

type event struct {
	msg *raft.Message // a peer message, or
	req *request      // a client command, or
}

type request struct {
	cmd   kv.Command
	reply chan wire.Response // buffered, capacity 1
}

// Start opens the log, recovers the state machine, starts listening and
// begins running. It returns once the server is ready for connections.
func Start(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 1000
	}
	if cfg.CompactBytes == 0 {
		cfg.CompactBytes = 4 << 20
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok || cfg.ID == 0 {
		return nil, fmt.Errorf("server: peers must include this server (%d)", cfg.ID)
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := lockDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, lock: lock, path: filepath.Join(cfg.Dir, "wal.log"),
		events: make(chan event, 1024), stop: make(chan struct{}),
		peers: map[raft.ID]*peer{}, conns: map[net.Conn]struct{}{},
		waiters: map[cmdKey][]*waiter{}, reads: map[uint64]*readWaiter{}, m: kv.New()}
	fail := func(err error) (*Server, error) {
		if s.log != nil {
			s.log.Close()
		}
		if s.ln != nil {
			s.ln.Close()
		}
		lock.Close()
		return nil, err
	}

	var d raft.Durable
	if s.log, d, err = wal.Open(s.path); err != nil {
		return fail(err)
	}
	if d.Snapshot.Index > 0 {
		if err := s.m.Restore(d.Snapshot.Data); err != nil || s.m.AppliedIndex() != d.Snapshot.Index {
			return fail(fmt.Errorf("server: cannot load the snapshot at %d: %v", d.Snapshot.Index, err))
		}
		s.snapAt = d.Snapshot.Index
	}
	ids := make([]raft.ID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	rng := rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)<<32))
	lease := 0
	if cfg.ClockDrift > 0 {
		et := cmp.Or(cfg.ElectionTicks, 10) // the core's default
		if lease = raft.LeaseFor(et, cfg.ClockDrift); lease < 1 {
			return fail(fmt.Errorf("server: clock drift %v leaves no room for a lease with %d election ticks", cfg.ClockDrift, et))
		}
	}
	s.node, err = raft.New(raft.Config{ID: cfg.ID, Peers: ids, Durable: d, LeaseTicks: lease,
		ElectionTimeout: cfg.ElectionTicks, HeartbeatInterval: cfg.HeartbeatTicks, Rand: rng.Intn})
	if err != nil {
		return fail(err)
	}
	if s.ln = cfg.Listener; s.ln == nil {
		if s.ln, err = net.Listen("tcp", cfg.Peers[cfg.ID]); err != nil {
			return fail(err)
		}
	}
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			p := newPeer(s, id, addr)
			s.peers[id] = p
			s.wg.Add(1)
			go p.run()
		}
	}
	s.publish()
	s.wg.Add(2)
	go s.accept()
	go s.loop()
	return s, nil
}

// Addr is the address the server listens on.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Status returns a recent view of the server.
func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Done is closed when the server has stopped, by Close or by a fatal error.
func (s *Server) Done() <-chan struct{} { return s.stop }

// Close stops the server and releases the data directory. Everything that
// was acknowledged is already on disk, so Close adds nothing a crash would
// not do; it just does it politely.
func (s *Server) Close() error {
	s.once.Do(func() { close(s.stop) })
	s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	err := s.log.Close()
	s.lock.Close()
	return err
}

func (s *Server) publish() {
	s.mu.Lock()
	s.status = Status{ID: s.cfg.ID, Role: s.node.Role(), Term: s.node.Term(), Leader: s.node.Leader(),
		CommitIndex: s.node.CommitIndex(), Applied: s.m.AppliedIndex(), Snapshots: s.snapshots, Err: s.fatal}
	s.mu.Unlock()
}

func (s *Server) track(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.stop:
		return false
	default:
	}
	s.conns[c] = struct{}{}
	return true
}

func (s *Server) untrack(c net.Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	c.Close()
}

// ---- the event loop ----

func (s *Server) loop() {
	defer s.wg.Done()
	tick := time.NewTicker(s.cfg.Tick)
	defer tick.Stop()
	sweep := 0
	for {
		select {
		case <-s.stop:
			s.failAll(wire.StatusBusy)
			return
		case <-tick.C:
			s.process(s.node.Step(raft.Tick{}))
			if sweep++; sweep%20 == 0 {
				s.sweepWaiters()
			}
		case ev := <-s.events:
			switch {
			case ev.msg != nil:
				s.process(s.node.Step(raft.Recv{Msg: *ev.msg}))
			case ev.req != nil:
				s.propose(ev.req)
			}
		}
		if s.fatal != nil {
			s.cfg.Logf("fatal: %v", s.fatal)
			s.failAll(wire.StatusBusy)
			s.publish()
			s.once.Do(func() { close(s.stop) })
			s.ln.Close()
			return
		}
		if s.node.Role() != raft.Leader && len(s.waiters) > 0 {
			s.failAll(wire.StatusNotLeader) // we lost leadership: nobody is waiting for us any more
		}
		s.publish()
	}
}

func (s *Server) leaderAddr() string {
	if l := s.node.Leader(); l != 0 && l != s.cfg.ID {
		return s.cfg.Peers[l]
	}
	return ""
}

func (s *Server) propose(r *request) {
	if s.node.Role() != raft.Leader {
		r.reply <- wire.Response{Client: r.cmd.Client, Seq: r.cmd.Seq, Status: wire.StatusNotLeader, Leader: s.leaderAddr()}
		return
	}
	if r.cmd.Op == kv.Get && !s.cfg.LogReads {
		s.nextRead++
		s.reads[s.nextRead] = &readWaiter{reply: r.reply, cmd: r.cmd, deadline: time.Now().Add(2 * s.cfg.RequestTimeout)}
		s.process(s.node.Step(raft.ReadIndex{ID: s.nextRead}))
		return
	}
	k := cmdKey{r.cmd.Client, r.cmd.Seq}
	s.waiters[k] = append(s.waiters[k], &waiter{reply: r.reply, deadline: time.Now().Add(2 * s.cfg.RequestTimeout)})
	s.process(s.node.Step(raft.Propose{Data: r.cmd.Encode()}))
}

// failAll answers every waiting client with status. The command may still
// commit later; the client retries it with the same sequence number and the
// session table makes that safe.
func (s *Server) failAll(st wire.Status) {
	for id, w := range s.reads {
		w.reply <- wire.Response{Client: w.cmd.Client, Seq: w.cmd.Seq, Status: st, Leader: s.leaderAddr()}
		delete(s.reads, id)
		s.node.Step(raft.CancelRead{ID: id})
	}
	for k, ws := range s.waiters {
		for _, w := range ws {
			w.reply <- wire.Response{Client: k.client, Seq: k.seq, Status: st, Leader: s.leaderAddr()}
		}
		delete(s.waiters, k)
	}
}

func (s *Server) sweepWaiters() {
	now := time.Now()
	for id, w := range s.reads {
		if !now.Before(w.deadline) {
			delete(s.reads, id) // the client has already been told to retry
			s.node.Step(raft.CancelRead{ID: id})
		}
	}
	for k, ws := range s.waiters {
		keep := ws[:0]
		for _, w := range ws {
			if now.Before(w.deadline) {
				keep = append(keep, w)
			}
		}
		if len(keep) == 0 {
			delete(s.waiters, k)
		} else {
			s.waiters[k] = keep
		}
	}
}

// process carries out actions in order. Log writes are buffered by the OS
// until sync; sync runs before the first thing that could expose them (a
// message to a peer, or applying an entry and answering a client).
func (s *Server) process(actions []raft.Action) {
	for _, a := range actions {
		if s.fatal != nil {
			return
		}
		switch a := a.(type) {
		case raft.PersistState, raft.AppendLog, raft.SaveSnapshot:
			if err := s.log.Write(a); err != nil {
				s.fatal = err
				return
			}
			s.dirty = true
			if ss, ok := a.(raft.SaveSnapshot); ok {
				s.afterSnapshotSaved(ss)
			}
		case raft.Send:
			if !s.sync() {
				return
			}
			if p := s.peers[a.Msg.To]; p != nil {
				p.send(wire.EncodeMessage(a.Msg)) // encode now: the message may alias the log
			}
		case raft.Committed:
			if !s.sync() {
				return
			}
			s.apply(a.Entries)
			s.maybeSnapshot()
		case raft.ReadReady:
			s.answerRead(a)
		case raft.ReadFailed:
			if w := s.reads[a.ID]; w != nil {
				delete(s.reads, a.ID)
				w.reply <- wire.Response{Client: w.cmd.Client, Seq: w.cmd.Seq, Status: wire.StatusNotLeader, Leader: s.leaderAddr()}
			}
		case raft.RestoreSnapshot:
			if !s.sync() {
				return
			}
			if err := s.m.Restore(a.Snapshot.Data); err != nil || s.m.AppliedIndex() != a.Snapshot.Index {
				s.fatal = fmt.Errorf("cannot load snapshot at %d: %v", a.Snapshot.Index, err)
				return
			}
			s.snapAt = a.Snapshot.Index
		}
	}
	s.sync()
}

// answerRead replies to a Get the core has confirmed. The Committed actions
// that bring the state machine to a.Index come before this one, so it is
// current; if not, that is a bug, and the client is told to retry rather than
// given a possibly stale value.
func (s *Server) answerRead(a raft.ReadReady) {
	w := s.reads[a.ID]
	if w == nil {
		return // already timed out
	}
	delete(s.reads, a.ID)
	resp := wire.Response{Client: w.cmd.Client, Seq: w.cmd.Seq, Status: wire.StatusBusy}
	if s.m.AppliedIndex() >= a.Index {
		v, found := s.m.Read(w.cmd.Key)
		resp.Status, resp.Result = wire.StatusOK, kv.Result{Found: found, Value: v}
	}
	w.reply <- resp
}

func (s *Server) sync() bool {
	if s.fatal != nil {
		return false
	}
	if s.dirty {
		if err := s.log.Sync(); err != nil {
			s.fatal = err
			return false
		}
		s.dirty = false
	}
	return true
}

func (s *Server) apply(entries []raft.Entry) {
	for _, a := range s.m.Apply(entries) {
		k := cmdKey{a.Command.Client, a.Command.Seq}
		ws := s.waiters[k]
		delete(s.waiters, k)
		for _, w := range ws {
			w.reply <- wire.Response{Client: k.client, Seq: k.seq, Status: wire.StatusOK, Result: a.Result}
		}
	}
}

// maybeSnapshot hands the node a snapshot once SnapshotEvery entries have
// been applied since the last one.
func (s *Server) maybeSnapshot() {
	if s.cfg.SnapshotEvery < 0 || int(s.m.AppliedIndex()-s.snapAt) < s.cfg.SnapshotEvery ||
		s.m.AppliedIndex() > s.node.CommitIndex() {
		return
	}
	s.snapAt = s.m.AppliedIndex()
	s.snapshots++
	s.process(s.node.Step(raft.Compact{Index: s.snapAt, Data: s.m.Snapshot()}))
}

// afterSnapshotSaved rewrites the log file once it has grown past CompactBytes.
// The file then holds the snapshot and the entries after it instead of every
// record ever written.
func (s *Server) afterSnapshotSaved(raft.SaveSnapshot) {
	if !s.sync() {
		return
	}
	fi, err := os.Stat(s.path)
	if err != nil || fi.Size() < s.cfg.CompactBytes {
		return
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		s.fatal = err
		return
	}
	d, _, err := wal.Recover(data)
	if err != nil {
		s.fatal = err
		return
	}
	if err := s.log.Compact(s.path, d); err != nil {
		s.fatal = err
	}
}

// ---- connections ----

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.stop:
				return
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if !s.track(c) {
			c.Close()
			return
		}
		s.wg.Add(1)
		go s.serve(c)
	}
}

// serve reads frames from one connection. A connection carries either peer
// messages or client requests; which one is decided frame by frame, so a
// peer and a client could even share one, but in practice they do not.
func (s *Server) serve(c net.Conn) {
	defer s.wg.Done()
	defer s.untrack(c)
	for {
		typ, payload, err := wire.ReadFrame(c)
		if err != nil {
			return
		}
		switch typ {
		case wire.TypeRaft:
			m, err := wire.DecodeMessage(payload)
			if err != nil || m.To != s.cfg.ID {
				return // a peer that sends garbage gets disconnected
			}
			if _, known := s.cfg.Peers[m.From]; !known {
				return
			}
			select {
			case s.events <- event{msg: &m}:
			case <-s.stop:
				return
			}
		case wire.TypeRequest:
			cmd, err := wire.DecodeRequest(payload)
			if err != nil {
				return
			}
			resp := s.submit(cmd)
			c.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := wire.WriteFrame(c, wire.TypeResponse, wire.EncodeResponse(resp)); err != nil {
				return
			}
		default:
			return
		}
	}
}

func (s *Server) submit(cmd kv.Command) wire.Response {
	busy := wire.Response{Client: cmd.Client, Seq: cmd.Seq, Status: wire.StatusBusy}
	r := &request{cmd: cmd, reply: make(chan wire.Response, 1)}
	select {
	case s.events <- event{req: r}:
	case <-s.stop:
		return busy
	case <-time.After(s.cfg.RequestTimeout):
		return busy
	}
	timer := time.NewTimer(s.cfg.RequestTimeout)
	defer timer.Stop()
	select {
	case resp := <-r.reply:
		return resp
	case <-timer.C:
		return busy
	case <-s.stop:
		return busy
	}
}

// ---- outgoing peer connections ----

// peer sends encoded messages to one other server over a connection that is
// dialled on demand and redialled after any error. Raft tolerates loss,
// duplication and reordering, so when the queue is full or the peer is down
// messages are simply dropped: waiting would only delay fresher ones.
type peer struct {
	s    *Server
	id   raft.ID
	addr string
	q    chan []byte
}

func newPeer(s *Server, id raft.ID, addr string) *peer {
	return &peer{s: s, id: id, addr: addr, q: make(chan []byte, 256)}
}

func (p *peer) send(b []byte) {
	select {
	case p.q <- b:
	default:
	}
}

func (p *peer) run() {
	defer p.s.wg.Done()
	var c net.Conn
	closeConn := func() {
		if c != nil {
			p.s.untrack(c)
			c = nil
		}
	}
	defer closeConn()
	for {
		select {
		case <-p.s.stop:
			return
		case b := <-p.q:
			if c == nil {
				conn, err := net.DialTimeout("tcp", p.addr, time.Second)
				if err != nil {
					// Peer down: drop this message and everything queued behind
					// it, then wait a little before trying again.
					p.drain()
					select {
					case <-p.s.stop:
						return
					case <-time.After(100 * time.Millisecond):
					}
					continue
				}
				if !p.s.track(conn) {
					conn.Close()
					return
				}
				c = conn
			}
			c.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := wire.WriteFrame(c, wire.TypeRaft, b); err != nil {
				if !errors.Is(err, io.EOF) {
					p.s.cfg.Logf("send to %d: %v", p.id, err)
				}
				closeConn()
			}
		}
	}
}

func (p *peer) drain() {
	for {
		select {
		case <-p.q:
		default:
			return
		}
	}
}
