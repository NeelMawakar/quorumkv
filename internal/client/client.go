// Package client talks to a quorumkv cluster over TCP.
//
// A Client is one session: it has a random identity and numbers its commands
// 1, 2, 3... The servers remember the latest command and reply per client, so
// if a reply is lost (a crashed leader, a cut connection, a timeout) the
// client sends the same command again with the same number and it runs
// exactly once. Do keeps retrying across servers until the context ends,
// which is why a command's outcome is never "unknown" to the caller unless
// the context ran out. A Client is for sequential use: one command at a time.
package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/wire"
)

// Options tune a Client. Zero values select the defaults.
type Options struct {
	// ID fixes the session identity (non-zero). Default: random.
	ID uint64
	// AttemptTimeout bounds one request to one server. Default 3s.
	AttemptTimeout time.Duration
	// DialTimeout bounds connecting. Default 1s.
	DialTimeout time.Duration
	// MaxBackoff caps the pause between attempts while no server will take
	// the command. The pause starts at 20ms and doubles. Default 300ms.
	// Retrying less often than the cluster recovers makes recovery look slower
	// than it is, which matters when measuring failover.
	MaxBackoff time.Duration
}

// Client is one client session.
type Client struct {
	mu    sync.Mutex
	id    uint64
	seq   uint64
	addrs []string
	next  int // index into addrs to try first
	conns map[string]net.Conn
	opt   Options

	leader atomic.Value // string: the server that last answered a command
}

// New returns a client for the servers at addrs.
func New(addrs []string, opt Options) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("client: no server addresses")
	}
	if opt.ID == 0 {
		var b [8]byte
		for opt.ID == 0 {
			if _, err := crand.Read(b[:]); err != nil {
				return nil, err
			}
			opt.ID = binary.BigEndian.Uint64(b[:])
		}
	}
	if opt.AttemptTimeout == 0 {
		opt.AttemptTimeout = 3 * time.Second
	}
	if opt.MaxBackoff == 0 {
		opt.MaxBackoff = 300 * time.Millisecond
	}
	if opt.DialTimeout == 0 {
		opt.DialTimeout = time.Second
	}
	return &Client{id: opt.ID, addrs: append([]string(nil), addrs...), conns: map[string]net.Conn{}, opt: opt}, nil
}

// Leader is the address of the server that last committed a command for this
// client, or "" before the first success. Safe to call while Do is running.
func (c *Client) Leader() string {
	l, _ := c.leader.Load().(string)
	return l
}

// ID is the session identity.
func (c *Client) ID() uint64 { return c.id }

// Close drops every connection.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for a, conn := range c.conns {
		conn.Close()
		delete(c.conns, a)
	}
}

// Get returns the value of key and whether it exists.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	r, err := c.Do(ctx, kv.Command{Op: kv.Get, Key: key})
	return r.Value, r.Found, err
}

// Put sets key.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.Do(ctx, kv.Command{Op: kv.Put, Key: key, Value: value})
	return err
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.Do(ctx, kv.Command{Op: kv.Delete, Key: key})
	return r.Found, err
}

// CAS sets key to value only if it currently holds expect (or is absent, when
// absent is true). It reports whether the swap happened and, if not, what the
// key held.
func (c *Client) CAS(ctx context.Context, key string, expect []byte, absent bool, value []byte) (swapped bool, current []byte, found bool, err error) {
	r, err := c.Do(ctx, kv.Command{Op: kv.CAS, Key: key, Value: value, Expect: expect, ExpectAbsent: absent})
	return r.OK, r.Value, r.Found, err
}

// Do runs one command, retrying until it commits or ctx ends. The command's
// Client and Seq are filled in here. If ctx ends, the command may or may not
// have run; calling Do again would be a new command, so callers who care
// should read the key to find out.
func (c *Client) Do(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	cmd.Client, cmd.Seq = c.id, c.seq
	payload := wire.EncodeRequest(cmd)
	backoff := min(20*time.Millisecond, c.opt.MaxBackoff)
	var last error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return kv.Result{}, fmt.Errorf("%w (last error: %v)", err, last)
			}
			return kv.Result{}, err
		}
		addr := c.addrs[c.next%len(c.addrs)]
		resp, err := c.try(ctx, addr, payload, cmd)
		switch {
		case err != nil:
			last = err
			c.next++
		case resp.Status == wire.StatusOK:
			if resp.Result.Invalid || resp.Result.Stale {
				return resp.Result, fmt.Errorf("client: server rejected the command (invalid=%v stale=%v)", resp.Result.Invalid, resp.Result.Stale)
			}
			c.leader.Store(addr)
			return resp.Result, nil
		case resp.Status == wire.StatusNotLeader:
			last = fmt.Errorf("%s is not the leader", addr)
			c.follow(resp.Leader)
		default:
			last = fmt.Errorf("%s is busy", addr)
			c.next++
		}
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.opt.MaxBackoff)
	}
}

// follow points the next attempt at the leader a server named, if it is one we know.
func (c *Client) follow(leader string) {
	for i, a := range c.addrs {
		if a == leader {
			c.next = i
			return
		}
	}
	c.next++
}

func (c *Client) try(ctx context.Context, addr string, payload []byte, cmd kv.Command) (wire.Response, error) {
	conn, ok := c.conns[addr]
	if !ok {
		d := net.Dialer{Timeout: c.opt.DialTimeout}
		var err error
		if conn, err = d.DialContext(ctx, "tcp", addr); err != nil {
			return wire.Response{}, err
		}
		c.conns[addr] = conn
	}
	// Any error leaves the connection in an unknown state (a late reply may
	// still arrive), so it is closed rather than reused.
	drop := func(err error) (wire.Response, error) {
		conn.Close()
		delete(c.conns, addr)
		return wire.Response{}, err
	}
	deadline := time.Now().Add(c.opt.AttemptTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	// Cancelling ctx unblocks the read by expiring the deadline.
	stop := context.AfterFunc(ctx, func() { conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()
	if err := wire.WriteFrame(conn, wire.TypeRequest, payload); err != nil {
		return drop(err)
	}
	for {
		typ, p, err := wire.ReadFrame(conn)
		if err != nil {
			return drop(err)
		}
		if typ != wire.TypeResponse {
			return drop(errors.New("unexpected frame from server"))
		}
		resp, err := wire.DecodeResponse(p)
		if err != nil {
			return drop(err)
		}
		if resp.Client == cmd.Client && resp.Seq == cmd.Seq {
			return resp, nil
		}
		// A reply to an older command: ignore it and keep waiting.
	}
}
