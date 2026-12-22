// Package kv is the replicated state machine: a key-value store whose
// commands arrive through the Raft log.
//
// A Machine is deterministic. It reads no clock and no randomness, so every
// server that applies the same log reaches the same state and gives the same
// replies. A client that never hears back must retry, and a retry can end up
// in the log twice (the first copy may have committed after all). Client
// sessions make that safe: each command carries (Client, Seq), and the machine
// remembers the last Seq it applied per client with its reply, so a repeated
// command returns the stored reply instead of running again. This is the
// scheme of Ongaro's thesis, section 6.3.
//
// Assumption the clients must keep: one outstanding command per Client, and
// Seq increases for every new command and never changes on a retry.
package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// Op is the kind of command.
type Op uint8

const (
	Get    Op = iota + 1 // read a key (goes through the log, see docs/DECISIONS.md)
	Put                  // set a key
	Delete               // remove a key
	CAS                  // set a key only if it holds the expected value
)

func (o Op) String() string {
	switch o {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	case CAS:
		return "cas"
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// Command is one client request.
type Command struct {
	Client uint64 // non-zero
	Seq    uint64 // non-zero, increasing per client
	Op     Op
	Key    string
	Value  []byte // Put and CAS: the new value

	// CAS: the key must currently hold Expect, or must be absent when
	// ExpectAbsent is true (Expect is then ignored and must be empty).
	Expect       []byte
	ExpectAbsent bool
}

// Result is the reply to a command.
type Result struct {
	// Found: Get found the key; Delete removed an existing key.
	Found bool
	// Value: what Get read; for a failed CAS, the value that was there.
	Value []byte
	// OK: Put, Delete (always) and CAS (when the comparison held).
	OK bool
	// Stale: the command's Seq is older than the client's latest, so its
	// reply is gone. A correct client never sees this.
	Stale bool
	// Invalid: the command bytes were malformed or had a zero client or seq.
	Invalid bool
}

// ErrMalformed is returned by Decode for bytes that are not exactly one command.
var ErrMalformed = errors.New("kv: malformed command")

const maxField = 1 << 20 // refuse absurd lengths before allocating

// Encode serialises a command: client, seq, op, flags, then three
// length-prefixed byte strings (key, value, expect).
func (c Command) Encode() []byte {
	var b []byte
	b = binary.AppendUvarint(b, c.Client)
	b = binary.AppendUvarint(b, c.Seq)
	b = append(b, byte(c.Op))
	flags := byte(0)
	if c.ExpectAbsent {
		flags = 1
	}
	b = append(b, flags)
	for _, f := range [][]byte{[]byte(c.Key), c.Value, c.Expect} {
		b = binary.AppendUvarint(b, uint64(len(f)))
		b = append(b, f...)
	}
	return b
}

// Decode parses exactly one command and rejects anything else.
func Decode(b []byte) (Command, error) {
	var c Command
	var ok bool
	if c.Client, b, ok = uvarint(b); !ok {
		return c, ErrMalformed
	}
	if c.Seq, b, ok = uvarint(b); !ok {
		return c, ErrMalformed
	}
	if len(b) < 2 || b[0] < byte(Get) || b[0] > byte(CAS) || b[1] > 1 {
		return c, ErrMalformed
	}
	c.Op, c.ExpectAbsent, b = Op(b[0]), b[1] == 1, b[2:]
	var fields [3][]byte
	for i := range fields {
		n, rest, ok := uvarint(b)
		if !ok || n > maxField || n > uint64(len(rest)) {
			return c, ErrMalformed
		}
		fields[i], b = rest[:n], rest[n:]
	}
	if len(b) != 0 {
		return c, ErrMalformed
	}
	c.Key = string(fields[0])
	c.Value = nonNil(fields[1])
	c.Expect = nonNil(fields[2])
	return c, nil
}

func uvarint(b []byte) (uint64, []byte, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, b, false
	}
	return v, b[n:], true
}

func nonNil(b []byte) []byte { return append([]byte{}, b...) }

type session struct {
	seq    uint64
	result Result
}

// Machine is the state machine. The zero value is not usable; call New.
type Machine struct {
	data     map[string][]byte
	sessions map[uint64]session

	// NoSessions is a planted bug for testing the checkers: the machine runs
	// every repeated command again. Never set it outside tests.
	NoSessions bool
}

// New returns an empty machine.
func New() *Machine {
	return &Machine{data: map[string][]byte{}, sessions: map[uint64]session{}}
}

// Applied is the outcome of one committed log entry.
type Applied struct {
	Index   raft.Index
	Command Command
	Result  Result
	// Duplicate is true when the entry repeated a command already applied.
	Duplicate bool
}

// Apply feeds committed entries, in order, and returns what each one did.
// Entries without data (a new leader's no-op) change nothing and are not
// reported.
func (m *Machine) Apply(entries []raft.Entry) []Applied {
	var out []Applied
	for _, e := range entries {
		if len(e.Data) == 0 {
			continue
		}
		c, err := Decode(e.Data)
		if err != nil || c.Client == 0 || c.Seq == 0 {
			// Every replica sees the same bytes, so they all skip it alike.
			out = append(out, Applied{Index: e.Index, Command: c, Result: Result{Invalid: true}})
			continue
		}
		res, dup := m.applyOne(c)
		out = append(out, Applied{Index: e.Index, Command: c, Result: res, Duplicate: dup})
	}
	return out
}

func (m *Machine) applyOne(c Command) (Result, bool) {
	if s, ok := m.sessions[c.Client]; ok && !m.NoSessions {
		if c.Seq == s.seq {
			return cloneResult(s.result), true
		}
		if c.Seq < s.seq {
			return Result{Stale: true}, true
		}
	}
	var r Result
	cur, present := m.data[c.Key]
	switch c.Op {
	case Get:
		r = Result{Found: present, Value: cloneBytes(cur, present)}
	case Put:
		m.data[c.Key] = append([]byte{}, c.Value...)
		r.OK = true
	case Delete:
		delete(m.data, c.Key)
		r = Result{Found: present, OK: true}
	case CAS:
		if (c.ExpectAbsent && !present) || (!c.ExpectAbsent && present && bytes.Equal(cur, c.Expect)) {
			m.data[c.Key] = append([]byte{}, c.Value...)
			r.OK = true
		} else {
			r = Result{Found: present, Value: cloneBytes(cur, present)}
		}
	}
	m.sessions[c.Client] = session{seq: c.Seq, result: cloneResult(r)}
	return r, false
}

func cloneBytes(b []byte, present bool) []byte {
	if !present {
		return nil
	}
	return append([]byte{}, b...)
}

func cloneResult(r Result) Result {
	if r.Value != nil {
		r.Value = append([]byte{}, r.Value...)
	}
	return r
}

// Read returns a key without going through the log. It is for tests and
// inspection only: on a live cluster it may be stale.
func (m *Machine) Read(key string) ([]byte, bool) {
	v, ok := m.data[key]
	return cloneBytes(v, ok), ok
}

// Len is the number of keys.
func (m *Machine) Len() int { return len(m.data) }

// Digest hashes the keys, values and sessions in a fixed order. Equal digests
// mean replicas that applied the same log agree on everything, including which
// retries they would still recognise.
func (m *Machine) Digest() uint64 {
	h := fnv.New64a()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(h, "k%d:%s=%d:%x;", len(k), k, len(m.data[k]), m.data[k])
	}
	clients := make([]uint64, 0, len(m.sessions))
	for c := range m.sessions {
		clients = append(clients, c)
	}
	sort.Slice(clients, func(i, j int) bool { return clients[i] < clients[j] })
	for _, c := range clients {
		s := m.sessions[c]
		fmt.Fprintf(h, "s%d:%d:%v,%x,%v,%v,%v;", c, s.seq, s.result.Found, s.result.Value, s.result.OK, s.result.Stale, s.result.Invalid)
	}
	return h.Sum64()
}
