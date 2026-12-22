package kv

import (
	"bytes"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func entries(cmds ...Command) []raft.Entry {
	var es []raft.Entry
	for i, c := range cmds {
		es = append(es, raft.Entry{Term: 1, Index: raft.Index(i + 1), Data: c.Encode()})
	}
	return es
}

func apply1(t *testing.T, m *Machine, c Command) Applied {
	t.Helper()
	out := m.Apply(entries(c))
	if len(out) != 1 {
		t.Fatalf("got %d results", len(out))
	}
	return out[0]
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	for _, c := range []Command{
		{Client: 1, Seq: 1, Op: Get, Key: "a"},
		{Client: 300, Seq: 1 << 40, Op: Put, Key: "k", Value: []byte("v")},
		{Client: 2, Seq: 2, Op: Put, Key: "", Value: []byte{}},
		{Client: 2, Seq: 3, Op: CAS, Key: "k", Value: []byte("n"), Expect: []byte("o")},
		{Client: 2, Seq: 4, Op: CAS, Key: "k", Value: []byte("n"), ExpectAbsent: true},
		{Client: 2, Seq: 5, Op: Delete, Key: "k\x00\xff"},
	} {
		got, err := Decode(c.Encode())
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if got.Client != c.Client || got.Seq != c.Seq || got.Op != c.Op || got.Key != c.Key ||
			!bytes.Equal(got.Value, c.Value) || !bytes.Equal(got.Expect, c.Expect) || got.ExpectAbsent != c.ExpectAbsent {
			t.Fatalf("round trip changed %+v into %+v", c, got)
		}
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	good := Command{Client: 1, Seq: 1, Op: Put, Key: "key", Value: []byte("value")}.Encode()
	bad := map[string][]byte{
		"empty":         nil,
		"trailing":      append(append([]byte{}, good...), 0),
		"bad op":        append([]byte{1, 1, 9, 0}, 0, 0, 0),
		"bad flag":      append([]byte{1, 1, byte(Put), 2}, 0, 0, 0),
		"huge length":   {1, 1, byte(Put), 0, 0xff, 0xff, 0xff, 0xff, 0x0f},
		"length > rest": {1, 1, byte(Put), 0, 5, 'a'},
		"bad varint":    {0x80},
	}
	for name, b := range bad {
		if _, err := Decode(b); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for n := 0; n < len(good); n++ { // every truncation fails
		if _, err := Decode(good[:n]); err == nil {
			t.Errorf("truncated to %d bytes accepted", n)
		}
	}
}

func TestBasicOperations(t *testing.T) {
	m := New()
	seq := uint64(0)
	do := func(c Command) Result {
		seq++
		c.Client, c.Seq = 1, seq
		return apply1(t, m, c).Result
	}
	if r := do(Command{Op: Get, Key: "a"}); r.Found || r.Value != nil {
		t.Fatalf("get of missing key: %+v", r)
	}
	if r := do(Command{Op: Put, Key: "a", Value: []byte("1")}); !r.OK {
		t.Fatal("put failed")
	}
	if r := do(Command{Op: Get, Key: "a"}); !r.Found || string(r.Value) != "1" {
		t.Fatalf("get: %+v", r)
	}
	if r := do(Command{Op: Put, Key: "empty", Value: []byte{}}); !r.OK {
		t.Fatal("put empty")
	}
	if r := do(Command{Op: Get, Key: "empty"}); !r.Found || r.Value == nil || len(r.Value) != 0 {
		t.Fatalf("an empty value is not an absent key: %+v", r)
	}
	if r := do(Command{Op: Delete, Key: "a"}); !r.OK || !r.Found {
		t.Fatalf("delete existing: %+v", r)
	}
	if r := do(Command{Op: Delete, Key: "a"}); !r.OK || r.Found {
		t.Fatalf("delete missing: %+v", r)
	}
}

func TestCompareAndSwap(t *testing.T) {
	m := New()
	seq := uint64(0)
	do := func(c Command) Result {
		seq++
		c.Client, c.Seq, c.Op = 1, seq, CAS
		return apply1(t, m, c).Result
	}
	if r := do(Command{Key: "k", Value: []byte("a"), Expect: []byte("")}); r.OK || r.Found {
		t.Fatalf("expecting an empty value must not match an absent key: %+v", r)
	}
	if r := do(Command{Key: "k", Value: []byte("a"), ExpectAbsent: true}); !r.OK {
		t.Fatal("create-if-absent failed")
	}
	if r := do(Command{Key: "k", Value: []byte("b"), ExpectAbsent: true}); r.OK || string(r.Value) != "a" || !r.Found {
		t.Fatalf("create-if-absent over an existing key: %+v", r)
	}
	if r := do(Command{Key: "k", Value: []byte("b"), Expect: []byte("x")}); r.OK || string(r.Value) != "a" {
		t.Fatalf("wrong expectation: %+v", r)
	}
	if r := do(Command{Key: "k", Value: []byte("b"), Expect: []byte("a")}); !r.OK {
		t.Fatal("right expectation failed")
	}
	if v, _ := m.Read("k"); string(v) != "b" {
		t.Fatalf("value is %q", v)
	}
}

func TestRetryAppliesOnceAndReturnsTheSameReply(t *testing.T) {
	m := New()
	put := Command{Client: 7, Seq: 1, Op: Put, Key: "k", Value: []byte("1")}
	apply1(t, m, put)
	// Another client overwrites, then the first client's retry arrives late:
	// it must not put "1" back.
	apply1(t, m, Command{Client: 8, Seq: 1, Op: Put, Key: "k", Value: []byte("2")})
	r := apply1(t, m, put)
	if !r.Duplicate || !r.Result.OK {
		t.Fatalf("retry: %+v", r)
	}
	if v, _ := m.Read("k"); string(v) != "2" {
		t.Fatalf("retry was applied again: k=%q", v)
	}
	// A retried compare-and-swap that succeeded keeps saying so, though a
	// second execution would fail.
	cas := Command{Client: 7, Seq: 2, Op: CAS, Key: "k", Value: []byte("3"), Expect: []byte("2")}
	if !apply1(t, m, cas).Result.OK {
		t.Fatal("cas failed")
	}
	if r := apply1(t, m, cas); !r.Duplicate || !r.Result.OK {
		t.Fatalf("retried cas: %+v", r)
	}
	// A retried Get returns the value it first read, not the current one.
	get := Command{Client: 7, Seq: 3, Op: Get, Key: "k"}
	apply1(t, m, get)
	apply1(t, m, Command{Client: 8, Seq: 2, Op: Put, Key: "k", Value: []byte("4")})
	if r := apply1(t, m, get); string(r.Result.Value) != "3" {
		t.Fatalf("retried get saw %q, want the original 3", r.Result.Value)
	}
}

func TestOlderSeqIsStaleAndChangesNothing(t *testing.T) {
	m := New()
	apply1(t, m, Command{Client: 1, Seq: 1, Op: Put, Key: "k", Value: []byte("1")})
	apply1(t, m, Command{Client: 1, Seq: 2, Op: Put, Key: "k", Value: []byte("2")})
	before := m.Digest()
	r := apply1(t, m, Command{Client: 1, Seq: 1, Op: Put, Key: "k", Value: []byte("1")})
	if !r.Result.Stale || m.Digest() != before {
		t.Fatalf("stale command had an effect: %+v", r)
	}
}

func TestInvalidEntriesAreSkippedAndNoOpsIgnored(t *testing.T) {
	m := New()
	before := m.Digest()
	out := m.Apply([]raft.Entry{
		{Index: 1, Term: 1},                       // leader's no-op: not reported
		{Index: 2, Term: 1, Data: []byte("junk")}, // malformed
		{Index: 3, Term: 1, Data: Command{Client: 0, Seq: 1, Op: Put, Key: "k"}.Encode()},
		{Index: 4, Term: 1, Data: Command{Client: 1, Seq: 0, Op: Put, Key: "k"}.Encode()},
	})
	if len(out) != 3 {
		t.Fatalf("got %d results, want 3", len(out))
	}
	for _, a := range out {
		if !a.Result.Invalid {
			t.Fatalf("index %d not marked invalid", a.Index)
		}
	}
	if m.Digest() != before || m.Len() != 0 {
		t.Fatal("invalid entries changed state")
	}
}

func TestResultsDoNotAliasMachineState(t *testing.T) {
	m := New()
	val := []byte("abc")
	apply1(t, m, Command{Client: 1, Seq: 1, Op: Put, Key: "k", Value: val})
	val[0] = 'X' // the caller's slice is not the store's
	r := apply1(t, m, Command{Client: 1, Seq: 2, Op: Get, Key: "k"})
	if string(r.Result.Value) != "abc" {
		t.Fatalf("store aliased the input: %q", r.Result.Value)
	}
	r.Result.Value[0] = 'Y' // nor is a result the store's
	if v, _ := m.Read("k"); string(v) != "abc" {
		t.Fatalf("store aliased the result: %q", v)
	}
	again := apply1(t, m, Command{Client: 1, Seq: 2, Op: Get, Key: "k"})
	if string(again.Result.Value) != "abc" {
		t.Fatalf("cached reply aliased: %q", again.Result.Value)
	}
}

func TestDigestSeesDataAndSessions(t *testing.T) {
	a, b := New(), New()
	if a.Digest() != b.Digest() {
		t.Fatal("empty machines differ")
	}
	apply1(t, a, Command{Client: 1, Seq: 1, Op: Put, Key: "k", Value: []byte("v")})
	if a.Digest() == b.Digest() {
		t.Fatal("digest ignores data")
	}
	apply1(t, b, Command{Client: 2, Seq: 1, Op: Put, Key: "k", Value: []byte("v")})
	if a.Digest() == b.Digest() {
		t.Fatal("digest ignores which client wrote")
	}
}
