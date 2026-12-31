package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/raft"
)

func sampleMessages() []raft.Message {
	return []raft.Message{
		{Kind: raft.MsgVote, From: 1, To: 2, Term: 7, LastLogIndex: 9, LastLogTerm: 6},
		{Kind: raft.MsgPreVoteReply, From: 2, To: 1, Term: 7, Granted: true},
		{Kind: raft.MsgAppend, From: 1, To: 3, Term: 7, PrevLogIndex: 4, PrevLogTerm: 5, LeaderCommit: 3,
			Entries: []raft.Entry{
				{Term: 6, Index: 5},                           // no-op: nil Data
				{Term: 6, Index: 6, Data: []byte{}},           // empty but present
				{Term: 7, Index: 7, Data: []byte("hello")},    // command
				{Term: 7, Index: 8, Conf: []raft.ID{1, 2, 3}}, // membership change
			}},
		{Kind: raft.MsgAppendReply, From: 3, To: 1, Term: 7, Granted: false, MatchIndex: 2, Hint: 3, Seq: 41},
		{Kind: raft.MsgInstallSnapshot, From: 1, To: 4, Term: 7,
			Snapshot: raft.Snapshot{Index: 100, Term: 6, Data: []byte("state"), Conf: []raft.ID{1, 2, 3, 4}}},
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		got, err := DecodeMessage(EncodeMessage(m))
		if err != nil {
			t.Fatalf("%v: %v", m.Kind, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Errorf("%v round trip:\n got %+v\nwant %+v", m.Kind, got, m)
		}
	}
}

func TestMessageRejectsEveryTruncationAndTrailingByte(t *testing.T) {
	for _, m := range sampleMessages() {
		b := EncodeMessage(m)
		for n := 0; n < len(b); n++ {
			if _, err := DecodeMessage(b[:n]); !errors.Is(err, ErrMalformed) {
				t.Fatalf("%v cut to %d of %d bytes: err = %v", m.Kind, n, len(b), err)
			}
		}
		if _, err := DecodeMessage(append(b, 0)); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%v with a trailing byte: err = %v", m.Kind, err)
		}
	}
}

func TestMessageRejectsBadKindFlagAndHugeCounts(t *testing.T) {
	b := EncodeMessage(sampleMessages()[0])
	bad := append([]byte{}, b...)
	bad[0] = 99
	if _, err := DecodeMessage(bad); err == nil {
		t.Error("unknown kind accepted")
	}
	bad = append([]byte{}, b...)
	bad[1+8*8] = 2 // the Granted flag
	if _, err := DecodeMessage(bad); err == nil {
		t.Error("flag value 2 accepted")
	}
	// An entry count of four billion in a tiny message must fail without allocating for it.
	bad = append([]byte{}, b...)
	off := 1 + 8*8 + 1 + 8 + 8 + 8 // ... Hint, then Seq
	binary.BigEndian.PutUint32(bad[off:], 0xffffffff)
	if _, err := DecodeMessage(bad); err == nil {
		t.Error("absurd entry count accepted")
	}
}

func TestDecodedMessageDoesNotAliasInput(t *testing.T) {
	b := EncodeMessage(sampleMessages()[2])
	m, _ := DecodeMessage(b)
	for i := range b {
		b[i] = 0xff
	}
	if string(m.Entries[2].Data) != "hello" {
		t.Error("decoded data changed when the input buffer was reused")
	}
}

func TestFrames(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, TypeRaft, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&buf, TypeResponse, nil); err != nil {
		t.Fatal(err)
	}
	typ, p, err := ReadFrame(&buf)
	if err != nil || typ != TypeRaft || string(p) != "abc" {
		t.Fatalf("first frame: %d %q %v", typ, p, err)
	}
	typ, p, err = ReadFrame(&buf)
	if err != nil || typ != TypeResponse || len(p) != 0 {
		t.Fatalf("empty frame: %d %q %v", typ, p, err)
	}
	if _, _, err = ReadFrame(&buf); err != io.EOF {
		t.Fatalf("clean end: %v", err)
	}
}

func TestFrameLimits(t *testing.T) {
	for _, n := range []uint32{0, MaxFrame + 1, 0xffffffff} {
		var h [4]byte
		binary.BigEndian.PutUint32(h[:], n)
		if _, _, err := ReadFrame(bytes.NewReader(h[:])); !errors.Is(err, ErrMalformed) {
			t.Errorf("length %d: %v", n, err)
		}
	}
	// A frame cut off mid-body is an error, not a short read.
	var buf bytes.Buffer
	WriteFrame(&buf, TypeRaft, []byte("abcdef"))
	if _, _, err := ReadFrame(bytes.NewReader(buf.Bytes()[:8])); err != io.ErrUnexpectedEOF {
		t.Errorf("truncated body: %v", err)
	}
	if err := WriteFrame(io.Discard, TypeRaft, make([]byte, MaxFrame)); err == nil {
		t.Error("oversized frame written")
	}
}

func TestRequestAndResponse(t *testing.T) {
	c := kv.Command{Client: 5, Seq: 2, Op: kv.CAS, Key: "k", Value: []byte("new"), Expect: []byte("old")}
	got, err := DecodeRequest(EncodeRequest(c))
	if err != nil || !reflect.DeepEqual(got, c) {
		t.Fatalf("request: %+v %v", got, err)
	}
	if _, err := DecodeRequest(kv.Command{Client: 0, Seq: 1, Op: kv.Get}.Encode()); err == nil {
		t.Error("zero client accepted")
	}
	if _, err := DecodeRequest([]byte{1, 2, 3}); err == nil {
		t.Error("garbage accepted")
	}
	for _, p := range []Response{
		{Client: 5, Seq: 2, Status: StatusOK, Result: kv.Result{Found: true, OK: true, Value: []byte("v")}},
		{Client: 5, Seq: 3, Status: StatusNotLeader, Leader: "127.0.0.1:7002"},
		{Client: 1, Seq: 1, Status: StatusBusy, Result: kv.Result{Stale: true, Invalid: true}},
	} {
		b := EncodeResponse(p)
		q, err := DecodeResponse(b)
		if err != nil {
			t.Fatal(err)
		}
		// nil and empty Value both come back nil.
		if len(p.Result.Value) == 0 {
			p.Result.Value = nil
		}
		if !reflect.DeepEqual(q, p) {
			t.Errorf("response: got %+v want %+v", q, p)
		}
		for n := 0; n < len(b); n++ {
			if _, err := DecodeResponse(b[:n]); err == nil {
				t.Fatalf("response cut to %d bytes accepted", n)
			}
		}
	}
	if _, err := DecodeResponse(EncodeResponse(Response{Client: 1, Seq: 1, Status: 9})); err == nil {
		t.Error("unknown status accepted")
	}
}

func FuzzDecodeMessage(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(EncodeMessage(m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		// Anything accepted must re-encode to the same bytes: one meaning per byte string.
		if !bytes.Equal(EncodeMessage(m), b) {
			t.Fatalf("accepted bytes do not round trip: %x", b)
		}
	})
}
