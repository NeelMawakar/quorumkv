package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func ent(term raft.Term, idx raft.Index, d string) raft.Entry {
	if d == "<nil>" {
		return raft.Entry{Term: term, Index: idx}
	}
	return raft.Entry{Term: term, Index: idx, Data: []byte(d)}
}

// script is a sequence of actions and the state each prefix of it must recover to.
func script() ([]raft.Action, []raft.Durable) {
	acts := []raft.Action{
		raft.PersistState{Term: 1, VotedFor: 2},
		raft.AppendLog{After: 0, Entries: []raft.Entry{ent(1, 1, "<nil>"), ent(1, 2, "hello")}},
		raft.AppendLog{After: 2, Entries: []raft.Entry{ent(1, 3, ""), ent(1, 4, "world")}},
		raft.PersistState{Term: 2},
		raft.AppendLog{After: 2, Entries: []raft.Entry{ent(2, 3, "replaced")}}, // truncates 3,4
		raft.AppendLog{After: 3, Entries: nil},
	}
	var states []raft.Durable
	d := raft.Durable{}
	states = append(states, d.Clone())
	for _, a := range acts {
		switch a := a.(type) {
		case raft.PersistState:
			d.PersistState = a
		case raft.AppendLog:
			d.Log = append(d.Log[:a.After:a.After], a.Entries...)
		}
		states = append(states, d.Clone())
	}
	return acts, states
}

func build(t *testing.T, acts []raft.Action) (data []byte, ends []int) {
	t.Helper()
	data = append(data, Header...)
	ends = []int{len(data)}
	for _, a := range acts {
		b, err := Encode(a)
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, b...)
		ends = append(ends, len(data))
	}
	return
}

func same(a, b raft.Durable) bool {
	if a.Term != b.Term || a.VotedFor != b.VotedFor || len(a.Log) != len(b.Log) ||
		a.Snapshot.Index != b.Snapshot.Index || a.Snapshot.Term != b.Snapshot.Term || !bytes.Equal(a.Snapshot.Data, b.Snapshot.Data) ||
		!slices.Equal(a.Snapshot.Conf, b.Snapshot.Conf) {
		return false
	}
	for i := range a.Log {
		x, y := a.Log[i], b.Log[i]
		if x.Term != y.Term || x.Index != y.Index || !bytes.Equal(x.Data, y.Data) || (x.Data == nil) != (y.Data == nil) || !slices.Equal(x.Conf, y.Conf) {
			return false
		}
	}
	return true
}

func TestRoundTrip(t *testing.T) {
	acts, states := script()
	data, _ := build(t, acts)
	d, valid, err := Recover(data)
	if err != nil || valid != len(data) || !same(d, states[len(states)-1]) {
		t.Fatalf("err=%v valid=%d/%d state=%+v", err, valid, len(data), d)
	}
	if d.Log[0].Data != nil || d.Log[1].Data == nil {
		t.Fatal("no-op entries must stay nil")
	}
}

// Cut the file at every possible byte: recovery must yield exactly the state
// after the last complete record, and say where the valid prefix ends.
func TestEveryTornPrefixRecoversToARecordBoundary(t *testing.T) {
	acts, states := script()
	data, ends := build(t, acts)
	for cut := 0; cut <= len(data); cut++ {
		d, valid, err := Recover(data[:cut])
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		want := 0 // index into states
		for i, e := range ends {
			if e <= cut {
				want = i
			}
		}
		if cut < len(Header) {
			want = 0
		}
		if !same(d, states[want]) {
			t.Fatalf("cut %d: recovered %+v, want state %d %+v", cut, d, want, states[want])
		}
		wantValid := ends[want]
		if cut < len(Header) {
			wantValid = 0
		}
		if valid != wantValid {
			t.Fatalf("cut %d: valid %d, want %d", cut, valid, wantValid)
		}
	}
}

// A torn write can also leave garbage (a partly written sector) instead of a
// clean cut. Garbage in the tail record must be dropped, not reported.
func TestGarbageInTheLastRecordIsATornWrite(t *testing.T) {
	acts, states := script()
	data, ends := build(t, acts)
	last := len(acts) - 1
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 500; trial++ {
		b := append([]byte(nil), data...)
		i := ends[last] + rng.IntN(len(b)-ends[last])
		b[i] ^= byte(1 + rng.IntN(255))
		d, valid, err := Recover(b)
		if err != nil {
			t.Fatalf("flip at %d: %v", i, err)
		}
		if valid != ends[last] || !same(d, states[last]) {
			t.Fatalf("flip at %d: valid=%d want %d", i, valid, ends[last])
		}
	}
}

// Damage with intact records after it is not a crash artifact: refuse it
// instead of quietly dropping entries that may have been acknowledged.
func TestCorruptionInTheMiddleIsAnError(t *testing.T) {
	acts, _ := script()
	data, ends := build(t, acts)
	for rec := 0; rec < len(acts)-1; rec++ {
		for off := ends[rec]; off < ends[rec+1]; off++ { // every byte: length, checksums and body
			b := append([]byte(nil), data...)
			b[off] ^= 0x40
			if _, _, err := Recover(b); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("flip in record %d at %d: err = %v", rec, off, err)
			}
		}
	}
}

// Two adjacent damaged records, then intact ones: still not a torn tail.
func TestTwoBadRecordsBeforeGoodOnesIsAnError(t *testing.T) {
	acts, _ := script()
	data, ends := build(t, acts)
	data[ends[1]+2] ^= 0x10
	data[ends[2]+2] ^= 0x10
	if _, _, err := Recover(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func TestHugeAfterWithValidChecksumIsRejectedNotPanicked(t *testing.T) {
	for _, after := range []raft.Index{1 << 63, 1<<64 - 1, 1} {
		bad, _ := Encode(raft.AppendLog{After: after})
		if _, _, err := Recover(append(append([]byte(nil), Header...), bad...)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("after=%d: %v", after, err)
		}
	}
	// A count far larger than the record can hold.
	good, _ := Encode(raft.AppendLog{After: 0, Entries: []raft.Entry{ent(1, 1, "x")}})
	b := append([]byte(nil), good...)
	// count lives after kind(1)+after(8) in the body: header 12 + 9.
	b[12+9], b[12+10], b[12+11], b[12+12] = 0xff, 0xff, 0xff, 0xff
	binary.BigEndian.PutUint32(b[8:], crc32.Checksum(b[12:], castagnoli)) // re-seal the checksum
	if _, _, err := Recover(append(append([]byte(nil), Header...), b...)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("huge count: %v", err)
	}
}

func TestFileRefusesUseAfterAWriteError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	w, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	w.f.Close() // makes the next write fail
	if err := w.Write(raft.PersistState{Term: 1}); err == nil {
		t.Fatal("write on a closed file succeeded")
	}
	if err := w.Write(raft.PersistState{Term: 2}); err == nil {
		t.Fatal("file accepted a write after a failure")
	}
	if err := w.Sync(); err == nil {
		t.Fatal("file synced after a failure")
	}
}

func TestBadHeader(t *testing.T) {
	for _, h := range [][]byte{[]byte("XKVW\x01"), []byte("QKVW\x03rest"), []byte("Z")} {
		if _, _, err := Recover(h); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%q: %v", h, err)
		}
	}
}

func TestStructurallyInvalidRecordIsCorrupt(t *testing.T) {
	// A well-checksummed record that appends after an index beyond the log.
	bad, _ := Encode(raft.AppendLog{After: 5, Entries: []raft.Entry{ent(1, 6, "x")}})
	data := append(append([]byte(nil), Header...), bad...)
	if _, _, err := Recover(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
	// Non-consecutive entry indexes.
	bad, _ = Encode(raft.AppendLog{After: 0, Entries: []raft.Entry{ent(1, 1, "x"), ent(1, 3, "y")}})
	if _, _, err := Recover(append(append([]byte(nil), Header...), bad...)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func TestHugeLengthFieldIsTreatedAsTornNotAllocated(t *testing.T) {
	data := append(append([]byte(nil), Header...), 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 1)
	d, valid, err := Recover(data)
	if err != nil || valid != len(Header) || len(d.Log) != 0 {
		t.Fatalf("valid=%d err=%v", valid, err)
	}
}

func TestEncodeRejectsOtherActions(t *testing.T) {
	if _, err := Encode(raft.Send{}); err == nil {
		t.Fatal("encoded a Send")
	}
}

// Random bytes must never panic or hang recovery.
func FuzzRecover(f *testing.F) {
	acts, _ := script()
	data := append([]byte(nil), Header...)
	for _, a := range acts {
		b, _ := Encode(a)
		data = append(data, b...)
	}
	f.Add(data)
	sacts, _ := snapScript()
	sdata := append([]byte(nil), Header...)
	for _, a := range sacts {
		b, _ := Encode(a)
		sdata = append(sdata, b...)
	}
	f.Add(sdata)
	f.Add(Header)
	f.Fuzz(func(t *testing.T, b []byte) {
		d, valid, err := Recover(b)
		if err == nil && (valid < 0 || valid > len(b)) {
			t.Fatalf("valid %d of %d", valid, len(b))
		}
		if err == nil {
			// What we accepted must re-recover identically from its valid prefix.
			d2, v2, err2 := Recover(b[:valid])
			if err2 != nil || v2 != valid && valid >= len(Header) || !same(d, d2) {
				t.Fatalf("prefix not stable: %v %d %d", err2, v2, valid)
			}
		}
	})
}

func TestFileSurvivesReopenAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	w, d, err := Open(path)
	if err != nil || len(d.Log) != 0 {
		t.Fatal(err)
	}
	acts, states := script()
	for _, a := range acts {
		if err := w.Write(a); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	// Tear the last record in half.
	st, _ := os.Stat(path)
	if err := os.Truncate(path, st.Size()-3); err != nil {
		t.Fatal(err)
	}
	w, d, err = Open(path)
	if err != nil || !same(d, states[len(states)-2]) {
		t.Fatalf("err=%v state=%+v", err, d)
	}
	// Appending after recovery must continue cleanly from the valid prefix.
	if err := w.Write(raft.PersistState{Term: 9}); err != nil {
		t.Fatal(err)
	}
	w.Sync()
	w.Close()
	_, d2, err := Open(path)
	if err != nil || d2.Term != 9 || !reflect.DeepEqual(len(d2.Log), len(d.Log)) {
		t.Fatalf("err=%v %+v", err, d2)
	}
}

func TestOpenRefusesCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	acts, _ := script()
	data, ends := build(t, acts)
	data[ends[1]+13] ^= 1
	os.WriteFile(path, data, 0o600)
	if _, _, err := Open(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}
