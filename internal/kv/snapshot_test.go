package kv

import (
	"bytes"
	"errors"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// busy returns a machine with several keys (one with an empty value), clients
// whose latest replies cover every result shape, and an applied index.
func busy(t *testing.T) *Machine {
	t.Helper()
	m := New()
	cmds := []Command{
		{Client: 1, Seq: 1, Op: Put, Key: "a", Value: []byte("1")},
		{Client: 1, Seq: 2, Op: Put, Key: "empty", Value: []byte{}},
		{Client: 2, Seq: 1, Op: Get, Key: "a"},                                            // value present
		{Client: 3, Seq: 1, Op: Get, Key: "missing"},                                      // not found, nil value
		{Client: 4, Seq: 1, Op: Get, Key: "empty"},                                        // found, empty non-nil value
		{Client: 5, Seq: 1, Op: CAS, Key: "a", Value: []byte("2"), Expect: []byte("zzz")}, // failed CAS returns the value
		{Client: 6, Seq: 1, Op: Delete, Key: "a"},
	}
	for i, c := range cmds {
		m.Apply([]raft.Entry{{Term: 1, Index: raft.Index(i + 1), Data: c.Encode()}})
	}
	m.Apply([]raft.Entry{{Term: 1, Index: 8}, {Term: 1, Index: 9, Data: []byte("junk")}}) // a no-op and an invalid entry
	return m
}

func TestSnapshotRestoreGivesIdenticalState(t *testing.T) {
	m := busy(t)
	snap := m.Snapshot()
	r := New()
	r.Apply([]raft.Entry{{Term: 1, Index: 1, Data: Command{Client: 77, Seq: 1, Op: Put, Key: "stale", Value: []byte("gone")}.Encode()}})
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if r.Digest() != m.Digest() || r.AppliedIndex() != 9 || m.AppliedIndex() != 9 {
		t.Fatalf("digest %x vs %x, applied %d", r.Digest(), m.Digest(), r.AppliedIndex())
	}
	if _, ok := r.Read("stale"); ok {
		t.Fatal("restore must replace the old state, not merge")
	}
	if !bytes.Equal(r.Snapshot(), snap) {
		t.Fatal("the encoding must be canonical: snapshot of a restore differs")
	}
	if v, ok := r.Read("empty"); !ok || v == nil || len(v) != 0 {
		t.Fatalf("empty value came back as %v, %v", v, ok)
	}
}

func TestRestoredMachineStillRecognisesRetries(t *testing.T) {
	m := busy(t)
	r := New()
	if err := r.Restore(m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	// A retry of every client's last command must return the stored reply and change nothing.
	before := r.Digest()
	for _, c := range []Command{
		{Client: 2, Seq: 1, Op: Get, Key: "a"},
		{Client: 3, Seq: 1, Op: Get, Key: "missing"},
		{Client: 4, Seq: 1, Op: Get, Key: "empty"},
		{Client: 5, Seq: 1, Op: CAS, Key: "a", Value: []byte("2"), Expect: []byte("zzz")},
		{Client: 1, Seq: 2, Op: Put, Key: "empty", Value: []byte("overwrite")},
	} {
		want := m.Apply([]raft.Entry{{Term: 1, Index: 10, Data: c.Encode()}})[0]
		got := r.Apply([]raft.Entry{{Term: 1, Index: 10, Data: c.Encode()}})[0]
		if !got.Duplicate || !want.Duplicate || got.Result.Found != want.Result.Found || !bytes.Equal(got.Result.Value, want.Result.Value) ||
			(got.Result.Value == nil) != (want.Result.Value == nil) || got.Result.OK != want.Result.OK {
			t.Fatalf("client %d retry: restored %+v, original %+v", c.Client, got, want)
		}
	}
	if r.Digest() != m.Digest() || r.Digest() != before {
		t.Fatal("retries changed state")
	}
	// A stale seq is still stale.
	if got := r.Apply([]raft.Entry{{Term: 1, Index: 11, Data: Command{Client: 1, Seq: 1, Op: Put, Key: "a", Value: []byte("x")}.Encode()}})[0]; !got.Result.Stale {
		t.Fatalf("%+v", got)
	}
}

func TestPlantedBugSnapshotWithoutSessionsLosesRetries(t *testing.T) {
	m := busy(t)
	m.SnapshotWithoutSessions = true
	r := New()
	if err := r.Restore(m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	retry := Command{Client: 1, Seq: 2, Op: Put, Key: "empty", Value: []byte("again")}
	if got := r.Apply([]raft.Entry{{Term: 1, Index: 10, Data: retry.Encode()}})[0]; got.Duplicate {
		t.Fatal("the planted bug should make the restored machine run the retry again")
	}
	if r.Digest() == m.Digest() {
		t.Fatal("digest should show sessions missing")
	}
}

func TestRestoreRejectsAnythingSnapshotCouldNotHaveWritten(t *testing.T) {
	snap := busy(t).Snapshot()
	m := New()
	if err := m.Restore(snap); err != nil {
		t.Fatal(err)
	}
	want := m.Digest()
	bad := map[string][]byte{"empty": nil, "version": append([]byte{9}, snap[1:]...), "trailing": append(append([]byte{}, snap...), 0)}
	for cut := 1; cut < len(snap); cut++ {
		bad["truncated"+string(rune('a'+cut%26))+string(rune('0'+cut/26))] = snap[:cut]
	}
	for name, b := range bad {
		if err := m.Restore(b); !errors.Is(err, ErrBadSnapshot) {
			t.Errorf("%s: err = %v", name, err)
		}
		if m.Digest() != want || m.AppliedIndex() != 9 {
			t.Fatalf("%s: a refused snapshot changed the machine", name)
		}
	}
}

func TestRestoreRejectsUnsortedDuplicateAndZeroClients(t *testing.T) {
	enc := func(keys []string, clients []uint64) []byte {
		b := []byte{snapshotVersion, 5, byte(len(keys))}
		for _, k := range keys {
			b = append(b, byte(len(k)))
			b = append(b, k...)
			b = append(b, 0)
		}
		b = append(b, byte(len(clients)))
		for _, c := range clients {
			b = append(b, byte(c), 1, 0, 0) // client, seq 1, no flags, empty value
		}
		return b
	}
	if err := New().Restore(enc([]string{"a", "b"}, []uint64{1, 2})); err != nil {
		t.Fatalf("control: %v", err)
	}
	for name, b := range map[string][]byte{
		"unsorted keys": enc([]string{"b", "a"}, nil), "duplicate key": enc([]string{"a", "a"}, nil),
		"unsorted clients": enc(nil, []uint64{2, 1}), "duplicate client": enc(nil, []uint64{1, 1}), "client zero": enc(nil, []uint64{0}),
	} {
		if err := New().Restore(b); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestRestoreDoesNotAliasItsInput(t *testing.T) {
	m := New()
	m.Apply([]raft.Entry{{Term: 1, Index: 1, Data: Command{Client: 1, Seq: 1, Op: Put, Key: "k", Value: []byte("vvv")}.Encode()}})
	snap := m.Snapshot()
	r := New()
	r.Restore(snap)
	for i := range snap {
		snap[i] = 0xff
	}
	if v, _ := r.Read("k"); string(v) != "vvv" {
		t.Fatalf("restored state changed with the input buffer: %q", v)
	}
}

func TestEmptyMachineSnapshot(t *testing.T) {
	m := New()
	r := busy(t)
	if err := r.Restore(m.Snapshot()); err != nil || r.Len() != 0 || r.AppliedIndex() != 0 {
		t.Fatalf("err=%v len=%d", err, r.Len())
	}
}

func FuzzRestore(f *testing.F) {
	f.Add(New().Snapshot())
	f.Fuzz(func(t *testing.T, b []byte) {
		m := New()
		if err := m.Restore(b); err != nil {
			return
		}
		// Whatever is accepted is canonical: writing it back gives the same bytes.
		if !bytes.Equal(m.Snapshot(), b) {
			t.Fatalf("accepted %x but re-encodes as %x", b, m.Snapshot())
		}
	})
}

func TestAppliedIndexTracksEveryEntry(t *testing.T) {
	m := New()
	m.Apply([]raft.Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2, Data: []byte("bad")}})
	if m.AppliedIndex() != 2 {
		t.Fatalf("%d", m.AppliedIndex())
	}
}
