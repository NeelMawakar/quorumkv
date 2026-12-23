package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

func snap(idx raft.Index, term raft.Term, data string) raft.Snapshot {
	return raft.Snapshot{Index: idx, Term: term, Data: []byte(data)}
}

func withConf(s raft.Snapshot, ids ...raft.ID) raft.Snapshot { s.Conf = ids; return s }

// snapScript is a history with two snapshots: one that keeps the log suffix
// behind it, one (from a leader's InstallSnapshot) that is ahead of the log and
// so drops everything. states[i] is what the first i actions recover to.
func snapScript() ([]raft.Action, []raft.Durable) {
	acts := []raft.Action{
		raft.PersistState{Term: 1, VotedFor: 1},
		raft.AppendLog{After: 0, Entries: []raft.Entry{ent(1, 1, "a"), ent(1, 2, "b"), raft.Entry{Term: 1, Index: 3, Conf: []raft.ID{1, 2, 3, 4}}, ent(2, 4, "d")}},
		raft.SaveSnapshot{Snapshot: snap(2, 1, "state@2")},                       // keeps 3, 4
		raft.AppendLog{After: 4, Entries: []raft.Entry{ent(2, 5, "e")}},          // absolute indexes
		raft.AppendLog{After: 3, Entries: []raft.Entry{ent(3, 4, "d2")}},         // truncate above the snapshot
		raft.SaveSnapshot{Snapshot: withConf(snap(9, 3, "state@9"), 1, 2, 3, 4)}, // ahead of the log: drops all
		raft.AppendLog{After: 9, Entries: []raft.Entry{ent(3, 10, "j")}},
		raft.SaveSnapshot{Snapshot: snap(10, 3, "state@10")}, // exactly the last entry
	}
	var states []raft.Durable
	var d raft.Durable
	states = append(states, d.Clone())
	for _, a := range acts {
		switch a := a.(type) {
		case raft.PersistState:
			d.PersistState = a
		case raft.AppendLog:
			base := d.Snapshot.Index
			d.Log = append(d.Log[:a.After-base:a.After-base], a.Entries...)
		case raft.SaveSnapshot:
			var keep []raft.Entry
			if k := int(a.Snapshot.Index - d.Snapshot.Index); k <= len(d.Log) && d.Log[k-1].Term == a.Snapshot.Term {
				keep = append(keep, d.Log[k:]...)
			}
			d.Snapshot, d.Log = a.Snapshot, keep
		}
		states = append(states, d.Clone())
	}
	return acts, states
}

func TestSnapshotRecordsRecoverStepByStep(t *testing.T) {
	acts, states := snapScript()
	for n := 0; n <= len(acts); n++ {
		data, _ := build(t, acts[:n])
		d, valid, err := Recover(data)
		if err != nil || valid != len(data) || !same(d, states[n]) {
			t.Fatalf("after %d actions: err=%v state=%+v want %+v", n, err, d, states[n])
		}
	}
	last := states[len(states)-1]
	if last.Snapshot.Index != 10 || len(last.Log) != 0 {
		t.Fatalf("final state %+v", last)
	}
}

func TestSnapshotTornAtEveryByte(t *testing.T) {
	acts, states := snapScript()
	data, ends := build(t, acts)
	for cut := len(Header); cut <= len(data); cut++ {
		want := 0
		for i, e := range ends {
			if e <= cut {
				want = i
			}
		}
		d, valid, err := Recover(data[:cut])
		if err != nil || valid != ends[want] || !same(d, states[want]) {
			t.Fatalf("cut %d: err=%v valid=%d want %d", cut, err, valid, ends[want])
		}
	}
}

func TestImageRoundTripsEveryState(t *testing.T) {
	_, states := snapScript()
	acts, more := script()
	_ = acts
	for i, st := range append(states, more...) {
		img, err := Image(st)
		if err != nil {
			t.Fatal(err)
		}
		d, valid, err := Recover(img)
		if err != nil || valid != len(img) || !same(d, st) {
			t.Fatalf("state %d: err=%v got %+v want %+v", i, err, d, st)
		}
	}
}

func TestImageIsSmallerThanTheHistoryItReplaces(t *testing.T) {
	var acts []raft.Action
	var es []raft.Entry
	for i := 1; i <= 600; i++ { // more than one Image batch
		es = append(es, ent(1, raft.Index(i), "payload-payload-payload"))
	}
	acts = append(acts, raft.AppendLog{After: 0, Entries: es})
	acts = append(acts, raft.SaveSnapshot{Snapshot: snap(590, 1, "tiny")})
	data, _ := build(t, acts)
	d, _, err := Recover(data)
	if err != nil || len(d.Log) != 10 || d.Log[0].Index != 591 {
		t.Fatalf("err=%v log=%d", err, len(d.Log))
	}
	img, _ := Image(d)
	if len(img)*10 > len(data) {
		t.Fatalf("compacted image %d bytes is not much smaller than %d", len(img), len(data))
	}
	// With a long log left, Image must batch rather than emit one huge record.
	big := raft.Durable{Log: es}
	bigImg, _ := Image(big)
	if d2, _, err := Recover(bigImg); err != nil || len(d2.Log) != 600 {
		t.Fatalf("err=%v", err)
	}
}

func TestSnapshotThatDoesNotAdvanceIsCorrupt(t *testing.T) {
	data, _ := build(t, []raft.Action{
		raft.SaveSnapshot{Snapshot: snap(5, 1, "x")},
		raft.SaveSnapshot{Snapshot: snap(5, 1, "y")},
		raft.PersistState{Term: 1}, // a valid record after the bad one rules out a torn tail
	})
	if _, _, err := Recover(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func TestAppendBelowTheSnapshotIsCorrupt(t *testing.T) {
	data, _ := build(t, []raft.Action{
		raft.SaveSnapshot{Snapshot: snap(5, 1, "x")},
		raft.AppendLog{After: 3, Entries: []raft.Entry{ent(1, 4, "old")}},
		raft.PersistState{Term: 1},
	})
	if _, _, err := Recover(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
}

func TestFileCompactKeepsStateAndKeepsAppending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	w, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	acts, states := snapScript()
	for _, a := range acts[:6] {
		if err := w.Write(a); err != nil {
			t.Fatal(err)
		}
	}
	w.Sync()
	before, _ := os.Stat(path)
	if err := w.Compact(path, states[6]); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size() {
		t.Fatalf("compaction did not shrink the file: %d -> %d", before.Size(), after.Size())
	}
	if _, err := os.Stat(path + ".compact"); !os.IsNotExist(err) {
		t.Fatal("temporary file left behind")
	}
	for _, a := range acts[6:] { // appends after compaction land in the new file
		if err := w.Write(a); err != nil {
			t.Fatal(err)
		}
	}
	w.Sync()
	w.Close()
	_, d, err := Open(path)
	if err != nil || !same(d, states[len(states)-1]) {
		t.Fatalf("err=%v state=%+v", err, d)
	}
}

func TestStaleCompactionTempFileIsIgnoredOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	acts, states := snapScript()
	data, _ := build(t, acts)
	os.WriteFile(path, data, 0o600)
	os.WriteFile(path+".compact", []byte("half written garbage"), 0o600) // crash before the rename
	w, d, err := Open(path)
	if err != nil || !same(d, states[len(states)-1]) {
		t.Fatalf("err=%v", err)
	}
	if err := w.Compact(path, d); err != nil { // and a later compaction simply overwrites it
		t.Fatal(err)
	}
	w.Close()
	if _, d, err = Open(path); err != nil || !same(d, states[len(states)-1]) {
		t.Fatalf("err=%v", err)
	}
}

func TestHugeSnapshotIndexDoesNotPanic(t *testing.T) {
	for _, withEntry := range []bool{false, true} {
		acts := []raft.Action{}
		if withEntry {
			acts = append(acts, raft.AppendLog{After: 0, Entries: []raft.Entry{ent(1, 1, "a")}})
		}
		acts = append(acts, raft.SaveSnapshot{Snapshot: snap(1<<63+5, 1, "x")}, raft.PersistState{Term: 1})
		data, _ := build(t, acts)
		// A snapshot far ahead of the log is legal (a leader's InstallSnapshot): it drops the log.
		d, _, err := Recover(data)
		if err != nil || d.Snapshot.Index != 1<<63+5 || len(d.Log) != 0 {
			t.Fatalf("err=%v snapshot=%d log=%d", err, d.Snapshot.Index, len(d.Log))
		}
	}
}

func TestImageBatchesLargeEntriesUnderTheRecordLimit(t *testing.T) {
	big := make([]byte, 1<<20)
	var es []raft.Entry
	for i := 1; i <= 80; i++ { // 80 MiB in all, more than one record may hold
		es = append(es, raft.Entry{Term: 1, Index: raft.Index(i), Data: big})
	}
	img, err := Image(raft.Durable{Log: es})
	if err != nil {
		t.Fatal(err)
	}
	if d, _, err := Recover(img); err != nil || len(d.Log) != 80 {
		t.Fatalf("err=%v", err)
	}
}

func TestConfigurationEntriesAndSnapshotsRoundTrip(t *testing.T) {
	d := raft.Durable{
		Snapshot: withConf(snap(2, 1, "s"), 2, 3, 5),
		Log:      []raft.Entry{{Term: 1, Index: 3, Conf: []raft.ID{2, 3}}, ent(1, 4, "x")},
	}
	img, err := Image(d)
	if err != nil {
		t.Fatal(err)
	}
	got, valid, err := Recover(img)
	if err != nil || valid != len(img) || !same(got, d) {
		t.Fatalf("err=%v got %+v", err, got)
	}
	if got.Log[0].Data != nil || len(got.Log[0].Conf) != 2 || got.Snapshot.Conf[2] != 5 {
		t.Fatalf("configuration lost: %+v", got)
	}
}

func TestConfigurationRecordsTornAtEveryByte(t *testing.T) {
	acts := []raft.Action{
		raft.AppendLog{After: 0, Entries: []raft.Entry{{Term: 1, Index: 1, Conf: []raft.ID{1, 2, 3}}, {Term: 1, Index: 2, Conf: []raft.ID{1, 2, 3, 4}}}},
		raft.SaveSnapshot{Snapshot: withConf(snap(2, 1, "s"), 1, 2, 3, 4)},
	}
	data, ends := build(t, acts)
	for cut := len(Header); cut <= len(data); cut++ {
		d, valid, err := Recover(data[:cut])
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		switch {
		case cut < ends[1]:
			if len(d.Log) != 0 {
				t.Fatalf("cut %d: partial append applied", cut)
			}
		case cut < ends[2]:
			if len(d.Log) != 2 || d.Snapshot.Index != 0 {
				t.Fatalf("cut %d: %+v", cut, d)
			}
		default:
			if d.Snapshot.Index != 2 || len(d.Snapshot.Conf) != 4 {
				t.Fatalf("cut %d: %+v", cut, d)
			}
		}
		_ = valid
	}
}

func TestMalformedConfigurationIsCorrupt(t *testing.T) {
	// An entry tagged as a configuration but listing no servers cannot have
	// been written by Encode, so it is corruption, not a torn tail.
	b, _ := Encode(raft.AppendLog{After: 0, Entries: []raft.Entry{{Term: 1, Index: 1, Conf: []raft.ID{1}}}})
	body := append([]byte{}, b[headLen:]...)
	body = body[:len(body)-12] // drop the count and the one id
	body = append(body, 0, 0, 0, 0)
	rec := frameBody(body)
	rest, _ := Encode(raft.PersistState{Term: 1})
	data := append(append(append([]byte{}, Header...), rec...), rest...)
	if _, _, err := Recover(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err=%v", err)
	}
}

func TestOldFormatVersionIsRefused(t *testing.T) {
	old := append([]byte{}, Header...)
	old[len(old)-1] = 1
	if _, _, err := Recover(old); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("version 1 files lack configurations and must not be read as version 2: %v", err)
	}
}

// frameBody wraps a record body in the length and checksum header.
func frameBody(body []byte) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(out, castagnoli))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(body, castagnoli))
	return append(out, body...)
}
