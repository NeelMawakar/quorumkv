// Package wal is quorumkv's write-ahead log: the bytes behind raft.PersistState
// and raft.AppendLog.
//
// File layout: a 5-byte header ("QKVW" and a version byte), then records:
//
//	length  uint32  bytes in kind+payload
//	lencrc  uint32  CRC-32C of the length field alone
//	crc     uint32  CRC-32C of kind+payload
//	kind    byte    1 = state, 2 = log append, 3 = snapshot
//	payload
//
// A snapshot record (index, term, data) replaces everything the snapshot
// covers: recovery drops log entries through its index, keeping later ones
// only if the log held that index with the snapshot's term. Appending the
// record is what makes a snapshot durable; Compact later rewrites the whole
// file without the dropped entries, by writing a new file and renaming it over
// the old one, so a crash leaves either the old file or the new one.
//
// Recovery replays records in order. A record that is cut short, or whose
// checksum fails with nothing valid after it, is a torn write from a crash:
// it and everything after it is discarded. A checksum failure followed by more
// well-formed record cannot be a torn tail (a crash only damages the end), so
// it is reported as corruption instead of silently losing acknowledged
// entries. Assumptions: a sync batch reaches disk in order (a later record is
// never kept while an earlier one of the same batch is lost), and no record's
// data contains a complete, valid record of its own that a torn tail could
// expose. If either is false the result is a refusal to start, never silent
// data loss.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// Header is the file prefix; the last byte is the format version.
var Header = []byte{'Q', 'K', 'V', 'W', 2}

const (
	kindState  = 1
	kindAppend = 2
	kindSnap   = 3
	maxRecord  = 64 << 20
)

// ErrCorrupt means the file is damaged somewhere other than at its tail.
var ErrCorrupt = errors.New("wal: corrupt")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Encode returns the bytes for one action, which must be a raft.PersistState
// or a raft.AppendLog. The header is not included.
func Encode(a raft.Action) ([]byte, error) {
	var kind byte
	var p []byte
	switch a := a.(type) {
	case raft.PersistState:
		kind = kindState
		p = binary.BigEndian.AppendUint64(p, uint64(a.Term))
		p = binary.BigEndian.AppendUint64(p, uint64(a.VotedFor))
	case raft.AppendLog:
		kind = kindAppend
		p = binary.BigEndian.AppendUint64(p, uint64(a.After))
		p = binary.BigEndian.AppendUint32(p, uint32(len(a.Entries)))
		for _, e := range a.Entries {
			p = binary.BigEndian.AppendUint64(p, uint64(e.Term))
			p = binary.BigEndian.AppendUint64(p, uint64(e.Index))
			if len(e.Conf) > 0 {
				p = append(p, 2)
				p = appendConf(p, e.Conf)
				continue
			}
			if e.Data == nil {
				p = append(p, 0)
				continue
			}
			p = append(p, 1)
			p = binary.BigEndian.AppendUint32(p, uint32(len(e.Data)))
			p = append(p, e.Data...)
		}
	case raft.SaveSnapshot:
		kind = kindSnap
		p = binary.BigEndian.AppendUint64(p, uint64(a.Snapshot.Index))
		p = binary.BigEndian.AppendUint64(p, uint64(a.Snapshot.Term))
		p = binary.BigEndian.AppendUint32(p, uint32(len(a.Snapshot.Data)))
		p = append(p, a.Snapshot.Data...)
		p = appendConf(p, a.Snapshot.Conf)
	default:
		return nil, fmt.Errorf("wal: cannot store %T", a)
	}
	body := append([]byte{kind}, p...)
	if len(body) > maxRecord {
		return nil, fmt.Errorf("wal: record of %d bytes is too large", len(body))
	}
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(out, castagnoli))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(body, castagnoli))
	return append(out, body...), nil
}

// Recover replays data. It returns the durable state, and valid, the number of
// leading bytes that hold complete records (the caller truncates the file to
// that length before appending). Empty data, or data shorter than the header,
// is a fresh log.
func Recover(data []byte) (d raft.Durable, valid int, err error) {
	if len(data) < len(Header) {
		if string(data) != string(Header[:len(data)]) {
			return d, 0, fmt.Errorf("%w: bad header", ErrCorrupt)
		}
		return d, 0, nil // a crash while creating the file
	}
	if string(data[:len(Header)]) != string(Header) {
		return d, 0, fmt.Errorf("%w: bad header or unsupported version", ErrCorrupt)
	}
	pos := len(Header)
	for pos < len(data) {
		body, next, ok := frame(data, pos)
		if !ok {
			// Torn, unless a valid record exists anywhere after it.
			if off := resyncs(data, pos); off >= 0 {
				return d, pos, fmt.Errorf("%w: bad record at offset %d, valid record at %d", ErrCorrupt, pos, off)
			}
			return d, pos, nil
		}
		if err := apply(&d, body); err != nil {
			return d, pos, fmt.Errorf("%w: record at offset %d: %v", ErrCorrupt, pos, err)
		}
		pos = next
	}
	return d, pos, nil
}

const headLen = 12

// header reports the body length if the 12-byte record header at pos is intact.
func header(data []byte, pos int) (n int, ok bool) {
	if len(data)-pos < headLen {
		return 0, false
	}
	if crc32.Checksum(data[pos:pos+4], castagnoli) != binary.BigEndian.Uint32(data[pos+4:]) {
		return 0, false
	}
	n = int(binary.BigEndian.Uint32(data[pos:]))
	return n, n >= 1 && n <= maxRecord
}

// frame returns the body of the record at pos if it is complete and checksums.
func frame(data []byte, pos int) (body []byte, next int, ok bool) {
	n, ok := header(data, pos)
	if !ok || len(data)-pos-headLen < n {
		return nil, 0, false
	}
	body = data[pos+headLen : pos+headLen+n]
	if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(data[pos+8:]) {
		return nil, 0, false
	}
	return body, pos + headLen + n, true
}

// resyncs looks past the bad record at pos for any complete, checksummed
// record and returns its offset, or -1. The length-field checksum makes the
// scan cheap: only offsets with a valid header are examined further.
func resyncs(data []byte, pos int) int {
	for off := pos + 1; off+headLen < len(data); off++ {
		if _, _, ok := frame(data, off); ok {
			return off
		}
	}
	return -1
}

func apply(d *raft.Durable, body []byte) error {
	r := reader{b: body[1:]}
	switch body[0] {
	case kindState:
		d.Term, d.VotedFor = raft.Term(r.u64()), raft.ID(r.u64())
	case kindSnap:
		s := raft.Snapshot{Index: raft.Index(r.u64()), Term: raft.Term(r.u64())}
		s.Data = append([]byte{}, r.bytes(int(r.u32()))...)
		s.Conf = r.conf()
		if r.err != nil {
			break
		}
		if s.Index <= d.Snapshot.Index {
			return fmt.Errorf("snapshot at %d does not advance past %d", s.Index, d.Snapshot.Index)
		}
		var keep []raft.Entry
		// Compare as uint64 first: a huge index must not wrap to a small or negative int.
		if k := uint64(s.Index - d.Snapshot.Index); k <= uint64(len(d.Log)) && d.Log[k-1].Term == s.Term {
			keep = append(keep, d.Log[k:]...)
		}
		d.Snapshot, d.Log = s, keep
	case kindAppend:
		base := d.Snapshot.Index
		after, count := raft.Index(r.u64()), int(r.u32())
		if after < base || uint64(after-base) > uint64(len(d.Log)) || count > len(r.b) {
			return fmt.Errorf("append after %d but log holds %d..%d", after, base+1, base+raft.Index(len(d.Log)))
		}
		var es []raft.Entry
		for i := 0; i < count && r.err == nil; i++ {
			e := raft.Entry{Term: raft.Term(r.u64()), Index: raft.Index(r.u64())}
			switch r.byte() {
			case 0:
			case 1:
				e.Data = append([]byte{}, r.bytes(int(r.u32()))...)
			case 2:
				e.Conf = r.conf()
				if len(e.Conf) == 0 {
					r.err = errors.New("empty configuration entry")
				}
			default:
				r.err = errors.New("unknown entry tag")
			}
			if r.err == nil && e.Index != after+raft.Index(i)+1 {
				return fmt.Errorf("entry index %d, expected %d", e.Index, after+raft.Index(i)+1)
			}
			es = append(es, e)
		}
		if r.err == nil {
			d.Log = append(d.Log[:after-base], es...)
		}
	default:
		return fmt.Errorf("unknown record kind %d", body[0])
	}
	if r.err == nil && len(r.b) != 0 {
		r.err = errors.New("trailing bytes")
	}
	return r.err
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.b) {
		r.err = errors.New("short record")
		return make([]byte, max(n, 0)%16)
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}
func (r *reader) byte() byte {
	if b := r.take(1); len(b) == 1 {
		return b[0]
	}
	return 0
}
func (r *reader) u32() uint32 {
	if b := r.take(4); len(b) == 4 {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}
func (r *reader) u64() uint64 {
	if b := r.take(8); len(b) == 8 {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

// conf reads a server list written by appendConf.
func (r *reader) conf() []raft.ID {
	n := int(r.u32())
	if r.err != nil || n > len(r.b)/8 {
		r.err = errors.New("short record")
		return nil
	}
	var ids []raft.ID
	for i := 0; i < n; i++ {
		ids = append(ids, raft.ID(r.u64()))
	}
	return ids
}

func appendConf(p []byte, ids []raft.ID) []byte {
	p = binary.BigEndian.AppendUint32(p, uint32(len(ids)))
	for _, id := range ids {
		p = binary.BigEndian.AppendUint64(p, uint64(id))
	}
	return p
}

func (r *reader) bytes(n int) []byte { return r.take(n) }

// Image returns the bytes of a fresh log file holding exactly d: the header,
// the state, the snapshot if any, and the entries in batches that stay well
// under the record size limit. Recover(Image(d)) gives back d. It is what
// Compact writes. It fails only if one entry or the snapshot is itself too
// large for a record, which Write would also have refused.
func Image(d raft.Durable) ([]byte, error) {
	out := append([]byte{}, Header...)
	add := func(a raft.Action) error {
		b, err := Encode(a)
		out = append(out, b...)
		return err
	}
	if err := add(d.PersistState); err != nil {
		return nil, err
	}
	if d.Snapshot.Index > 0 {
		if err := add(raft.SaveSnapshot{Snapshot: d.Snapshot}); err != nil {
			return nil, err
		}
	}
	const batchBytes = 1 << 20
	for i := 0; i < len(d.Log); {
		j, size := i, 0
		for j < len(d.Log) && (j == i || size+len(d.Log[j].Data)+32 <= batchBytes) {
			size += len(d.Log[j].Data) + 32
			j++
		}
		if err := add(raft.AppendLog{After: d.Log[i].Index - 1, Entries: d.Log[i:j]}); err != nil {
			return nil, err
		}
		i = j
	}
	return out, nil
}
