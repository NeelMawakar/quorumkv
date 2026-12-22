// Package wal is quorumkv's write-ahead log: the bytes behind raft.PersistState
// and raft.AppendLog.
//
// File layout: a 5-byte header ("QKVW" and a version byte), then records:
//
//	length  uint32  bytes in kind+payload
//	crc     uint32  CRC-32C of kind+payload
//	kind    byte    1 = state, 2 = log append
//	payload
//
// Recovery replays records in order. A record that is cut short, or whose
// checksum fails with nothing valid after it, is a torn write from a crash:
// it and everything after it is discarded. A checksum failure followed by more
// well-formed data cannot be a torn tail (a crash only damages the end), so it
// is reported as corruption instead of silently losing acknowledged entries.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// Header is the file prefix; the last byte is the format version.
var Header = []byte{'Q', 'K', 'V', 'W', 1}

const (
	kindState  = 1
	kindAppend = 2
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
			if e.Data == nil {
				p = append(p, 0)
				continue
			}
			p = append(p, 1)
			p = binary.BigEndian.AppendUint32(p, uint32(len(e.Data)))
			p = append(p, e.Data...)
		}
	default:
		return nil, fmt.Errorf("wal: cannot store %T", a)
	}
	body := append([]byte{kind}, p...)
	if len(body) > maxRecord {
		return nil, fmt.Errorf("wal: record of %d bytes is too large", len(body))
	}
	out := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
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
			// Torn, unless valid-looking records follow.
			if resyncs(data, pos) {
				return d, pos, fmt.Errorf("%w: bad record at offset %d is followed by more data", ErrCorrupt, pos)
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

// frame returns the body of the record at pos if it is complete and checksums.
func frame(data []byte, pos int) (body []byte, next int, ok bool) {
	if len(data)-pos < 8 {
		return nil, 0, false
	}
	n := int(binary.BigEndian.Uint32(data[pos:]))
	if n < 1 || n > maxRecord || len(data)-pos-8 < n {
		return nil, 0, false
	}
	body = data[pos+8 : pos+8+n]
	if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(data[pos+4:]) {
		return nil, 0, false
	}
	return body, pos + 8 + n, true
}

// resyncs reports whether a complete, checksummed record exists after the bad
// one at pos. Only the record's own claimed length is used to skip it; if that
// length is itself garbage, the record is judged torn.
func resyncs(data []byte, pos int) bool {
	if len(data)-pos < 8 {
		return false
	}
	n := int(binary.BigEndian.Uint32(data[pos:]))
	if n < 1 || n > maxRecord || len(data)-pos-8 < n {
		return false
	}
	_, _, ok := frame(data, pos+8+n)
	return ok
}

func apply(d *raft.Durable, body []byte) error {
	r := reader{b: body[1:]}
	switch body[0] {
	case kindState:
		d.Term, d.VotedFor = raft.Term(r.u64()), raft.ID(r.u64())
	case kindAppend:
		after, count := raft.Index(r.u64()), int(r.u32())
		if int(after) > len(d.Log) {
			return fmt.Errorf("append after %d but log has %d entries", after, len(d.Log))
		}
		var es []raft.Entry
		for i := 0; i < count && r.err == nil; i++ {
			e := raft.Entry{Term: raft.Term(r.u64()), Index: raft.Index(r.u64())}
			if r.byte() == 1 {
				e.Data = append([]byte{}, r.bytes(int(r.u32()))...)
			}
			if r.err == nil && e.Index != after+raft.Index(i)+1 {
				return fmt.Errorf("entry index %d, expected %d", e.Index, after+raft.Index(i)+1)
			}
			es = append(es, e)
		}
		if r.err == nil {
			d.Log = append(d.Log[:after], es...)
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
func (r *reader) bytes(n int) []byte { return r.take(n) }
