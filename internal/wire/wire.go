// Package wire is the byte format of everything quorumkv sends over TCP: Raft
// messages between servers and commands and replies between clients and
// servers. It is written by hand, in big-endian fixed-width integers, so that
// the format can be read in one sitting and so that decoding is strict: a
// frame that is not exactly one well-formed value is an error, never a guess.
//
// A frame on the wire is: 4 bytes length, 1 byte type, payload. The length
// counts the type byte and the payload and may not exceed MaxFrame.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/neelmawakar/quorumkv/internal/kv"
	"github.com/neelmawakar/quorumkv/internal/raft"
)

// Frame types.
const (
	TypeRaft     byte = 1 // a raft.Message from another server
	TypeRequest  byte = 2 // a client command
	TypeResponse byte = 3 // the reply to one
)

// MaxFrame bounds a frame, so a hostile or corrupt length cannot make a
// server allocate gigabytes. A snapshot travels as one message (no
// chunking), so it must fit in this limit.
const MaxFrame = 64 << 20

// ErrMalformed is returned for bytes that are not exactly one valid value.
var ErrMalformed = errors.New("wire: malformed")

// WriteFrame writes one frame with a single Write call.
func WriteFrame(w io.Writer, typ byte, payload []byte) error {
	if len(payload)+1 > MaxFrame {
		return fmt.Errorf("wire: frame of %d bytes is too large", len(payload)+1)
	}
	b := make([]byte, 0, 5+len(payload))
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)+1))
	b = append(b, typ)
	b = append(b, payload...)
	_, err := w.Write(b)
	return err
}

// ReadFrame reads one frame. A length of zero or above MaxFrame is rejected
// before anything is allocated.
func ReadFrame(r io.Reader) (typ byte, payload []byte, err error) {
	var h [4]byte
	if _, err = io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(h[:])
	if n == 0 || n > MaxFrame {
		return 0, nil, fmt.Errorf("%w: frame length %d", ErrMalformed, n)
	}
	buf := make([]byte, n)
	if _, err = io.ReadFull(r, buf); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	return buf[0], buf[1:], nil
}

// ---- Raft messages ----

// EncodeMessage serialises m.
func EncodeMessage(m raft.Message) []byte {
	var b []byte
	b = append(b, byte(m.Kind))
	b = u64(b, uint64(m.From))
	b = u64(b, uint64(m.To))
	b = u64(b, uint64(m.Term))
	b = u64(b, uint64(m.LastLogIndex))
	b = u64(b, uint64(m.LastLogTerm))
	b = u64(b, uint64(m.PrevLogIndex))
	b = u64(b, uint64(m.PrevLogTerm))
	b = u64(b, uint64(m.LeaderCommit))
	if m.Granted {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = u64(b, uint64(m.MatchIndex))
	b = u64(b, uint64(m.Hint))
	b = u64(b, m.Seq)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Entries)))
	for _, e := range m.Entries {
		b = u64(b, uint64(e.Term))
		b = u64(b, uint64(e.Index))
		b = blob(b, e.Data) // nil (a no-op) and empty are told apart by the flag below
		b = conf(b, e.Conf)
	}
	b = u64(b, uint64(m.Snapshot.Index))
	b = u64(b, uint64(m.Snapshot.Term))
	b = blob(b, m.Snapshot.Data)
	b = conf(b, m.Snapshot.Conf)
	return b
}

// DecodeMessage parses exactly one message.
func DecodeMessage(b []byte) (raft.Message, error) {
	r := &reader{b: b}
	var m raft.Message
	m.Kind = raft.Kind(r.byte())
	m.From = raft.ID(r.u64())
	m.To = raft.ID(r.u64())
	m.Term = raft.Term(r.u64())
	m.LastLogIndex = raft.Index(r.u64())
	m.LastLogTerm = raft.Term(r.u64())
	m.PrevLogIndex = raft.Index(r.u64())
	m.PrevLogTerm = raft.Term(r.u64())
	m.LeaderCommit = raft.Index(r.u64())
	switch r.byte() {
	case 0:
	case 1:
		m.Granted = true
	default:
		r.fail()
	}
	m.MatchIndex = raft.Index(r.u64())
	m.Hint = raft.Index(r.u64())
	m.Seq = r.u64()
	n := r.u32()
	// Every entry takes at least 18 bytes, so a count the remaining bytes
	// cannot hold is rejected before allocating for it.
	if uint64(n)*18 > uint64(len(r.b)) {
		r.fail()
	}
	if r.err == nil && n > 0 {
		m.Entries = make([]raft.Entry, n)
		for i := range m.Entries {
			e := &m.Entries[i]
			e.Term = raft.Term(r.u64())
			e.Index = raft.Index(r.u64())
			e.Data = r.blob()
			e.Conf = r.conf()
		}
	}
	m.Snapshot.Index = raft.Index(r.u64())
	m.Snapshot.Term = raft.Term(r.u64())
	m.Snapshot.Data = r.blob()
	m.Snapshot.Conf = r.conf()
	if r.err != nil || len(r.b) != 0 {
		return raft.Message{}, ErrMalformed
	}
	if m.Kind < raft.MsgVote || m.Kind > raft.MsgInstallSnapshot {
		return raft.Message{}, ErrMalformed
	}
	return m, nil
}

// ---- Client requests and replies ----

// Response is the server's answer to a request. Exactly one of Result and
// NotLeader/Err is meaningful: when Status is StatusOK, Result holds the
// outcome of the command.
type Response struct {
	Client, Seq uint64 // echo of the request, so replies can be matched
	Status      Status
	Leader      string // StatusNotLeader: where the server thinks the leader is, "" if unknown
	Result      kv.Result
}

// Status says whether the command ran.
type Status uint8

const (
	StatusOK        Status = iota + 1 // the command was committed and applied; see Result
	StatusNotLeader                   // this server cannot accept it; try Leader or another server
	StatusBusy                        // the server is overloaded or shutting down; retry later
)

// EncodeRequest serialises a command. It is exactly kv.Command.Encode: the
// bytes a client sends are the bytes the log stores.
func EncodeRequest(c kv.Command) []byte { return c.Encode() }

// DecodeRequest parses a command.
func DecodeRequest(b []byte) (kv.Command, error) {
	c, err := kv.Decode(b)
	if err != nil || c.Client == 0 || c.Seq == 0 {
		return kv.Command{}, ErrMalformed
	}
	return c, nil
}

// EncodeResponse serialises a response.
func EncodeResponse(p Response) []byte {
	var b []byte
	b = u64(b, p.Client)
	b = u64(b, p.Seq)
	b = append(b, byte(p.Status))
	b = blob(b, []byte(p.Leader))
	var flags byte
	for i, f := range []bool{p.Result.Found, p.Result.OK, p.Result.Stale, p.Result.Invalid} {
		if f {
			flags |= 1 << i
		}
	}
	b = append(b, flags)
	return blob(b, p.Result.Value)
}

// DecodeResponse parses a response.
func DecodeResponse(b []byte) (Response, error) {
	r := &reader{b: b}
	var p Response
	p.Client = r.u64()
	p.Seq = r.u64()
	p.Status = Status(r.byte())
	p.Leader = string(r.blob())
	flags := r.byte()
	p.Result.Found = flags&1 != 0
	p.Result.OK = flags&2 != 0
	p.Result.Stale = flags&4 != 0
	p.Result.Invalid = flags&8 != 0
	p.Result.Value = r.blob()
	if r.err != nil || len(r.b) != 0 || flags > 15 || p.Status < StatusOK || p.Status > StatusBusy {
		return Response{}, ErrMalformed
	}
	return p, nil
}

// ---- helpers ----

func u64(b []byte, v uint64) []byte { return binary.BigEndian.AppendUint64(b, v) }

// blob writes a presence flag (0 nil, 1 present), a length and the bytes, so
// a nil slice (a Raft no-op entry) survives the trip and stays distinct from
// an empty one.
func blob(b, data []byte) []byte {
	if data == nil {
		return append(b, 0)
	}
	b = append(b, 1)
	b = binary.BigEndian.AppendUint32(b, uint32(len(data)))
	return append(b, data...)
}

func conf(b []byte, ids []raft.ID) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(ids)))
	for _, id := range ids {
		b = u64(b, uint64(id))
	}
	return b
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) fail() { r.err = ErrMalformed }

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.b) {
		r.fail()
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *reader) byte() byte {
	if p := r.take(1); p != nil {
		return p[0]
	}
	return 0
}

func (r *reader) u32() uint32 {
	if p := r.take(4); p != nil {
		return binary.BigEndian.Uint32(p)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if p := r.take(8); p != nil {
		return binary.BigEndian.Uint64(p)
	}
	return 0
}

// blob copies, so a decoded message does not alias the receive buffer.
func (r *reader) blob() []byte {
	switch r.byte() {
	case 0:
		return nil
	case 1:
		n := r.u32()
		if uint64(n) > uint64(len(r.b)) {
			r.fail()
			return nil
		}
		return append([]byte{}, r.take(int(n))...)
	}
	r.fail()
	return nil
}

func (r *reader) conf() []raft.ID {
	n := r.u32()
	if uint64(n)*8 > uint64(len(r.b)) {
		r.fail()
		return nil
	}
	if n == 0 {
		return nil
	}
	ids := make([]raft.ID, n)
	for i := range ids {
		ids[i] = raft.ID(r.u64())
	}
	return ids
}
