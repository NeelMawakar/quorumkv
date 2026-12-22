package wal

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// File is a write-ahead log on disk.
type File struct {
	f      *os.File
	failed error // after any write or sync error the file is unsafe to use
}

// Open reads path (creating it if absent), discards a torn tail, and returns
// the log ready for appending along with the recovered state.
func Open(path string) (*File, raft.Durable, error) {
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, raft.Durable{}, err
	}
	d, valid, err := Recover(data)
	if err != nil {
		return nil, raft.Durable{}, fmt.Errorf("%s: %w", path, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, raft.Durable{}, err
	}
	if valid < len(Header) { // new, or crashed while creating
		valid = 0
		if _, err := f.WriteAt(Header, 0); err != nil {
			f.Close()
			return nil, raft.Durable{}, err
		}
		valid = len(Header)
	}
	if err := f.Truncate(int64(valid)); err != nil {
		f.Close()
		return nil, raft.Durable{}, err
	}
	if _, err := f.Seek(int64(valid), 0); err != nil {
		f.Close()
		return nil, raft.Durable{}, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, raft.Durable{}, err
	}
	// Make the file's existence durable too, or a power cut could lose it
	// together with every record we later acknowledge.
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		err = dir.Sync()
		dir.Close()
		if err != nil {
			f.Close()
			return nil, raft.Durable{}, err
		}
	} else {
		f.Close()
		return nil, raft.Durable{}, err
	}
	return &File{f: f}, d, nil
}

// Write appends the action (not yet durable until Sync). After any error the
// file refuses further use: a short write leaves a partial record that later
// appends would bury mid-file.
func (w *File) Write(a raft.Action) error {
	if w.failed != nil {
		return w.failed
	}
	b, err := Encode(a)
	if err != nil {
		return err // nothing was written; the file is still fine
	}
	if _, err := w.f.Write(b); err != nil {
		w.failed = fmt.Errorf("wal: write failed, file unusable until reopened: %w", err)
		return w.failed
	}
	return nil
}

// Sync makes everything written so far durable. A failed fsync is permanent:
// retrying could report success without the data being on disk.
func (w *File) Sync() error {
	if w.failed != nil {
		return w.failed
	}
	if err := w.f.Sync(); err != nil {
		w.failed = fmt.Errorf("wal: sync failed, file unusable until reopened: %w", err)
		return w.failed
	}
	return nil
}

// Close closes the file.
func (w *File) Close() error { return w.f.Close() }

// Compact atomically replaces the file's contents with the minimal image of d,
// which must be what the file currently recovers to. It writes a temporary
// file, syncs it, renames it over the log and syncs the directory, so a crash
// at any point leaves either the old complete file or the new one. The caller
// must have synced everything written so far. After an error the File is
// unusable and the log must be reopened.
func (w *File) Compact(path string, d raft.Durable) error {
	if w.failed != nil {
		return w.failed
	}
	fail := func(err error) error {
		w.failed = fmt.Errorf("wal: compaction failed, file unusable until reopened: %w", err)
		return w.failed
	}
	image, err := Image(d)
	if err != nil {
		return err // nothing was touched; the file is still fine
	}
	tmp := path + ".compact"
	nf, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fail(err)
	}
	if _, err := nf.Write(image); err != nil {
		nf.Close()
		return fail(err)
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		return fail(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		nf.Close()
		return fail(err)
	}
	dir, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = dir.Sync()
		dir.Close()
	}
	if err != nil {
		nf.Close()
		return fail(err)
	}
	w.f.Close()
	w.f = nf // positioned at its end, ready for appends
	return nil
}
