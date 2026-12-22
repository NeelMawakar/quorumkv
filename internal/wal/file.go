package wal

import (
	"fmt"
	"os"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// File is a write-ahead log on disk.
type File struct {
	f *os.File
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
	return &File{f: f}, d, nil
}

// Write appends the action (not yet durable until Sync).
func (w *File) Write(a raft.Action) error {
	b, err := Encode(a)
	if err != nil {
		return err
	}
	_, err = w.f.Write(b)
	return err
}

// Sync makes everything written so far durable.
func (w *File) Sync() error { return w.f.Sync() }

// Close closes the file.
func (w *File) Close() error { return w.f.Close() }
