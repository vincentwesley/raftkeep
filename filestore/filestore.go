// Package filestore is a crash-safe raft.Storage on the local disk.
//
// Every write replaces one file atomically: the state is written to a
// temporary file, flushed to disk (fsync), renamed over the old file, and the
// directory is flushed too. A crash leaves either the old or the new state,
// never a mix. The whole state is rewritten on every write, which is simple
// and safe but only suits small data sets (the log is kept short by snapshots).
package filestore

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/vincentwesley/raftkeep/raft"
)

const fileName = "raft-state.gob"

// Store keeps a node's Raft state in one directory.
type Store struct {
	mu    sync.Mutex
	dir   string
	state raft.PersistedState
}

type onDisk struct {
	Version  int
	State    raft.PersistedState
	HasSnap  bool
	Snapshot raft.Snapshot
}

// Open loads (or creates) the store in dir.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &Store{dir: dir}
	b, err := os.ReadFile(filepath.Join(dir, fileName))
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var d onDisk
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&d); err != nil {
		return nil, fmt.Errorf("filestore: %s is corrupt: %w", fileName, err)
	}
	if d.Version != 1 {
		return nil, fmt.Errorf("filestore: unsupported version %d", d.Version)
	}
	s.state = d.State
	if d.HasSnap {
		snap := d.Snapshot
		s.state.Snapshot = &snap
	}
	return s, nil
}

// Load implements raft.Storage.
func (s *Store) Load() (raft.PersistedState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, nil
}

// Save implements raft.Storage.
func (s *Store) Save(hs raft.HardState, entries []raft.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.state
	next.Hard, next.Entries = hs, entries
	return s.write(next)
}

// SaveSnapshot implements raft.Storage.
func (s *Store) SaveSnapshot(hs raft.HardState, snap raft.Snapshot, entries []raft.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.state
	next.Hard, next.Entries, next.Snapshot = hs, entries, &snap
	return s.write(next)
}

func (s *Store) write(next raft.PersistedState) error {
	d := onDisk{Version: 1, State: next}
	if next.Snapshot != nil {
		d.HasSnap, d.Snapshot = true, *next.Snapshot
		d.State.Snapshot = nil
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(d); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, fileName+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(s.dir, fileName)); err != nil {
		return err
	}
	syncDir(s.dir)
	s.state = next
	return nil
}

// syncDir flushes the directory entry after a rename. Windows cannot open a
// directory for syncing; there the rename itself is the best available.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}
