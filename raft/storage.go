package raft

import (
	"slices"
	"sync"
)

// PersistedState is what a node wrote to stable storage.
type PersistedState struct {
	Hard     HardState
	Snapshot *Snapshot // nil if no snapshot was ever taken
	Entries  []Entry   // the log after the snapshot, in index order
}

// Storage is the node's stable storage. A call must not return until the data
// is durable: the node relies on it before it votes or acknowledges entries.
// The node never mutates slices it passes in after the call returns, and never
// mutates what Load returns.
type Storage interface {
	Load() (PersistedState, error)
	// Save persists the hard state and the whole log after the snapshot.
	Save(hs HardState, entries []Entry) error
	// SaveSnapshot persists a new snapshot together with the hard state and log.
	SaveSnapshot(hs HardState, snap Snapshot, entries []Entry) error
}

// MemoryStorage keeps state in memory. In the simulator it outlives Node
// instances, which models a disk that survives process crashes.
type MemoryStorage struct {
	mu    sync.Mutex
	state PersistedState
	// Writes counts Save and SaveSnapshot calls (for tests and the demo).
	Writes int
}

// NewMemoryStorage returns empty storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// Load implements Storage.
func (s *MemoryStorage) Load() (PersistedState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.state
	out.Entries = slices.Clone(s.state.Entries)
	if s.state.Snapshot != nil {
		snap := *s.state.Snapshot
		snap.Config = snap.Config.Clone()
		out.Snapshot = &snap
	}
	return out, nil
}

// Save implements Storage.
func (s *MemoryStorage) Save(hs HardState, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Hard = hs
	s.state.Entries = slices.Clone(entries)
	s.Writes++
	return nil
}

// SaveSnapshot implements Storage.
func (s *MemoryStorage) SaveSnapshot(hs HardState, snap Snapshot, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Hard = hs
	snap.Config = snap.Config.Clone()
	s.state.Snapshot = &snap
	s.state.Entries = slices.Clone(entries)
	s.Writes++
	return nil
}
