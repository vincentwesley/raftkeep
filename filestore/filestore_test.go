package filestore

import (
	"testing"

	"github.com/vincentwesley/raftkeep/raft"
)

func TestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ents := []raft.Entry{{Term: 1, Index: 6, Data: []byte("x")}}
	if err := s.SaveSnapshot(raft.HardState{Term: 3, VotedFor: 2},
		raft.Snapshot{Index: 5, Term: 1, Config: raft.NewConfig(1, 2, 3), Data: []byte("state")}, ents); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(raft.HardState{Term: 4, VotedFor: 1}, append(ents, raft.Entry{Term: 4, Index: 7})); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ps, _ := s2.Load()
	if ps.Hard.Term != 4 || ps.Hard.VotedFor != 1 || len(ps.Entries) != 2 || ps.Snapshot == nil ||
		string(ps.Snapshot.Data) != "state" || len(ps.Snapshot.Config.Voters) != 3 {
		t.Fatalf("reloaded %+v", ps)
	}
}
