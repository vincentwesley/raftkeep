package server

import (
	"math/rand"
	"testing"

	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
)

// cluster is a tiny lossless, in-order harness for driving Servers by hand.
type cluster struct {
	srvs map[raft.NodeID]*Server
	ids  []raft.NodeID
}

func newCluster(t *testing.T, ids ...raft.NodeID) *cluster {
	t.Helper()
	c := &cluster{srvs: map[raft.NodeID]*Server{}, ids: ids}
	for _, id := range ids {
		s, err := New(Options{ID: id, Peers: ids, Storage: raft.NewMemoryStorage(), Rand: rand.New(rand.NewSource(int64(id)))})
		if err != nil {
			t.Fatal(err)
		}
		c.srvs[id] = s
	}
	return c
}

// deliver passes messages around until none are left.
func (c *cluster) deliver() {
	for {
		var msgs []raft.Message
		for _, id := range c.ids {
			msgs = append(msgs, c.srvs[id].Messages()...)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if s := c.srvs[m.To]; s != nil {
				s.Step(m)
			}
		}
	}
}

func (c *cluster) tick() {
	for _, id := range c.ids {
		c.srvs[id].Tick()
	}
	c.deliver()
}

func (c *cluster) leader(t *testing.T) *Server {
	t.Helper()
	for i := 0; i < 500; i++ {
		for _, id := range c.ids {
			if s := c.srvs[id]; s.Node().IsLeader() && s.Node().Status().Commit > 0 {
				return s
			}
		}
		c.tick()
	}
	t.Fatal("no leader elected")
	return nil
}

// A leader that is asked to remove itself steps down in the same step that
// commits the change. The change did commit, so the caller must hear success,
// not "leadership changed before the request committed; retry" (retrying it
// would then fail, because the node is already gone).
func TestRemovingTheLeaderReportsSuccess(t *testing.T) {
	c := newCluster(t, 1, 2, 3)
	ld := c.leader(t)
	self := ld.Node().ID()

	// One client write in flight in the same batch: it commits too.
	var putErr error
	putDone := false
	ld.Submit(kv.Request{ClientID: 7, Seq: 1, Op: kv.OpPut, Key: "k", Value: "v"}, func(_ kv.Result, err error) {
		putErr, putDone = err, true
	})
	var ccErr error
	ccDone := false
	ld.ProposeConfChange(raft.ConfChange{Op: raft.RemoveNode, Node: self}, func(_ kv.Result, err error) {
		ccErr, ccDone = err, true
	})
	c.deliver()

	if !ccDone {
		t.Fatal("membership change got no reply")
	}
	if ccErr != nil {
		t.Fatalf("removing the leader: got %v, want success (the change committed)", ccErr)
	}
	if !putDone || putErr != nil {
		t.Fatalf("put committed alongside the removal: done=%v err=%v, want success", putDone, putErr)
	}
	if ld.Node().IsLeader() {
		t.Fatal("removed leader is still leading")
	}
	if ld.Node().Status().Config.Contains(self) {
		t.Fatal("leader is still a voter after the change")
	}
}
