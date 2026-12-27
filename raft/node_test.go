package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// network is a tiny in-memory test cluster with full control over delivery.
type network struct {
	t       *testing.T
	nodes   map[NodeID]*Node
	stores  map[NodeID]*MemoryStorage
	drop    func(m Message) bool
	applied map[NodeID][]Entry
}

func newNetwork(t *testing.T, ids ...NodeID) *network {
	nw := &network{t: t, nodes: map[NodeID]*Node{}, stores: map[NodeID]*MemoryStorage{}, applied: map[NodeID][]Entry{}}
	for _, id := range ids {
		nw.stores[id] = NewMemoryStorage()
		nw.start(id, ids)
	}
	return nw
}

func (nw *network) start(id NodeID, peers []NodeID) {
	n, err := NewNode(Options{ID: id, Peers: peers, Storage: nw.stores[id], ElectionTick: 10, HeartbeatTick: 2,
		Rand: rand.New(rand.NewSource(int64(id)))})
	if err != nil {
		nw.t.Fatal(err)
	}
	nw.nodes[id] = n
}

// settle delivers messages until none are left.
func (nw *network) settle() {
	for i := 0; i < 10000; i++ {
		var msgs []Message
		for _, id := range nw.ids() {
			rd := nw.nodes[id].Ready()
			if rd.Snapshot != nil {
				nw.applied[id] = nil
			}
			nw.applied[id] = append(nw.applied[id], rd.Committed...)
			msgs = append(msgs, rd.Messages...)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if nw.drop != nil && nw.drop(m) {
				continue
			}
			if to := nw.nodes[m.To]; to != nil {
				to.Step(m)
			}
		}
	}
	nw.t.Fatal("network did not settle")
}

func (nw *network) ids() []NodeID {
	var ids []NodeID
	for id := range nw.nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (nw *network) tick(n int) {
	for i := 0; i < n; i++ {
		for _, id := range nw.ids() {
			nw.nodes[id].Tick()
		}
		nw.settle()
	}
}

func (nw *network) leader() *Node {
	var l *Node
	for _, id := range nw.ids() {
		if nw.nodes[id].IsLeader() {
			if l != nil && l.Term() == nw.nodes[id].Term() {
				nw.t.Fatalf("two leaders in term %d", l.Term())
			}
			if l == nil || nw.nodes[id].Term() > l.Term() {
				l = nw.nodes[id]
			}
		}
	}
	return l
}

func (nw *network) elect() *Node {
	for i := 0; i < 100; i++ {
		nw.tick(1)
		if l := nw.leader(); l != nil {
			return l
		}
	}
	nw.t.Fatal("no leader elected")
	return nil
}

func normalData(entries []Entry) []string {
	var out []string
	for _, e := range entries {
		if e.Type == EntryNormal {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func TestSingleNodeCommits(t *testing.T) {
	nw := newNetwork(t, 1)
	l := nw.elect()
	if _, _, err := l.Propose([]byte("a")); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	if got := normalData(nw.applied[1]); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("applied %v", got)
	}
}

func TestReplicationAndElectionSafety(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	for i := 0; i < 10; i++ {
		if _, _, err := l.Propose([]byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	nw.tick(5)
	want := normalData(nw.applied[l.ID()])
	if len(want) != 10 {
		t.Fatalf("leader applied %v", want)
	}
	for _, id := range nw.ids() {
		if got := normalData(nw.applied[id]); !slices.Equal(got, want) {
			t.Fatalf("node %d applied %v, want %v", id, got, want)
		}
	}
	if _, _, err := nw.nodes[otherThan(l.ID(), 1, 2, 3)].Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("follower accepted a proposal: %v", err)
	}
}

func otherThan(id NodeID, ids ...NodeID) NodeID {
	for _, x := range ids {
		if x != id {
			return x
		}
	}
	return None
}

// A leader must not commit an entry from an earlier term just because a
// majority stores it (Raft paper, figure 8): it waits for an entry of its own term.
func TestNoCommitByCountingOldTerms(t *testing.T) {
	st := NewMemoryStorage()
	// Log: index 1-3 bootstrap config (term 0), 4 = term 1 (committed earlier), 5 = term 2 (old leader's).
	boot := bootstrapEntries(1, 2, 3, 4, 5)
	ents := append(boot, Entry{Term: 1, Index: 6, Data: []byte("t1")}, Entry{Term: 2, Index: 7, Data: []byte("t2")})
	if err := st.Save(HardState{Term: 3}, ents); err != nil {
		t.Fatal(err)
	}
	n, err := NewNode(Options{ID: 1, Storage: st, ElectionTick: 10, HeartbeatTick: 2, Rand: rand.New(rand.NewSource(1)), DisablePreVote: true})
	if err != nil {
		t.Fatal(err)
	}
	for !n.IsLeader() && n.state != Candidate {
		n.Tick()
	}
	term := n.Term()
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: term})
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: term})
	if !n.IsLeader() {
		t.Fatal("expected leadership")
	}
	n.Ready()
	// Followers 2 and 3 report they hold index 7 (term 2) but not the new no-op.
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: term, MatchIndex: 7})
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: term, MatchIndex: 7})
	if n.commit >= 7 {
		t.Fatalf("committed index 7 from term 2 by counting replicas (commit=%d)", n.commit)
	}
	// Once a majority stores the leader's own no-op, everything before it commits.
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: term, MatchIndex: 8})
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: term, MatchIndex: 8})
	if n.commit != 8 {
		t.Fatalf("commit = %d, want 8", n.commit)
	}
}

func bootstrapEntries(ids ...NodeID) []Entry {
	var out []Entry
	for i, id := range ids {
		out = append(out, Entry{Index: uint64(i + 1), Type: EntryConfig, Data: EncodeConfChange(ConfChange{Op: AddNode, Node: id})})
	}
	return out
}

func TestPartitionedFollowerDoesNotDisruptWithPreVote(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	term := l.Term()
	iso := otherThan(l.ID(), 1, 2, 3)
	nw.drop = func(m Message) bool { return m.From == iso || m.To == iso }
	nw.tick(100) // the isolated node keeps timing out but only pre-votes
	if got := nw.nodes[iso].Term(); got != term {
		t.Fatalf("isolated node bumped its term to %d (pre-vote should prevent it)", got)
	}
	nw.drop = nil
	nw.tick(10)
	if l2 := nw.leader(); l2 == nil || l2.Term() != term {
		t.Fatalf("leadership was disrupted after healing")
	}
}

func TestRestartKeepsTermVoteAndLog(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	l.Propose([]byte("durable"))
	nw.tick(3)
	before := nw.nodes[2].Status()
	nw.start(2, nil) // restart node 2 from its storage
	after := nw.nodes[2].Status()
	if after.Term != before.Term || after.VotedFor != before.VotedFor || after.LastIndex != before.LastIndex {
		t.Fatalf("restart lost state: before %+v after %+v", before, after)
	}
	if !slices.Equal(after.Config.Voters, []NodeID{1, 2, 3}) {
		t.Fatalf("config after restart: %v", after.Config.Voters)
	}
}

func TestSnapshotCatchesUpLaggingFollower(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	lag := otherThan(l.ID(), 1, 2, 3)
	nw.drop = func(m Message) bool { return m.To == lag || m.From == lag }
	for i := 0; i < 20; i++ {
		l.Propose([]byte(fmt.Sprint(i)))
	}
	nw.tick(3)
	if err := l.Compact(l.applied, []byte("state")); err != nil {
		t.Fatal(err)
	}
	if l.LogSize() != 0 {
		t.Fatalf("log not compacted: %d", l.LogSize())
	}
	nw.drop = nil
	gotSnap := false
	for i := 0; i < 20 && !gotSnap; i++ {
		for _, id := range nw.ids() {
			nw.nodes[id].Tick()
		}
		for _, id := range nw.ids() {
			rd := nw.nodes[id].Ready()
			if id == lag && rd.Snapshot != nil {
				gotSnap = string(rd.Snapshot.Data) == "state"
			}
			for _, m := range rd.Messages {
				nw.nodes[m.To].Step(m)
			}
		}
	}
	if !gotSnap {
		t.Fatal("lagging follower never installed the snapshot")
	}
	nw.tick(5)
	if s := nw.nodes[lag].Status(); s.Applied != l.Status().Commit {
		t.Fatalf("follower applied %d, leader commit %d", s.Applied, l.Status().Commit)
	}
}

func TestMembershipAddAndRemoveLeader(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	nw.tick(2)
	nw.stores[4] = NewMemoryStorage()
	nw.start(4, nil)
	if _, _, err := l.ProposeConfChange(ConfChange{Op: AddNode, Node: 4}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.ProposeConfChange(ConfChange{Op: AddNode, Node: 5}); err != ErrConfChangeBusy {
		t.Fatalf("second concurrent change: %v", err)
	}
	nw.tick(5)
	if v := nw.nodes[4].Status().Config.Voters; !slices.Equal(v, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("new node config %v", v)
	}
	// Remove the leader itself: it must commit the change, then step down.
	old := l.ID()
	if _, _, err := l.ProposeConfChange(ConfChange{Op: RemoveNode, Node: old}); err != nil {
		t.Fatal(err)
	}
	nw.tick(5)
	if l.IsLeader() {
		t.Fatal("removed leader is still leading")
	}
	nl := nw.elect()
	if nl.ID() == old {
		t.Fatal("removed node became leader again")
	}
	if v := nl.Status().Config.Voters; slices.Contains(v, old) || len(v) != 3 {
		t.Fatalf("config after removal %v", v)
	}
	nl.Propose([]byte("after"))
	nw.tick(3)
	if got := normalData(nw.applied[4]); !slices.Contains(got, "after") {
		t.Fatalf("new member did not apply later entries: %v", got)
	}
}

func TestConfChangeEncoding(t *testing.T) {
	cc := ConfChange{Op: RemoveNode, Node: 42, Context: []byte("addr")}
	got, err := DecodeConfChange(EncodeConfChange(cc))
	if err != nil || got.Op != cc.Op || got.Node != cc.Node || string(got.Context) != "addr" {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	if _, err := DecodeConfChange([]byte{9}); err == nil {
		t.Fatal("expected error for malformed input")
	}
}

// TestStatusReportsElectionTimer: the demo draws each follower's countdown to
// an election from Status, so it must count up with ticks, reset when the
// leader is heard, and stay within the randomized timeout.
func TestStatusReportsElectionTimer(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	var f *Node
	for _, id := range nw.ids() {
		if id != l.ID() {
			f = nw.nodes[id]
			break
		}
	}
	st := f.Status()
	if st.ElectionTimeout < 10 || st.ElectionTimeout >= 20 {
		t.Fatalf("follower timeout %d ticks, want 10 to 19", st.ElectionTimeout)
	}
	before := st.ElectionElapsed
	f.Tick()
	if got := f.Status().ElectionElapsed; got != before+1 {
		t.Fatalf("elapsed %d after a tick, want %d", got, before+1)
	}
	nw.tick(2) // the leader's heartbeat resets the follower's timer
	if got := f.Status().ElectionElapsed; got > 2 {
		t.Fatalf("elapsed %d after hearing the leader, want at most 2", got)
	}
	if ls := l.Status(); ls.ElectionTimeout != 10 || ls.ElectionElapsed >= 10 {
		t.Fatalf("leader timer %d/%d, want the check-quorum interval of 10", ls.ElectionElapsed, ls.ElectionTimeout)
	}
}

func TestTransferLeadership(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	if _, _, err := l.Propose([]byte("a")); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	var to NodeID
	for _, id := range nw.ids() {
		if id != l.ID() {
			to = id
			break
		}
	}
	oldTerm := l.Term()
	if err := l.TransferLeadership(to); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	nl := nw.leader()
	if nl == nil || nl.ID() != to {
		t.Fatalf("leader after transfer = %v, want %d", nl, to)
	}
	if nl.Term() != oldTerm+1 {
		t.Fatalf("term %d, want %d", nl.Term(), oldTerm+1)
	}
	if _, _, err := nl.Propose([]byte("b")); err != nil {
		t.Fatal(err)
	}
	nw.settle()
	for _, id := range nw.ids() {
		if got := normalData(nw.applied[id]); !slices.Equal(got, []string{"a", "b"}) {
			t.Fatalf("node %d applied %v", id, got)
		}
	}
}

func TestTransferCatchesUpTargetFirst(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	var lag NodeID
	for _, id := range nw.ids() {
		if id != l.ID() {
			lag = id
			break
		}
	}
	// The target misses three entries.
	nw.drop = func(m Message) bool { return m.To == lag }
	for _, d := range []string{"a", "b", "c"} {
		if _, _, err := l.Propose([]byte(d)); err != nil {
			t.Fatal(err)
		}
	}
	nw.settle()
	nw.drop = nil
	if err := l.TransferLeadership(lag); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.Propose([]byte("x")); err != ErrTransferring {
		t.Fatalf("propose during transfer: %v, want ErrTransferring", err)
	}
	nw.settle()
	if nl := nw.leader(); nl == nil || nl.ID() != lag {
		t.Fatalf("leader after transfer = %v, want %d", nl, lag)
	}
	if got := normalData(nw.applied[lag]); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("new leader applied %v", got)
	}
}

func TestTransferGivesUpAfterElectionTimeout(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	var to NodeID
	for _, id := range nw.ids() {
		if id != l.ID() {
			to = id
			break
		}
	}
	// The target is cut off, so the transfer can not finish.
	nw.drop = func(m Message) bool { return m.To == to || m.From == to }
	if err := l.TransferLeadership(to); err != nil {
		t.Fatal(err)
	}
	if l.Status().LeadTransferee != to {
		t.Fatal("transfer not recorded")
	}
	nw.tick(10)
	if !l.IsLeader() {
		t.Fatal("leader stepped down")
	}
	if l.Status().LeadTransferee != None {
		t.Fatal("transfer not given up")
	}
	if _, _, err := l.Propose([]byte("ok")); err != nil {
		t.Fatalf("propose after the transfer gave up: %v", err)
	}
}

func TestTransferErrors(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	if err := l.TransferLeadership(9); err != ErrTransferTarget {
		t.Fatalf("transfer to a non-member: %v", err)
	}
	if err := l.TransferLeadership(l.ID()); err != nil {
		t.Fatalf("transfer to self: %v", err)
	}
	for _, id := range nw.ids() {
		if f := nw.nodes[id]; !f.IsLeader() {
			if err := f.TransferLeadership(l.ID()); err != ErrNotLeader {
				t.Fatalf("follower transfer: %v", err)
			}
		}
	}
}

// A follower that did not hear from the leader in this term ignores a
// MsgTimeoutNow from someone else.
func TestTimeoutNowOnlyFromLeader(t *testing.T) {
	nw := newNetwork(t, 1, 2, 3)
	l := nw.elect()
	for _, id := range nw.ids() {
		if f := nw.nodes[id]; id != l.ID() {
			other := NodeID(1)
			for other == id || other == l.ID() {
				other++
			}
			f.Step(Message{Type: MsgTimeoutNow, From: other, To: id, Term: f.Term()})
			if f.Status().State != Follower {
				t.Fatalf("node %d campaigned on a TimeoutNow from %d", id, other)
			}
			return
		}
	}
}
