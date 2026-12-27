package sim

import (
	"container/heap"
	"fmt"

	"github.com/vincentwesley/raftkeep/check"
	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
)

// ---- nemesis: random faults during the workload ----

func (s *Sim) nemesis() {
	if s.stopIssuing {
		return
	}
	s.injectFault()
	s.after(s.cfg.FaultMinMs+s.rng.Int63n(s.cfg.FaultMaxMs-s.cfg.FaultMinMs+1), s.nemesis)
}

func (s *Sim) injectFault() {
	if s.cfg.Transfers && s.rng.Intn(4) == 0 {
		s.transferLeader()
		return
	}
	var up, down []raft.NodeID
	for _, id := range s.nodeIDs {
		if s.nodes[id].up {
			up = append(up, id)
		} else {
			down = append(down, id)
		}
	}
	switch p := s.rng.Intn(100); {
	case p < 22 && len(up) > 0:
		s.kill(up[s.rng.Intn(len(up))])
	case p < 44 && len(down) > 0:
		s.restart(down[s.rng.Intn(len(down))])
	case p < 62:
		s.randomPartition()
	case p < 74:
		if l := s.leader(); l != nil {
			s.isolate(l.id)
		} else {
			s.randomPartition()
		}
	case p < 84:
		s.heal()
	case p < 92:
		s.dropRate = []float64{0, 0, 0.02, 0.1, 0.25}[s.rng.Intn(5)]
		s.longTail = s.rng.Intn(3) == 0
	default:
		if s.cfg.Membership {
			s.changeMembership()
		} else {
			s.heal()
		}
	}
}

func (s *Sim) endpoints() []uint64 {
	var out []uint64
	for _, id := range s.nodeIDs {
		out = append(out, uint64(id))
	}
	return append(out, s.clientIDs...)
}

func (s *Sim) randomPartition() {
	g := map[uint64]int{}
	for _, ep := range s.endpoints() {
		g[ep] = s.rng.Intn(2)
	}
	s.setGroups(g)
}

func (s *Sim) isolate(id raft.NodeID) {
	g := map[uint64]int{}
	for _, ep := range s.endpoints() {
		g[ep] = 1
	}
	g[uint64(id)] = 0
	// A client or two stays with the isolated node, to tempt stale answers.
	for _, c := range s.clientIDs {
		if s.rng.Intn(4) == 0 {
			g[c] = 0
		}
	}
	s.setGroups(g)
}

func (s *Sim) setGroups(g map[uint64]int) {
	s.group = g
	s.stats.Partitions++
	if s.cfg.Track {
		sides := map[int][]raft.NodeID{}
		for _, id := range s.nodeIDs {
			sides[g[uint64(id)]] = append(sides[g[uint64(id)]], id)
		}
		s.narrate("network partitioned: %v | %v", sides[0], sides[1])
	}
}

func (s *Sim) heal() {
	if s.group != nil {
		s.stats.Heals++
		s.narrate("network healed")
	}
	s.group = nil
}

// transferLeader asks the leader to hand leadership to another voter.
func (s *Sim) transferLeader() {
	l := s.leader()
	if l == nil {
		return
	}
	var others []raft.NodeID
	for _, id := range l.srv.Node().Status().Config.Voters {
		if id != l.id {
			others = append(others, id)
		}
	}
	if len(others) == 0 {
		return
	}
	to := others[s.rng.Intn(len(others))]
	s.stats.Transfers++
	s.narrate("asking leader %d to hand leadership to node %d", l.id, to)
	_ = l.srv.TransferLeadership(to)
	s.flush(l)
}

// changeMembership adds a fresh node or removes a voter, keeping 3 to 5 voters.
func (s *Sim) changeMembership() {
	l := s.leader()
	if l == nil {
		return
	}
	voters := l.srv.Node().Status().Config.Voters
	add := len(voters) <= 3 || (len(voters) < 5 && s.rng.Intn(2) == 0)
	if add {
		id := s.nextID
		s.nextID++
		s.addNode(id, nil)
		s.narrate("node %d started; asking the leader to add it", id)
		l.srv.ProposeConfChange(raft.ConfChange{Op: raft.AddNode, Node: id}, func(kv.Result, error) {})
	} else {
		victim := voters[s.rng.Intn(len(voters))]
		s.narrate("asking the leader to remove node %d", victim)
		l.srv.ProposeConfChange(raft.ConfChange{Op: raft.RemoveNode, Node: victim}, func(kv.Result, error) {})
	}
	s.flush(l)
}

// ---- running ----

// Result summarizes a run.
type Result struct {
	Seed           int64
	KVOps          int
	LockOps        int
	Unknown        int
	KV             check.Result
	Locks          check.Result
	Violations     []string
	Stats          Stats
	VirtualMs      int64
	FinalVoters    []raft.NodeID
	ReplicasEqual  bool
	CompletedAfter int64 // ms after healing until every client finished
}

// OK reports whether every check passed.
func (r Result) OK() bool { return len(r.Violations) == 0 && r.KV.OK && r.Locks.OK }

// Summary is a one-line description.
func (r Result) Summary() string {
	status := "ok"
	if !r.OK() {
		status = "FAIL"
	}
	return fmt.Sprintf("seed %d: %s, %d kv ops + %d lock ops (%d unknown), %d kills, %d partitions, %d leaders, %d snapshots sent, %d conf changes, %d watch events",
		r.Seed, status, r.KVOps, r.LockOps, r.Unknown, r.Stats.Kills, r.Stats.Partitions, r.Stats.LeaderTerms,
		r.Stats.SnapshotsSent, r.Stats.ConfChanges, r.Stats.WatchEvents)
}

// Advance runs every event up to now+ms.
func (s *Sim) Advance(ms int64) {
	end := s.now + ms
	for s.q.Len() > 0 && s.q[0].at <= end {
		e := heap.Pop(&s.q).(*event)
		s.now = e.at
		e.fn()
	}
	s.now = end
}

// Run executes the configured workload, faults, healing and checks.
func Run(cfg Config) Result { return New(cfg).run() }

func (s *Sim) run() Result {
	cfg := s.cfg
	s.Advance(cfg.WorkloadMs)

	// Heal everything and let the workload drain.
	s.stopIssuing = true
	s.heal()
	s.dropRate, s.longTail = 0, false
	for _, id := range s.nodeIDs {
		s.restart(id)
	}
	s.narrate("workload over: network healed, every node restarted, waiting for clients to finish")
	healedAt := s.now
	deadline := s.now + cfg.SettleMs
	for s.now < deadline && s.anyBusy() {
		s.Advance(10)
	}
	completed := s.now - healedAt
	busy := s.anyBusy()
	for _, id := range s.clientIDs {
		s.clients[id].abandon()
	}
	if busy {
		s.violate("liveness: operations still pending %dms after the network healed and every node restarted", cfg.SettleMs)
	}
	// Let replicas converge, then compare them.
	equal := s.waitConverged(3000)
	if !equal {
		s.violate("replicas did not converge to the same state")
	}

	res := Result{
		Seed: cfg.Seed, KVOps: len(s.kvOps), LockOps: len(s.lockOps),
		Stats: s.stats, VirtualMs: s.now, ReplicasEqual: equal, CompletedAfter: completed,
	}
	for _, op := range s.kvOps {
		if op.Return == unknownReturn {
			res.Unknown++
		}
	}
	for _, op := range s.lockOps {
		if op.Return == unknownReturn {
			res.Unknown++
		}
	}
	res.KV = check.KV(s.kvOps)
	res.Locks = check.Locks(s.lockOps)
	if l := s.leader(); l != nil {
		res.FinalVoters = l.srv.Node().Status().Config.Voters
	}
	res.Violations = s.violations
	return res
}

func (s *Sim) anyBusy() bool {
	for _, id := range s.clientIDs {
		if s.clients[id].Busy() {
			return true
		}
	}
	return false
}

// waitConverged runs until every live voter has applied the leader's whole log
// and all of them hold identical state.
func (s *Sim) waitConverged(limitMs int64) bool {
	for waited := int64(0); waited <= limitMs; waited += 10 {
		if s.converged() {
			return true
		}
		s.Advance(10)
	}
	return false
}

func (s *Sim) converged() bool {
	l := s.leader()
	if l == nil {
		return false
	}
	st := l.srv.Node().Status()
	if st.Commit != st.LastIndex {
		return false
	}
	hash := l.srv.Store().Hash()
	for _, id := range st.Config.Voters {
		n := s.nodes[id]
		if n == nil || !n.up {
			return false
		}
		if n.srv.Node().Status().Applied != st.Commit || n.srv.Store().Hash() != hash {
			return false
		}
	}
	return true
}

// Determinism fingerprint: the history and final state, for replay tests.
func (s *Sim) fingerprint() string {
	h := fmt.Sprintf("%d|%d|%d", s.now, len(s.kvOps), len(s.lockOps))
	for _, op := range s.kvOps {
		h += fmt.Sprintf("|%v%v%d%d", op.Input, op.Output, op.Call, op.Return)
	}
	if l := s.leader(); l != nil {
		h += "|" + l.srv.Store().Hash()
	}
	return h
}

// RunNarrated runs like Run with tracking on and returns the narration too.
func RunNarrated(cfg Config) (Result, []Narration) {
	cfg.Track = true
	s := New(cfg)
	r := s.run()
	return r, s.narration
}
