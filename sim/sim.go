// Package sim runs a Raftkeep cluster inside one process on a simulated
// network, deterministically: one seeded random source decides every message
// delay, drop, fault and client choice, so a seed always replays the same run.
//
// It is both the fault-injection test harness (random node kills, restarts,
// network partitions, message loss and reordering, membership changes, with
// histories checked for linearizability by Porcupine) and the engine behind the
// browser demo.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand"
	"slices"

	"github.com/anishathalye/porcupine"
	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
	"github.com/vincentwesley/raftkeep/server"
)

// Config describes one simulated run.
type Config struct {
	Seed  int64
	Nodes int // initial voters, IDs 1..Nodes

	KVClients    int // clients running the key-value workload
	LockClients  int // clients running the lock/session workload
	WatchClients int // clients that watch every key-value key
	Keys         int // size of the key space for the key-value workload

	WorkloadMs int64 // how long clients issue new operations (and faults run)
	SettleMs   int64 // after healing, how long operations may take to finish

	TickMs        int64
	ElectionTick  int
	HeartbeatTick int
	SnapshotEvery uint64

	MinDelayMs, MaxDelayMs int64
	ClientTimeoutMs        int64

	ThinkMs int64 // pause between a client's operations (0: a short random pause)

	Faults     bool // random kills, restarts, partitions, loss and delay spikes
	Membership bool // random add/remove of voters (needs Faults)
	Transfers  bool // random leadership transfers (needs Faults)
	Duplicate  bool // the network delivers about one message in 20 twice
	FaultMinMs int64
	FaultMaxMs int64

	// Track keeps in-flight messages and a narration log (for the demo).
	Track bool
}

// DefaultConfig is the configuration CI runs for each seed.
func DefaultConfig(seed int64) Config {
	return Config{
		Seed: seed, Nodes: 3,
		KVClients: 4, LockClients: 3, WatchClients: 1, Keys: 4,
		WorkloadMs: 5000, SettleMs: 8000,
		TickMs: 10, ElectionTick: 15, HeartbeatTick: 3, SnapshotEvery: 48,
		MinDelayMs: 1, MaxDelayMs: 12, ClientTimeoutMs: 120,
		Faults: true, FaultMinMs: 150, FaultMaxMs: 600,
	}
}

// Endpoint IDs: nodes use their raft.NodeID (small numbers), clients start here.
const clientBase = 1000

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int)       { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x interface{}) { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() interface{} {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// ClientReq is a client request on the wire.
type ClientReq struct {
	Req kv.Request
}

// ClientResp is a server's answer on the wire.
type ClientResp struct {
	Seq    uint64
	Result kv.Result
	Err    string
	Leader raft.NodeID
}

// Envelope is one message in flight.
type Envelope struct {
	ID        uint64
	From, To  uint64
	Raft      *raft.Message
	Req       *ClientReq
	Resp      *ClientResp
	SentAt    int64
	DeliverAt int64
	Dropped   bool
}

// Kind names the message for display.
func (e *Envelope) Kind() string {
	switch {
	case e.Raft != nil:
		if e.Raft.Type == raft.MsgApp && len(e.Raft.Entries) == 0 {
			return "Heartbeat"
		}
		return e.Raft.Type.String()
	case e.Req != nil:
		return "Request"
	}
	return "Response"
}

type simNode struct {
	id          raft.NodeID
	storage     *raft.MemoryStorage
	srv         *server.Server
	up          bool
	incarnation int
}

// Sim is one simulated cluster.
type Sim struct {
	cfg     Config
	rng     *rand.Rand
	now     int64
	seq     uint64
	q       eventQueue
	nodes   map[raft.NodeID]*simNode
	nodeIDs []raft.NodeID // every node ever created, in order
	nextID  raft.NodeID

	clients   map[uint64]*Client
	clientIDs []uint64
	watchers  []*watchClient

	group       map[uint64]int // endpoint -> partition side; nil means fully connected
	dropRate    float64
	longTail    bool
	stopIssuing bool
	// The demo's "background clients" switch. While bgPaused, each workload
	// client parks its next step in parked instead of running it; resuming
	// runs each parked step once, so no client ever runs two loops. The CI
	// suites never set it.
	bgPaused bool
	parked   []func()

	clock       int64 // logical time for histories
	kvOps       []porcupine.Operation
	lockOps     []porcupine.Operation
	pendingKV   map[*Client]int
	recentVals  map[string][]string
	leaders     map[uint64]raft.NodeID
	applied     map[uint64]string
	canonical   map[uint64]kv.Event
	maxRev      uint64
	violations  []string
	stats       Stats
	inflight    map[uint64]*Envelope
	narration   []Narration
	lastRole    map[raft.NodeID]string
	demoClient  *Client
	msgSeq      uint64
	demoResults []DemoResult
}

// Stats counts what happened in a run.
type Stats struct {
	Kills, Restarts, Partitions, Heals, ConfChanges int
	LeaderTerms                                     int
	SnapshotsSent                                   int
	MessagesSent, MessagesDropped                   int
	WatchEvents, WatchResyncs                       int
	Transfers, Duplicated                           int
}

// Narration is one line of the demo's event log.
type Narration struct {
	At   int64  `json:"at"`
	Text string `json:"text"`
}

// New builds a cluster and its workload; nothing runs until Run or Advance.
func New(cfg Config) *Sim {
	s := &Sim{
		cfg: cfg, rng: rand.New(rand.NewSource(cfg.Seed)),
		nodes: map[raft.NodeID]*simNode{}, clients: map[uint64]*Client{},
		pendingKV: map[*Client]int{}, recentVals: map[string][]string{},
		leaders: map[uint64]raft.NodeID{}, applied: map[uint64]string{}, canonical: map[uint64]kv.Event{},
		inflight: map[uint64]*Envelope{}, lastRole: map[raft.NodeID]string{},
	}
	var peers []raft.NodeID
	for i := 1; i <= cfg.Nodes; i++ {
		peers = append(peers, raft.NodeID(i))
	}
	s.nextID = raft.NodeID(cfg.Nodes + 1)
	for _, id := range peers {
		s.addNode(id, peers)
	}
	for i := 0; i < cfg.KVClients; i++ {
		c := s.newClient()
		s.after(50+s.rng.Int63n(100), func() { s.kvClientNext(c) })
	}
	for i := 0; i < cfg.LockClients; i++ {
		lc := &lockClient{op: s.newClient(), ka: s.newClient()}
		s.after(80+s.rng.Int63n(100), func() { s.lockClientNext(lc) })
	}
	for i := 0; i < cfg.WatchClients; i++ {
		w := &watchClient{s: s, id: s.newClient().id, prefix: "k", expect: 1}
		s.watchers = append(s.watchers, w)
		s.after(30, w.connect)
	}
	if cfg.Faults {
		s.after(cfg.FaultMinMs+s.rng.Int63n(cfg.FaultMaxMs-cfg.FaultMinMs+1), s.nemesis)
	}
	return s
}

func (s *Sim) after(d int64, fn func()) {
	s.seq++
	heap.Push(&s.q, &event{at: s.now + d, seq: s.seq, fn: fn})
}

func (s *Sim) narrate(format string, args ...interface{}) {
	if !s.cfg.Track {
		return
	}
	s.narration = append(s.narration, Narration{At: s.now, Text: fmt.Sprintf(format, args...)})
	if len(s.narration) > 200 {
		s.narration = slices.Clone(s.narration[len(s.narration)-200:])
	}
}

// ---- nodes ----

func (s *Sim) addNode(id raft.NodeID, peers []raft.NodeID) *simNode {
	n := &simNode{id: id, storage: raft.NewMemoryStorage()}
	s.nodes[id] = n
	s.nodeIDs = append(s.nodeIDs, id)
	s.start(n, peers)
	return n
}

func (s *Sim) start(n *simNode, peers []raft.NodeID) {
	id := n.id
	srv, err := server.New(server.Options{
		ID: id, Peers: peers, Storage: n.storage, Rand: rand.New(rand.NewSource(s.rng.Int63())),
		ElectionTick: s.cfg.ElectionTick, HeartbeatTick: s.cfg.HeartbeatTick,
		TickMs: s.cfg.TickMs, SnapshotEvery: s.cfg.SnapshotEvery,
		OnApply: func(e raft.Entry, res kv.Result, evs []kv.Event) { s.onApply(id, e, evs) },
	})
	if err != nil {
		s.violate("node %d failed to start: %v", id, err)
		return
	}
	n.srv, n.up = srv, true
	n.incarnation++
	inc := n.incarnation
	s.after(1+s.rng.Int63n(s.cfg.TickMs), func() { s.tick(n, inc) })
}

func (s *Sim) tick(n *simNode, inc int) {
	if !n.up || n.incarnation != inc {
		return
	}
	n.srv.Tick()
	s.flush(n)
	s.after(s.cfg.TickMs, func() { s.tick(n, inc) })
}

// flush sends what a node produced and checks election safety.
func (s *Sim) flush(n *simNode) {
	for _, m := range n.srv.Messages() {
		if m.Type == raft.MsgSnap {
			s.stats.SnapshotsSent++
		}
		s.send(&Envelope{From: uint64(n.id), To: uint64(m.To), Raft: &m})
	}
	node := n.srv.Node()
	role := node.Status().State.String()
	if node.IsLeader() {
		t := node.Term()
		if other, ok := s.leaders[t]; !ok {
			s.leaders[t] = n.id
			s.stats.LeaderTerms++
		} else if other != n.id {
			s.violate("election safety: nodes %d and %d both led term %d", other, n.id, t)
		}
	}
	if s.cfg.Track && s.lastRole[n.id] != role {
		if role == "leader" {
			s.narrate("node %d became leader for term %d", n.id, node.Term())
		}
		s.lastRole[n.id] = role
	}
}

func (s *Sim) kill(id raft.NodeID) {
	n := s.nodes[id]
	if n == nil || !n.up {
		return
	}
	n.up, n.srv = false, nil
	s.stats.Kills++
	s.narrate("node %d crashed (its disk survives)", id)
	for _, w := range s.watchers {
		if w.node == id {
			w.broken()
		}
	}
}

func (s *Sim) restart(id raft.NodeID) {
	n := s.nodes[id]
	if n == nil || n.up {
		return
	}
	s.stats.Restarts++
	s.narrate("node %d restarted from its disk", id)
	s.start(n, nil)
}

// ---- network ----

func (s *Sim) reachable(a, b uint64) bool {
	if s.group == nil {
		return true
	}
	return s.group[a] == s.group[b]
}

func (s *Sim) send(e *Envelope) {
	s.msgSeq++
	e.ID = s.msgSeq
	e.SentAt = s.now
	s.stats.MessagesSent++
	delay := s.cfg.MinDelayMs + s.rng.Int63n(s.cfg.MaxDelayMs-s.cfg.MinDelayMs+1)
	if s.longTail && s.rng.Intn(10) == 0 {
		delay += s.rng.Int63n(20 * s.cfg.MaxDelayMs)
	}
	e.DeliverAt = s.now + delay
	if !s.reachable(e.From, e.To) || (s.dropRate > 0 && s.rng.Float64() < s.dropRate) {
		e.Dropped = true
		s.stats.MessagesDropped++
		if !s.cfg.Track {
			return
		}
	}
	if s.cfg.Track {
		s.inflight[e.ID] = e
	}
	s.after(delay, func() { s.deliver(e) })
	if s.cfg.Duplicate && !e.Dropped && s.rng.Intn(20) == 0 {
		// The same message again, later: Raft and the client protocol must
		// both shrug off duplicates.
		s.stats.Duplicated++
		dup := *e
		again := delay + s.rng.Int63n(4*s.cfg.MaxDelayMs+1)
		s.after(again, func() { s.deliver(&dup) })
	}
}

func (s *Sim) deliver(e *Envelope) {
	delete(s.inflight, e.ID)
	if e.Dropped {
		return
	}
	if !s.reachable(e.From, e.To) {
		s.stats.MessagesDropped++
		return
	}
	if e.To >= clientBase {
		if c := s.clients[e.To]; c != nil && e.Resp != nil {
			c.onResp(e.Resp)
		}
		return
	}
	n := s.nodes[raft.NodeID(e.To)]
	if n == nil || !n.up {
		return
	}
	switch {
	case e.Raft != nil:
		n.srv.Step(*e.Raft)
	case e.Req != nil:
		from, seq := e.From, e.Req.Req.Seq
		inc := n.incarnation
		n.srv.Submit(e.Req.Req, func(res kv.Result, err error) {
			if !n.up || n.incarnation != inc {
				return
			}
			resp := &ClientResp{Seq: seq, Result: res}
			if err != nil {
				resp.Err = err.Error()
				var nl server.NotLeaderError
				if asNotLeader(err, &nl) {
					resp.Err, resp.Leader = "not leader", nl.Leader
				}
			}
			s.send(&Envelope{From: uint64(n.id), To: from, Resp: resp})
		})
	}
	s.flush(n)
}

// ---- invariants ----

func (s *Sim) violate(format string, args ...interface{}) {
	msg := fmt.Sprintf("t=%dms: ", s.now) + fmt.Sprintf(format, args...)
	s.violations = append(s.violations, msg)
	s.narrate("VIOLATION: %s", msg)
}

func digest(e raft.Entry) string {
	h := fnv.New64a()
	h.Write(e.Data)
	return fmt.Sprintf("%d/%d/%x", e.Term, e.Type, h.Sum64())
}

// onApply checks state machine safety (every replica applies the same entry at
// each index) and records the canonical event history for the watch checks.
func (s *Sim) onApply(id raft.NodeID, e raft.Entry, evs []kv.Event) {
	d := digest(e)
	if prev, ok := s.applied[e.Index]; ok {
		if prev != d {
			s.violate("state machine safety: node %d applied %s at index %d, another node applied %s", id, d, e.Index, prev)
		}
	} else {
		s.applied[e.Index] = d
		if e.Type == raft.EntryConfig && e.Term > 0 { // term 0: bootstrap membership
			s.stats.ConfChanges++
			if cc, err := raft.DecodeConfChange(e.Data); err == nil {
				verb := "joined"
				if cc.Op == raft.RemoveNode {
					verb = "left"
				}
				s.narrate("membership change committed: node %d %s", cc.Node, verb)
			}
		}
	}
	for _, ev := range evs {
		if prev, ok := s.canonical[ev.Rev]; ok {
			if prev != ev {
				s.violate("node %d produced event %+v at rev %d, another node produced %+v", id, ev, ev.Rev, prev)
			}
		} else {
			s.canonical[ev.Rev] = ev
			s.maxRev = max(s.maxRev, ev.Rev)
		}
	}
}

func (s *Sim) leader() *simNode {
	var best *simNode
	for _, id := range s.nodeIDs {
		n := s.nodes[id]
		if n.up && n.srv.Node().IsLeader() && (best == nil || n.srv.Node().Term() > best.srv.Node().Term()) {
			best = n
		}
	}
	return best
}

func (s *Sim) tickClock() int64 {
	s.clock++
	return s.clock
}

func asNotLeader(err error, target *server.NotLeaderError) bool {
	nl, ok := err.(server.NotLeaderError)
	if ok {
		*target = nl
	}
	return ok
}
