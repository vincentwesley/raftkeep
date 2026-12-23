package sim

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/vincentwesley/raftkeep/check"
	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
)

// This file is the interactive API behind the browser demo. The demo runs the
// same simulator, server, store and Raft code as the CI checks; the only
// differences are slower timings (so messages can be watched) and faults that
// you trigger yourself instead of the random nemesis.

// DemoResult is the answer to one request you sent from the demo.
type DemoResult struct {
	At      int64  `json:"at"`
	Request string `json:"request"`
	Result  string `json:"result"`
}

// Demo is an interactive simulated cluster.
type Demo struct {
	s     *Sim
	chaos bool
	you   *Client
}

// DemoConfig returns the slowed-down settings the demo uses.
func DemoConfig(seed int64, nodes int) Config {
	cfg := DefaultConfig(seed)
	cfg.Nodes = min(max(nodes, 1), 7)
	cfg.KVClients, cfg.LockClients, cfg.WatchClients, cfg.Keys = 2, 1, 1, 3
	cfg.MinDelayMs, cfg.MaxDelayMs = 25, 60
	cfg.ElectionTick, cfg.HeartbeatTick = 40, 10 // 400 to 800ms election timeout, 100ms heartbeats
	cfg.ClientTimeoutMs, cfg.ThinkMs = 600, 1500
	cfg.SnapshotEvery = 40
	cfg.Faults, cfg.Track = false, true
	cfg.FaultMinMs, cfg.FaultMaxMs = 1200, 3000
	return cfg
}

// NewDemo starts a demo cluster.
func NewDemo(seed int64, nodes int) *Demo {
	d := &Demo{s: New(DemoConfig(seed, nodes))}
	d.you = d.s.newClient()
	d.s.narrate("cluster of %d nodes started; no leader yet", d.s.cfg.Nodes)
	return d
}

// Step advances virtual time by ms milliseconds (at most 5 seconds per call).
func (d *Demo) Step(ms int64) { d.s.Advance(min(max(ms, 0), 5000)) }

// ---- the view ----

// DemoNode is one node as the page draws it.
type DemoNode struct {
	ID       uint64            `json:"id"`
	Up       bool              `json:"up"`
	Voter    bool              `json:"voter"`
	State    string            `json:"state"`
	Term     uint64            `json:"term"`
	Leader   uint64            `json:"leader"`
	Commit   uint64            `json:"commit"`
	Applied  uint64            `json:"applied"`
	Last     uint64            `json:"last"`
	Snap     uint64            `json:"snap"`
	Voters   []uint64          `json:"voters"`
	VotedFor uint64            `json:"votedFor"`
	Timer    float64           `json:"timer"` // share of the election timeout used up (followers and candidates)
	Side     int               `json:"side"`
	Log      []DemoEntry       `json:"log"`
	KV       []kv.KeyValue     `json:"kv"`
	Locks    []kv.Lock         `json:"locks"`
	Progress map[string]string `json:"progress,omitempty"`
}

// demoLogTail is how many of each node's newest log entries the page gets:
// enough for the side-by-side log view.
const demoLogTail = 16

// DemoEntry is one log entry, described.
type DemoEntry struct {
	Index uint64 `json:"i"`
	Term  uint64 `json:"t"`
	Text  string `json:"x"`
	Mine  bool   `json:"me,omitempty"` // a request you sent from the page
}

// DemoMsg is one message in flight.
type DemoMsg struct {
	ID        uint64 `json:"id"`
	From      uint64 `json:"from"`
	To        uint64 `json:"to"`
	Kind      string `json:"kind"`
	SentAt    int64  `json:"sent"`
	DeliverAt int64  `json:"due"`
	Dropped   bool   `json:"dropped"`
}

// DemoState is everything the page shows.
type DemoState struct {
	Now        int64        `json:"now"`
	Seed       int64        `json:"seed"`
	You        uint64       `json:"you"`
	Nodes      []DemoNode   `json:"nodes"`
	Messages   []DemoMsg    `json:"messages"`
	Partition  bool         `json:"partition"`
	YourSide   int          `json:"yourSide"`
	DropRate   float64      `json:"dropRate"`
	Chaos      bool         `json:"chaos"`
	Background bool         `json:"background"`
	Log        []Narration  `json:"log"`
	Results    []DemoResult `json:"results"`
	YouBusy    bool         `json:"youBusy"`
	KVOps      int          `json:"kvOps"`
	LockOps    int          `json:"lockOps"`
	Violations []string     `json:"violations"`
	Stats      Stats        `json:"stats"`
}

// State returns the current view.
func (d *Demo) State() DemoState {
	s := d.s
	st := DemoState{
		Now: s.now, Seed: s.cfg.Seed, You: d.you.id, Partition: s.group != nil, DropRate: s.dropRate, Chaos: d.chaos,
		Background: !s.bgPaused, YourSide: s.group[d.you.id], Results: d.lastResults(), YouBusy: d.you.Busy(),
		KVOps: len(s.kvOps), LockOps: len(s.lockOps), Violations: append([]string{}, s.violations...), Stats: s.stats,
		Nodes: []DemoNode{}, Messages: []DemoMsg{},
	}
	st.Log = append([]Narration{}, s.narration[max(0, len(s.narration)-60):]...)
	for _, id := range s.nodeIDs {
		n := s.nodes[id]
		dn := DemoNode{ID: uint64(id), Up: n.up, State: "down", Side: s.group[uint64(id)]}
		if n.up {
			node := n.srv.Node()
			ns := node.Status()
			dn.State, dn.Term, dn.Leader = ns.State.String(), ns.Term, uint64(ns.Lead)
			dn.Commit, dn.Applied, dn.Last, dn.Snap = ns.Commit, ns.Applied, ns.LastIndex, ns.SnapIndex
			for _, v := range ns.Config.Voters {
				dn.Voters = append(dn.Voters, uint64(v))
			}
			dn.Voter = ns.Config.Contains(id)
			dn.VotedFor = uint64(ns.VotedFor)
			if dn.Voter && ns.State != raft.Leader && ns.ElectionTimeout > 0 {
				dn.Timer = math.Round(min(1, float64(ns.ElectionElapsed)/float64(ns.ElectionTimeout))*100) / 100
			}
			for _, e := range node.LogTail(demoLogTail) {
				dn.Log = append(dn.Log, DemoEntry{Index: e.Index, Term: e.Term, Text: describeEntry(e), Mine: d.isMine(e)})
			}
			kvs := n.srv.Store().KVs()
			dn.KV = kvs[:min(len(kvs), 12)]
			dn.Locks = n.srv.Store().Locks()
			if ns.Progress != nil {
				dn.Progress = map[string]string{}
				for pid, pr := range ns.Progress {
					dn.Progress[fmt.Sprint(pid)] = fmt.Sprintf("match %d, next %d, %s", pr.Match, pr.Next, pr.State)
				}
			}
		}
		st.Nodes = append(st.Nodes, dn)
	}
	for _, e := range s.inflight {
		st.Messages = append(st.Messages, DemoMsg{ID: e.ID, From: e.From, To: e.To, Kind: e.Kind(),
			SentAt: e.SentAt, DeliverAt: e.DeliverAt, Dropped: e.Dropped})
	}
	sort.Slice(st.Messages, func(i, j int) bool { return st.Messages[i].ID < st.Messages[j].ID })
	return st
}

func (d *Demo) lastResults() []DemoResult {
	r := d.s.demoResults
	return append([]DemoResult{}, r[max(0, len(r)-12):]...)
}

// isMine reports whether a log entry is a request from your client.
func (d *Demo) isMine(e raft.Entry) bool {
	if e.Type != raft.EntryNormal {
		return false
	}
	var r kv.Request
	return json.Unmarshal(e.Data, &r) == nil && r.ClientID == d.you.id
}

func describeEntry(e raft.Entry) string {
	switch e.Type {
	case raft.EntryNoop:
		return "no-op (new leader)"
	case raft.EntryConfig:
		cc, err := raft.DecodeConfChange(e.Data)
		if err != nil {
			return "config"
		}
		if cc.Op == raft.AddNode {
			return fmt.Sprintf("add node %d", cc.Node)
		}
		return fmt.Sprintf("remove node %d", cc.Node)
	}
	var r kv.Request
	if json.Unmarshal(e.Data, &r) != nil {
		return "?"
	}
	return describeRequest(r)
}

func describeRequest(r kv.Request) string {
	switch r.Op {
	case kv.OpPut:
		if r.Lock != "" {
			return fmt.Sprintf("put %s=%s (fenced by %s token %d)", r.Key, r.Value, r.Lock, r.Token)
		}
		return fmt.Sprintf("put %s=%s", r.Key, r.Value)
	case kv.OpCAS:
		return fmt.Sprintf("cas %s %s→%s", r.Key, r.Expect, r.Value)
	case kv.OpGet, kv.OpDelete:
		return fmt.Sprintf("%s %s", r.Op, r.Key)
	case kv.OpLock, kv.OpUnlock:
		return fmt.Sprintf("%s %s by session %d", r.Op, r.Lock, r.Session)
	case kv.OpKeepAlive, kv.OpSessionClose, kv.OpExpire:
		return fmt.Sprintf("%s session %d", r.Op, r.Session)
	}
	return string(r.Op)
}

// ---- actions ----

// Action is one thing the page asks the demo to do.
type Action struct {
	Do    string  `json:"do"`
	Node  uint64  `json:"node,omitempty"`
	Key   string  `json:"key,omitempty"`
	Value string  `json:"value,omitempty"`
	Old   string  `json:"old,omitempty"`
	Rate  float64 `json:"rate,omitempty"`
	On    bool    `json:"on,omitempty"`
}

// Act performs an action and returns a short message for the page.
func (d *Demo) Act(a Action) (string, error) {
	s := d.s
	id := raft.NodeID(a.Node)
	switch a.Do {
	case "kill":
		if n := s.nodes[id]; n == nil || !n.up {
			return "", fmt.Errorf("node %d is not running", id)
		}
		s.kill(id)
		return fmt.Sprintf("node %d crashed", id), nil
	case "restart":
		if n := s.nodes[id]; n == nil || n.up {
			return "", fmt.Errorf("node %d is not down", id)
		}
		s.restart(id)
		return fmt.Sprintf("node %d restarted", id), nil
	case "move": // move a node (or 0 for you, the client) to the other side of a partition
		ep := uint64(id)
		if a.Node == 0 {
			ep = d.you.id
		} else if s.nodes[id] == nil {
			return "", fmt.Errorf("no node %d", id)
		}
		g := map[uint64]int{}
		for k, v := range s.group {
			g[k] = v
		}
		g[ep] = 1 - g[ep]
		if allSame(g) {
			s.heal()
		} else {
			s.setGroups(g)
		}
		return "moved", nil
	case "kill-leader":
		l := s.leader()
		if l == nil {
			return "", fmt.Errorf("there is no leader right now")
		}
		s.kill(l.id)
		return fmt.Sprintf("leader %d crashed", l.id), nil
	case "restart-all":
		n := 0
		for _, nid := range s.nodeIDs {
			if !s.nodes[nid].up {
				s.restart(nid)
				n++
			}
		}
		if n == 0 {
			return "", fmt.Errorf("every node is already running")
		}
		return fmt.Sprintf("%d node(s) restarted", n), nil
	case "split-leader": // the leader and as many others as still leaves it short of a majority
		l := s.leader()
		if l == nil {
			return "", fmt.Errorf("there is no leader right now")
		}
		small := (len(s.nodeIDs) - 1) / 2
		g := map[uint64]int{uint64(l.id): 1}
		for _, nid := range s.nodeIDs {
			if len(g) >= small {
				break
			}
			if nid != l.id {
				g[uint64(nid)] = 1
			}
		}
		s.setGroups(g)
		return fmt.Sprintf("network split: leader %d is on the small side", l.id), nil
	case "isolate-leader":
		l := s.leader()
		if l == nil {
			return "", fmt.Errorf("there is no leader right now")
		}
		g := map[uint64]int{uint64(l.id): 1}
		s.setGroups(g)
		return fmt.Sprintf("node %d cut off from everyone", l.id), nil
	case "heal":
		s.heal()
		return "network healed", nil
	case "drop":
		s.dropRate = min(max(a.Rate, 0), 0.9)
		s.narrate("message loss set to %d%%", int(s.dropRate*100+0.5))
		return "ok", nil
	case "chaos":
		if a.On && !d.chaos {
			s.narrate("random faults on")
			d.chaos = true
			d.chaosLoop()
		} else if !a.On && d.chaos {
			d.chaos = false
			s.narrate("random faults off")
		}
		return "ok", nil
	case "background": // pause or resume the background clients
		if !a.On && !s.bgPaused {
			s.bgPaused = true
			s.narrate("background clients paused: only your requests (and new leaders' no-ops) reach the log")
		} else if a.On && s.bgPaused {
			s.bgPaused = false
			for _, f := range s.parked {
				s.after(1+s.rng.Int63n(50), f)
			}
			s.parked = nil
			s.narrate("background clients resumed")
		}
		return "ok", nil
	case "add-node":
		l := s.leader()
		if l == nil {
			return "", fmt.Errorf("membership changes go through the leader, and there is none right now")
		}
		if len(s.nodeIDs) >= 9 {
			return "", fmt.Errorf("the demo stops at 9 nodes")
		}
		nid := s.nextID
		s.nextID++
		s.addNode(nid, nil)
		s.narrate("node %d started empty; asking the leader to add it", nid)
		d.confChange(l, raft.ConfChange{Op: raft.AddNode, Node: nid})
		return fmt.Sprintf("adding node %d", nid), nil
	case "remove-node":
		l := s.leader()
		if l == nil {
			return "", fmt.Errorf("membership changes go through the leader, and there is none right now")
		}
		s.narrate("asking the leader to remove node %d", id)
		d.confChange(l, raft.ConfChange{Op: raft.RemoveNode, Node: id})
		return fmt.Sprintf("removing node %d", id), nil
	case "put", "get", "delete", "cas":
		return d.request(a)
	}
	return "", fmt.Errorf("unknown action %q", a.Do)
}

func allSame(g map[uint64]int) bool {
	for _, v := range g {
		if v != 0 {
			return false
		}
	}
	return true
}

func (d *Demo) confChange(l *simNode, cc raft.ConfChange) {
	s := d.s
	l.srv.ProposeConfChange(cc, func(_ kv.Result, err error) {
		if err != nil {
			s.narrate("membership change refused: %v", err)
		}
	})
	s.flush(l)
}

func (d *Demo) chaosLoop() {
	if !d.chaos {
		return
	}
	d.s.injectFault()
	d.s.after(d.s.cfg.FaultMinMs+d.s.rng.Int63n(d.s.cfg.FaultMaxMs-d.s.cfg.FaultMinMs+1), d.chaosLoop)
}

func (d *Demo) request(a Action) (string, error) {
	s := d.s
	if d.you.Busy() {
		return "", fmt.Errorf("your last request has not been answered yet")
	}
	if a.Key == "" || len(a.Key) > 64 || len(a.Value) > 64 || len(a.Old) > 64 {
		return "", fmt.Errorf("keys and values are 1 to 64 characters here")
	}
	in := check.KVInput{Op: a.Do, Key: a.Key}
	r := kv.Request{Key: a.Key}
	switch a.Do {
	case "put":
		in.Value, r.Op, r.Value = a.Value, kv.OpPut, a.Value
	case "get":
		r.Op = kv.OpGet
	case "delete":
		r.Op = kv.OpDelete
	case "cas":
		in.Expect, in.Value = a.Old, a.Value
		r.Op, r.Expect, r.Value = kv.OpCAS, a.Old, a.Value
	}
	desc := describeRequest(r)
	idx := len(s.kvOps)
	s.kvOps = append(s.kvOps, porcupine.Operation{ClientId: int(d.you.id), Input: in, Call: s.tickClock()})
	s.narrate("you sent: %s", desc)
	d.you.do(r, func(res kv.Result, ok bool) {
		op := &s.kvOps[idx]
		if !ok {
			op.Output, op.Return = check.KVOutput{Unknown: true}, unknownReturn
			return
		}
		op.Output = check.KVOutput{Value: res.Value, Found: res.Found, OK: res.OK}
		op.Return = s.tickClock()
		var text string
		switch {
		case res.Err != "":
			text = "error: " + res.Err
		case a.Do == "get" && !res.Found:
			text = "not found"
		case a.Do == "get":
			text = fmt.Sprintf("%q (revision %d)", res.Value, res.Rev)
		case a.Do == "cas" && !res.OK && !res.Found:
			text = "not swapped: the key does not exist"
		case a.Do == "cas" && !res.OK:
			text = "not swapped: the value was not " + fmt.Sprintf("%q", a.Old)
		case a.Do == "delete" && !res.OK:
			text = "not found, nothing deleted"
		default:
			text = fmt.Sprintf("done at revision %d", res.Rev)
		}
		s.demoResults = append(s.demoResults, DemoResult{At: s.now, Request: desc, Result: text})
		s.narrate("answer to %s: %s", desc, text)
	})
	return "sent", nil
}

// ---- checking ----

// DemoCheck is the result of checking everything that has happened so far.
type DemoCheck struct {
	OK         bool     `json:"ok"`
	KVOps      int      `json:"kvOps"`
	LockOps    int      `json:"lockOps"`
	Pending    int      `json:"pending"`
	KV         string   `json:"kv"`
	Locks      string   `json:"locks"`
	Violations []string `json:"violations"`
	Millis     int64    `json:"ms"`
}

// Check runs the linearizability checkers over the history so far. Operations
// still waiting for an answer count as "may or may not have happened".
func (d *Demo) Check() DemoCheck {
	start := time.Now()
	s := d.s
	pending := 0
	snap := func(ops []porcupine.Operation, unknown interface{}) []porcupine.Operation {
		out := make([]porcupine.Operation, len(ops))
		copy(out, ops)
		for i := range out {
			if out[i].Output == nil {
				out[i].Output, out[i].Return = unknown, unknownReturn
				pending++
			}
		}
		return out
	}
	kvr := check.KVWithin(snap(s.kvOps, check.KVOutput{Unknown: true}), 10*time.Second)
	lr := check.LocksWithin(snap(s.lockOps, check.LockOutput{Unknown: true}), 10*time.Second)
	c := DemoCheck{OK: kvr.OK && lr.OK && len(s.violations) == 0, KVOps: len(s.kvOps), LockOps: len(s.lockOps),
		Pending: pending, Violations: append([]string{}, s.violations...), Millis: time.Since(start).Milliseconds()}
	c.KV, c.Locks = verdict(kvr), verdict(lr)
	s.narrate("checked %d key-value and %d lock operations: %s", c.KVOps, c.LockOps, map[bool]string{true: "linearizable", false: "PROBLEM FOUND"}[c.OK])
	return c
}

func verdict(r check.Result) string {
	if r.OK {
		return "linearizable"
	}
	return strings.TrimSpace(r.Detail)
}
