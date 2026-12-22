package sim

import (
	"fmt"

	"github.com/anishathalye/porcupine"
	"github.com/vincentwesley/raftkeep/check"
	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
	"github.com/vincentwesley/raftkeep/server"
)

// unknownReturn marks operations whose outcome was never learned.
const unknownReturn = int64(1) << 62

// Client sends one request at a time and retries it (same ClientID and Seq,
// so the server's deduplication keeps it exactly-once) until it gets an answer.
type Client struct {
	s      *Sim
	id     uint64
	seq    uint64
	leader raft.NodeID
	cur    *call
	gen    uint64
}

type call struct {
	req  kv.Request
	done func(res kv.Result, ok bool)
}

func (s *Sim) newClient() *Client {
	c := &Client{s: s, id: clientBase + uint64(len(s.clientIDs))}
	s.clients[c.id] = c
	s.clientIDs = append(s.clientIDs, c.id)
	return c
}

// Busy reports whether a request is outstanding.
func (c *Client) Busy() bool { return c.cur != nil }

func (c *Client) do(req kv.Request, done func(kv.Result, bool)) {
	c.seq++
	req.ClientID, req.Seq = c.id, c.seq
	c.cur = &call{req: req, done: done}
	c.attempt()
}

func (c *Client) pickNode() raft.NodeID {
	if c.leader != raft.None {
		return c.leader
	}
	ids := c.s.nodeIDs
	return ids[c.s.rng.Intn(len(ids))]
}

func (c *Client) attempt() {
	if c.cur == nil {
		return
	}
	to := c.pickNode()
	c.s.send(&Envelope{From: c.id, To: uint64(to), Req: &ClientReq{Req: c.cur.req}})
	c.gen++
	gen := c.gen
	c.s.after(c.s.cfg.ClientTimeoutMs, func() {
		if c.cur != nil && c.gen == gen {
			c.leader = raft.None
			c.attempt()
		}
	})
}

func (c *Client) retry(delay int64) {
	c.gen++
	gen := c.gen
	c.s.after(delay, func() {
		if c.cur != nil && c.gen == gen {
			c.attempt()
		}
	})
}

func (c *Client) onResp(r *ClientResp) {
	if c.cur == nil || r.Seq != c.cur.req.Seq {
		return // an answer to an earlier attempt we already settled
	}
	switch r.Err {
	case "":
		call := c.cur
		c.cur = nil
		c.gen++
		call.done(r.Result, true)
	case "not leader":
		c.leader = r.Leader
		c.retry(2 + c.s.rng.Int63n(8))
	default:
		c.leader = raft.None
		c.retry(5 + c.s.rng.Int63n(10))
	}
}

// abandon gives up on the outstanding request (the run is ending).
func (c *Client) abandon() {
	if c.cur != nil {
		call := c.cur
		c.cur = nil
		c.gen++
		call.done(kv.Result{}, false)
	}
}

// ---- key-value workload ----

func (s *Sim) kvClientNext(c *Client) {
	if s.stopIssuing {
		return
	}
	if s.bgPaused {
		s.parked = append(s.parked, func() { s.kvClientNext(c) })
		return
	}
	key := fmt.Sprintf("k%d", s.rng.Intn(max(1, s.cfg.Keys)))
	in := check.KVInput{Key: key}
	r := kv.Request{Key: key}
	switch p := s.rng.Intn(100); {
	case p < 40:
		in.Op, r.Op = "get", kv.OpGet
	case p < 75:
		in.Op, r.Op = "put", kv.OpPut
		in.Value = fmt.Sprintf("%d.%d", c.id, c.seq+1)
		r.Value = in.Value
	case p < 90:
		in.Op, r.Op = "cas", kv.OpCAS
		in.Expect = s.someValue(key)
		in.Value = fmt.Sprintf("%d.%d", c.id, c.seq+1)
		r.Expect, r.Value = in.Expect, in.Value
	default:
		in.Op, r.Op = "delete", kv.OpDelete
	}
	idx := len(s.kvOps)
	s.kvOps = append(s.kvOps, porcupine.Operation{ClientId: int(c.id), Input: in, Call: s.tickClock()})
	c.do(r, func(res kv.Result, ok bool) {
		op := &s.kvOps[idx]
		if !ok {
			op.Output, op.Return = check.KVOutput{Unknown: true}, unknownReturn
			return
		}
		op.Output = check.KVOutput{Value: res.Value, Found: res.Found, OK: res.OK}
		op.Return = s.tickClock()
		if res.Found && res.Value != "" {
			s.remember(key, res.Value)
		}
		if in.Op == "put" || (in.Op == "cas" && res.OK) {
			s.remember(key, in.Value)
		}
		s.after(s.think(25), func() { s.kvClientNext(c) })
	})
}

// think returns a client's pause before its next operation.
func (s *Sim) think(def int64) int64 {
	if s.cfg.ThinkMs > 0 {
		return s.cfg.ThinkMs/2 + s.rng.Int63n(s.cfg.ThinkMs)
	}
	return s.rng.Int63n(def)
}

func (s *Sim) remember(key, v string) {
	vals := append(s.recentVals[key], v)
	if len(vals) > 4 {
		vals = vals[len(vals)-4:]
	}
	s.recentVals[key] = vals
}

func (s *Sim) someValue(key string) string {
	vals := s.recentVals[key]
	if len(vals) == 0 || s.rng.Intn(5) == 0 {
		return "none"
	}
	return vals[s.rng.Intn(len(vals))]
}

// ---- lock and session workload ----
// Each lock client holds a session kept alive by a second client (like a
// keepalive stream). Now and then it "pauses" its keepalives long enough for
// the session to expire, as a stalled process would, and keeps using its old
// fencing token: the store must reject those writes.

type lockClient struct {
	op, ka   *Client
	name     string
	session  uint64
	token    uint64
	paused   bool
	kaActive bool
}

const lockSessionTTL = 400

func (s *Sim) lockClientNext(lc *lockClient) {
	if s.stopIssuing {
		return
	}
	if s.bgPaused {
		s.parked = append(s.parked, func() { s.lockClientNext(lc) })
		return
	}
	next := func() { s.after(5+s.think(40), func() { s.lockClientNext(lc) }) }
	if lc.session == 0 {
		lc.op.do(kv.Request{Op: kv.OpSessionNew, TTL: lockSessionTTL}, func(res kv.Result, ok bool) {
			if ok && res.Err == "" {
				lc.session, lc.token = res.Session, 0
				s.startKeepAlive(lc)
			}
			next()
		})
		return
	}
	if s.rng.Intn(12) == 0 && !lc.paused {
		lc.paused = true
		s.after(lockSessionTTL*2+s.rng.Int63n(300), func() { lc.paused = false })
	}
	switch {
	case lc.token == 0:
		lc.name = fmt.Sprintf("lock%d", s.rng.Intn(2))
		s.lockOp(lc, check.LockInput{Op: "acquire", Lock: lc.name, Session: lc.session},
			kv.Request{Op: kv.OpLock, Lock: lc.name, Session: lc.session}, next)
	case s.rng.Intn(4) == 0:
		s.lockOp(lc, check.LockInput{Op: "release", Lock: lc.name, Session: lc.session, Token: lc.token},
			kv.Request{Op: kv.OpUnlock, Lock: lc.name, Session: lc.session, Token: lc.token}, next)
	default:
		s.lockOp(lc, check.LockInput{Op: "fenced-put", Lock: lc.name, Session: lc.session, Token: lc.token},
			kv.Request{Op: kv.OpPut, Key: "fenced/" + lc.name, Value: fmt.Sprintf("%d.%d", lc.op.id, lc.op.seq+1), Lock: lc.name, Token: lc.token}, next)
	}
}

func (s *Sim) lockOp(lc *lockClient, in check.LockInput, r kv.Request, next func()) {
	idx := len(s.lockOps)
	s.lockOps = append(s.lockOps, porcupine.Operation{ClientId: int(lc.op.id), Input: in, Call: s.tickClock()})
	lc.op.do(r, func(res kv.Result, ok bool) {
		op := &s.lockOps[idx]
		if !ok {
			op.Output, op.Return = check.LockOutput{Unknown: true}, unknownReturn
			return
		}
		op.Return = s.tickClock()
		out := check.LockOutput{OK: res.OK, Token: res.Token, Holder: res.Holder}
		if in.Op == "fenced-put" {
			out.OK = res.Err == ""
		}
		switch res.Err {
		case kv.ErrNoSession:
			out.Err = true
			lc.session, lc.token = 0, 0
		case kv.ErrFenced, kv.ErrNotHolder:
			lc.token = 0 // our grant is gone (session expired or lock released)
		}
		op.Output = out
		switch {
		case in.Op == "acquire" && res.OK:
			lc.token = res.Token
		case in.Op == "release" && res.OK:
			lc.token = 0
		}
		next()
	})
}

func (s *Sim) startKeepAlive(lc *lockClient) {
	if lc.kaActive {
		return
	}
	lc.kaActive = true
	var loop func()
	loop = func() {
		if s.stopIssuing || lc.session == 0 {
			lc.kaActive = false
			return
		}
		if lc.paused || s.bgPaused || lc.ka.Busy() {
			s.after(lockSessionTTL/4, loop)
			return
		}
		sess := lc.session
		lc.ka.do(kv.Request{Op: kv.OpKeepAlive, Session: sess}, func(res kv.Result, ok bool) {
			if ok && res.Err == kv.ErrNoSession && lc.session == sess {
				lc.session, lc.token = 0, 0
			}
		})
		s.after(lockSessionTTL/4, loop)
	}
	s.after(lockSessionTTL/4, loop)
}

// ---- watches ----
// A watch client streams every event under a prefix from one node. The stream
// breaks when that node dies or the network separates them; the client then
// reconnects to another node from the revision after the last one it saw.
// The checker verifies no event is missed, duplicated, reordered or altered.

type watchClient struct {
	s       *Sim
	id      uint64
	prefix  string
	node    raft.NodeID
	watchID int
	expect  uint64 // next revision the client has not yet accounted for
	got     int
}

func (w *watchClient) connect() {
	s := w.s
	if s.stopIssuing && s.now > s.cfg.WorkloadMs+s.cfg.SettleMs {
		return
	}
	ids := s.nodeIDs
	id := ids[s.rng.Intn(len(ids))]
	n := s.nodes[id]
	if n == nil || !n.up || !s.reachable(w.id, uint64(id)) {
		s.after(50, w.connect)
		return
	}
	wt := &server.Watcher{Key: w.prefix, Prefix: true, NextRev: w.expect}
	wt.Notify = func(ev kv.Event) { w.onEvent(id, ev) }
	wt.Closed = func(error) {
		w.node = raft.None
		s.after(50, w.connect)
	}
	w.node = id // replayed events arrive during Watch
	wid, err := n.srv.Watch(wt)
	if err != nil {
		w.node = raft.None
	}
	if err == kv.ErrCompacted {
		// Too far behind: resync from the current revision (as etcd clients do).
		s.stats.WatchResyncs++
		w.expect = n.srv.Store().Rev() + 1
		s.after(10, w.connect)
		return
	}
	if err != nil {
		s.after(50, w.connect)
		return
	}
	w.node, w.watchID = id, wid
}

func (w *watchClient) broken() {
	w.node = raft.None
	w.s.after(50, w.connect)
}

func (w *watchClient) onEvent(from raft.NodeID, ev kv.Event) {
	s := w.s
	if w.node != from {
		return
	}
	if !s.reachable(w.id, uint64(from)) {
		if n := s.nodes[from]; n != nil && n.up {
			n.srv.CancelWatch(w.watchID)
		}
		w.broken()
		return
	}
	if ev.Rev < w.expect {
		s.violate("watch: event at rev %d delivered again or out of order (expected >= %d)", ev.Rev, w.expect)
		return
	}
	for r := w.expect; r < ev.Rev; r++ {
		if c, ok := s.canonical[r]; ok && len(c.Key) >= len(w.prefix) && c.Key[:len(w.prefix)] == w.prefix {
			s.violate("watch: missed event at rev %d (%s %s) before rev %d", r, c.Type, c.Key, ev.Rev)
		}
	}
	if c, ok := s.canonical[ev.Rev]; !ok || c != ev {
		s.violate("watch: event %+v does not match the committed history", ev)
	}
	w.expect = ev.Rev + 1
	w.got++
	s.stats.WatchEvents++
}
