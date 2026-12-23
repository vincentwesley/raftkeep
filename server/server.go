// Package server joins a raft.Node to the kv state machine. It answers client
// requests once their entry is applied, expires sessions on the leader's clock,
// streams watch events, and compacts the log with snapshots.
//
// Like raft.Node, a Server is single-threaded and deterministic: the caller
// feeds it ticks, messages and requests and delivers the messages it returns.
// The simulator and the real network binary both drive it this way.
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"

	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
)

// Errors passed to reply callbacks. Clients should retry ErrNotLeader and
// ErrRetry with the same ClientID and Seq; deduplication makes that safe.
var (
	ErrNotLeader = errors.New("not the leader")
	ErrRetry     = errors.New("leadership changed before the request committed; retry")
	ErrBad       = errors.New("bad request")
)

// NotLeaderError carries the known leader, if any.
type NotLeaderError struct{ Leader raft.NodeID }

func (e NotLeaderError) Error() string {
	return fmt.Sprintf("not the leader (leader hint: %d)", e.Leader)
}
func (e NotLeaderError) Unwrap() error { return ErrNotLeader }

// Options configures a Server.
type Options struct {
	ID            raft.NodeID
	Peers         []raft.NodeID
	Storage       raft.Storage
	Rand          *rand.Rand
	ElectionTick  int
	HeartbeatTick int
	// TickMs is how much wall (or virtual) time one Tick represents, used for
	// session TTLs. Default 10.
	TickMs int64
	// SnapshotEvery compacts the log after this many applied entries. Default 256.
	SnapshotEvery uint64
	// OnApply, if set, observes every applied entry (used by the simulator's checkers).
	OnApply func(e raft.Entry, res kv.Result, evs []kv.Event)
	// OnConfChange, if set, observes every applied membership change.
	OnConfChange func(cc raft.ConfChange)
}

// Reply receives the result of a request exactly once.
type Reply func(kv.Result, error)

type pending struct {
	term  uint64
	reply Reply
}

// Watcher receives events for a key or a key prefix.
type Watcher struct {
	ID      int
	Key     string
	Prefix  bool
	NextRev uint64
	Notify  func(kv.Event)
	// Closed is called once if the watch ends on the server's side (history
	// compacted past the watcher's position, or the server stopped).
	Closed func(error)
}

func (w *Watcher) matches(key string) bool {
	if w.Prefix {
		return strings.HasPrefix(key, w.Key)
	}
	return key == w.Key
}

// Server is one replica.
type Server struct {
	node          *raft.Node
	store         *kv.Store
	opts          Options
	now           int64
	pending       map[uint64]pending
	pendingConf   map[uint64]pending
	lastTerm      uint64
	wasLeader     bool
	deadlines     map[uint64]int64
	expiring      map[uint64]bool
	watchers      map[int]*Watcher
	nextWatchID   int
	out           []raft.Message
	snapshotEvery uint64
	lastSnapIndex uint64
}

// New starts a replica from its storage.
func New(opts Options) (*Server, error) {
	if opts.TickMs <= 0 {
		opts.TickMs = 10
	}
	if opts.SnapshotEvery == 0 {
		opts.SnapshotEvery = 256
	}
	node, err := raft.NewNode(raft.Options{
		ID: opts.ID, Peers: opts.Peers, Storage: opts.Storage, Rand: opts.Rand,
		ElectionTick: opts.ElectionTick, HeartbeatTick: opts.HeartbeatTick,
	})
	if err != nil {
		return nil, err
	}
	s := &Server{
		node: node, store: kv.New(), opts: opts,
		pending: map[uint64]pending{}, pendingConf: map[uint64]pending{},
		deadlines: map[uint64]int64{}, expiring: map[uint64]bool{},
		watchers: map[int]*Watcher{}, snapshotEvery: opts.SnapshotEvery,
	}
	if snap := node.Snapshot(); snap.Data != nil {
		if err := s.store.Restore(snap.Data); err != nil {
			return nil, err
		}
		s.lastSnapIndex = snap.Index
	}
	return s, nil
}

// Node exposes the Raft node (read-only use: status and tests).
func (s *Server) Node() *raft.Node { return s.node }

// Store exposes the state machine (read-only use: status and tests).
func (s *Server) Store() *kv.Store { return s.store }

// Now is the server's clock in ms (ticks times TickMs).
func (s *Server) Now() int64 { return s.now }

// Tick advances the clock by one tick.
func (s *Server) Tick() {
	s.now += s.opts.TickMs
	s.node.Tick()
	s.process()
	s.expireSessions()
}

// Step delivers a Raft message.
func (s *Server) Step(m raft.Message) {
	s.node.Step(m)
	s.process()
}

// Messages drains the Raft messages to send.
func (s *Server) Messages() []raft.Message {
	out := s.out
	s.out = nil
	return out
}

// Submit proposes a client request. reply is called once, possibly during this
// call (for example with NotLeaderError).
func (s *Server) Submit(req kv.Request, reply Reply) {
	if req.Op == kv.OpExpire || req.ClientID == 0 || req.Seq == 0 {
		reply(kv.Result{}, ErrBad)
		return
	}
	data, err := json.Marshal(req)
	if err != nil {
		reply(kv.Result{}, ErrBad)
		return
	}
	idx, term, err := s.node.Propose(data)
	if errors.Is(err, raft.ErrTransferring) {
		// Leadership is being handed over: ask the client to try again
		// shortly (it will find the new leader).
		reply(kv.Result{}, ErrRetry)
		return
	}
	if err != nil {
		reply(kv.Result{}, NotLeaderError{Leader: s.node.Leader()})
		return
	}
	s.pending[idx] = pending{term: term, reply: reply}
	s.process()
}

// TransferLeadership asks this node, if it leads, to hand leadership to voter
// to (see raft.Node.TransferLeadership). The new leader is known once it has
// been elected; the call itself returns at once.
func (s *Server) TransferLeadership(to raft.NodeID) error {
	err := s.node.TransferLeadership(to)
	if errors.Is(err, raft.ErrNotLeader) {
		err = NotLeaderError{Leader: s.node.Leader()}
	}
	s.process()
	return err
}

// ProposeConfChange starts a membership change; reply gets an empty result
// once it is applied.
func (s *Server) ProposeConfChange(cc raft.ConfChange, reply Reply) {
	idx, term, err := s.node.ProposeConfChange(cc)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			err = NotLeaderError{Leader: s.node.Leader()}
		}
		reply(kv.Result{}, err)
		return
	}
	s.pendingConf[idx] = pending{term: term, reply: reply}
	s.process()
}

// Watch registers w. If w.NextRev is 0 it starts after the current revision;
// otherwise past events from NextRev are replayed first.
func (s *Server) Watch(w *Watcher) (int, error) {
	if w.NextRev == 0 {
		w.NextRev = s.store.Rev() + 1
	} else if err := s.replay(w); err != nil {
		return 0, err
	}
	s.nextWatchID++
	w.ID = s.nextWatchID
	s.watchers[w.ID] = w
	return w.ID, nil
}

// CancelWatch removes a watcher without calling Closed.
func (s *Server) CancelWatch(id int) { delete(s.watchers, id) }

// Close ends all watches and fails pending requests (used when a process stops).
func (s *Server) Close() {
	s.failPending(ErrRetry)
	for _, id := range sortedKeys(s.watchers) {
		if w := s.watchers[id]; w.Closed != nil {
			w.Closed(errors.New("server stopped"))
		}
	}
	s.watchers = map[int]*Watcher{}
}

func (s *Server) replay(w *Watcher) error {
	evs, err := s.store.EventsSince(w.NextRev)
	if err != nil {
		return err
	}
	for _, ev := range evs {
		s.deliver(w, ev)
	}
	return nil
}

func (s *Server) deliver(w *Watcher, ev kv.Event) {
	if ev.Rev < w.NextRev {
		return
	}
	w.NextRev = ev.Rev + 1
	if w.matches(ev.Key) {
		w.Notify(ev)
	}
}

// process handles everything the Raft node produced.
func (s *Server) process() {
	rd := s.node.Ready()
	s.out = append(s.out, rd.Messages...)

	if rd.Snapshot != nil {
		if err := s.store.Restore(rd.Snapshot.Data); err != nil {
			panic(fmt.Sprintf("server %d: restore snapshot: %v", s.opts.ID, err))
		}
		s.lastSnapIndex = rd.Snapshot.Index
		for _, id := range sortedKeys(s.watchers) {
			w := s.watchers[id]
			if err := s.replay(w); err != nil {
				delete(s.watchers, id)
				if w.Closed != nil {
					w.Closed(err)
				}
			}
		}
	}
	// Apply what committed before failing what is still pending: a leader that
	// steps down in the same step that commits entries (it removed itself, or a
	// newer term arrived with the reply that committed them) must still answer
	// those requests with their real results.
	for _, e := range rd.Committed {
		s.apply(e)
	}

	// Requests proposed in an earlier term may never commit: let clients retry.
	if t, lead := s.node.Term(), s.node.IsLeader(); t != s.lastTerm || (s.wasLeader && !lead) {
		s.failPending(ErrRetry)
		s.lastTerm = t
	}
	if lead := s.node.IsLeader(); lead && !s.wasLeader {
		s.becameLeader()
	} else if !lead && s.wasLeader {
		s.deadlines, s.expiring = map[uint64]int64{}, map[uint64]bool{}
	}
	s.wasLeader = s.node.IsLeader()
	if applied := s.store.Applied(); applied-s.lastSnapIndex >= s.snapshotEvery {
		if err := s.node.Compact(applied, s.store.Snapshot()); err == nil {
			s.lastSnapIndex = applied
		}
	}
}

func (s *Server) apply(e raft.Entry) {
	var res kv.Result
	var evs []kv.Event
	switch e.Type {
	case raft.EntryNormal:
		res, evs = s.store.Apply(e.Index, e.Data)
		s.trackSessions(e)
	case raft.EntryConfig:
		s.store.SetApplied(e.Index)
		if cc, err := raft.DecodeConfChange(e.Data); err == nil && s.opts.OnConfChange != nil {
			s.opts.OnConfChange(cc)
		}
	default:
		s.store.SetApplied(e.Index)
	}
	if s.opts.OnApply != nil {
		s.opts.OnApply(e, res, evs)
	}
	for _, ev := range evs {
		for _, id := range sortedKeys(s.watchers) {
			s.deliver(s.watchers[id], ev)
		}
	}
	for _, m := range []map[uint64]pending{s.pending, s.pendingConf} {
		if p, ok := m[e.Index]; ok {
			delete(m, e.Index)
			if p.term == e.Term {
				p.reply(res, nil)
			} else {
				p.reply(kv.Result{}, ErrRetry)
			}
		}
	}
}

func (s *Server) failPending(err error) {
	for _, m := range []map[uint64]pending{s.pending, s.pendingConf} {
		for _, idx := range sortedKeys(m) {
			p := m[idx]
			delete(m, idx)
			p.reply(kv.Result{}, err)
		}
	}
}

// ---- sessions ----
// Only the leader expires sessions. It gives every session a full TTL when it
// takes over and after every applied keepalive, then proposes an expire
// command naming the renewal it saw; the state machine ignores the expire if
// the session was renewed in the meantime.

func (s *Server) becameLeader() {
	s.deadlines, s.expiring = map[uint64]int64{}, map[uint64]bool{}
	for _, ss := range s.store.Sessions() {
		s.deadlines[ss.ID] = s.now + ss.TTL
	}
}

func (s *Server) trackSessions(e raft.Entry) {
	if !s.node.IsLeader() {
		return
	}
	var req kv.Request
	if json.Unmarshal(e.Data, &req) != nil {
		return
	}
	switch req.Op {
	case kv.OpSessionNew, kv.OpKeepAlive:
		id := req.Session
		if req.Op == kv.OpSessionNew {
			id = e.Index
		}
		for _, ss := range s.store.Sessions() {
			if ss.ID == id {
				s.deadlines[id] = s.now + ss.TTL
				delete(s.expiring, id)
			}
		}
	case kv.OpSessionClose, kv.OpExpire:
		delete(s.deadlines, req.Session)
		delete(s.expiring, req.Session)
	}
}

func (s *Server) expireSessions() {
	if !s.node.IsLeader() {
		return
	}
	for _, ss := range s.store.Sessions() {
		d, ok := s.deadlines[ss.ID]
		if !ok {
			s.deadlines[ss.ID] = s.now + ss.TTL
			continue
		}
		if d > s.now || s.expiring[ss.ID] {
			continue
		}
		data, _ := json.Marshal(kv.Request{Op: kv.OpExpire, Session: ss.ID, LastRenew: ss.LastRenew})
		if _, _, err := s.node.Propose(data); err == nil {
			s.expiring[ss.ID] = true
		}
	}
	s.process()
}

func sortedKeys[K int | uint64, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
