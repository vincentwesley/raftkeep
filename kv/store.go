// Package kv is Raftkeep's replicated state machine: a key-value store with
// revisions, sessions (leases) that own keys and locks, locks with fencing
// tokens, and a bounded event history for watches.
//
// Apply is deterministic: every replica that applies the same entries in the
// same order ends in the same state and returns the same results. Nothing here
// reads a clock; session expiry is decided by the leader and replicated as an
// ordinary command (see package server).
package kv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Op names a command.
type Op string

// Commands. Reads (get, range, lock-status) also go through the log, so every
// result is linearizable.
const (
	OpGet          Op = "get"
	OpPut          Op = "put"
	OpDelete       Op = "delete"
	OpCAS          Op = "cas"
	OpRange        Op = "range"
	OpSessionNew   Op = "session-new"
	OpKeepAlive    Op = "keepalive"
	OpSessionClose Op = "session-close"
	OpExpire       Op = "expire" // proposed by the leader, never by clients
	OpLock         Op = "lock"
	OpUnlock       Op = "unlock"
	OpLockStatus   Op = "lock-status"
)

// Errors carried in Result.Err.
const (
	ErrNoSession  = "session not found"
	ErrNotHolder  = "not the lock holder"
	ErrFenced     = "fencing token is not current"
	ErrStale      = "stale request: client already moved past this sequence number"
	ErrBadRequest = "bad request"
	ErrForbidden  = "operation not allowed from clients"
)

// Limits that keep one command from growing state without bound.
const (
	MaxKeyLen     = 256
	MaxValueLen   = 64 << 10
	MinSessionTTL = 100         // ms
	MaxSessionTTL = 60 * 60_000 // ms
	MaxRange      = 1000
	EventHistory  = 1024
)

// Request is one client command. ClientID and Seq give exactly-once semantics:
// a retried request with the same pair returns the first result.
type Request struct {
	ClientID  uint64 `json:"c,omitempty"`
	Seq       uint64 `json:"s,omitempty"`
	Op        Op     `json:"op"`
	Key       string `json:"k,omitempty"`
	Value     string `json:"v,omitempty"`
	Expect    string `json:"e,omitempty"`    // cas: required current value (key must exist)
	Session   uint64 `json:"sess,omitempty"` // put: bind the key to a session; lock/unlock: the owner
	TTL       int64  `json:"ttl,omitempty"`  // session-new, in ms
	Lock      string `json:"lock,omitempty"` // lock name; on put, fence the write with Token
	Token     uint64 `json:"tok,omitempty"`
	LastRenew uint64 `json:"lr,omitempty"` // expire: only if the session was not renewed since
}

// KeyValue is a stored key.
type KeyValue struct {
	Key       string `json:"k"`
	Value     string `json:"v"`
	CreateRev uint64 `json:"cr"`
	ModRev    uint64 `json:"mr"`
	Version   uint64 `json:"ver"`
	Session   uint64 `json:"sess,omitempty"`
}

// Result is the outcome of a command.
type Result struct {
	Err     string     `json:"err,omitempty"`
	Value   string     `json:"v,omitempty"`
	Found   bool       `json:"found,omitempty"`
	OK      bool       `json:"ok,omitempty"` // cas swapped, delete removed, lock acquired
	Rev     uint64     `json:"rev,omitempty"`
	Session uint64     `json:"sess,omitempty"`
	Token   uint64     `json:"tok,omitempty"`
	Holder  uint64     `json:"holder,omitempty"`
	KVs     []KeyValue `json:"kvs,omitempty"`
}

// EventType is put or delete.
type EventType string

const (
	EventPut    EventType = "put"
	EventDelete EventType = "delete"
)

// Event is one change to a key. Revisions increase by one per event.
type Event struct {
	Rev   uint64    `json:"rev"`
	Type  EventType `json:"t"`
	Key   string    `json:"k"`
	Value string    `json:"v,omitempty"`
}

// Session is a lease: keys and locks bound to it vanish when it ends.
type Session struct {
	ID        uint64 `json:"id"`
	TTL       int64  `json:"ttl"`
	LastRenew uint64 `json:"lr"` // log index of the create or the last keepalive
}

// Lock is a named mutex owned by a session. Token is the log index of the
// command that granted it, so tokens only ever increase.
type Lock struct {
	Name   string `json:"name"`
	Holder uint64 `json:"holder"`
	Token  uint64 `json:"tok"`
}

type clientEntry struct {
	Seq    uint64 `json:"s"`
	Result Result `json:"r"`
}

// Store is the state machine. It is not safe for concurrent use.
type Store struct {
	kvs        map[string]*KeyValue
	rev        uint64
	sessions   map[uint64]*Session
	locks      map[string]*Lock
	clients    map[uint64]*clientEntry
	events     []Event
	compactRev uint64 // events with Rev <= compactRev are gone
	applied    uint64
}

// New returns an empty store.
func New() *Store {
	return &Store{
		kvs:      map[string]*KeyValue{},
		sessions: map[uint64]*Session{},
		locks:    map[string]*Lock{},
		clients:  map[uint64]*clientEntry{},
	}
}

// Applied is the index of the last applied entry.
func (s *Store) Applied() uint64 { return s.applied }

// Rev is the latest revision.
func (s *Store) Rev() uint64 { return s.rev }

// SetApplied records an index that carried no command (no-op or config entry).
func (s *Store) SetApplied(index uint64) {
	if index > s.applied {
		s.applied = index
	}
}

// Apply runs the command at a log index and returns its result and the events
// it produced. data that does not decode yields an ErrBadRequest result.
func (s *Store) Apply(index uint64, data []byte) (Result, []Event) {
	s.SetApplied(index)
	var req Request
	if err := json.Unmarshal(data, &req); err != nil {
		return Result{Err: ErrBadRequest}, nil
	}
	if req.ClientID != 0 {
		if ce, ok := s.clients[req.ClientID]; ok {
			if req.Seq == ce.Seq {
				return ce.Result, nil
			}
			if req.Seq < ce.Seq {
				return Result{Err: ErrStale}, nil
			}
		}
	}
	before := len(s.events)
	res := s.exec(index, req)
	evs := slices.Clone(s.events[min(before, len(s.events)):])
	if req.ClientID != 0 {
		s.clients[req.ClientID] = &clientEntry{Seq: req.Seq, Result: res}
	}
	s.trimEvents()
	return res, evs
}

func validKey(k string) bool { return k != "" && len(k) <= MaxKeyLen }

func (s *Store) exec(index uint64, r Request) Result {
	switch r.Op {
	case OpGet:
		if kv, ok := s.kvs[r.Key]; ok {
			return Result{Value: kv.Value, Found: true, Rev: kv.ModRev}
		}
		return Result{}
	case OpPut:
		if !validKey(r.Key) || len(r.Value) > MaxValueLen {
			return Result{Err: ErrBadRequest}
		}
		if r.Session != 0 && s.sessions[r.Session] == nil {
			return Result{Err: ErrNoSession}
		}
		if r.Lock != "" {
			if l := s.locks[r.Lock]; l == nil || l.Token != r.Token {
				return Result{Err: ErrFenced}
			}
		}
		prev, found := s.kvs[r.Key]
		res := Result{Found: found}
		if found {
			res.Value = prev.Value
		}
		res.Rev = s.put(r.Key, r.Value, r.Session)
		return res
	case OpDelete:
		if _, ok := s.kvs[r.Key]; !ok {
			return Result{}
		}
		return Result{OK: true, Rev: s.del(r.Key)}
	case OpCAS:
		if !validKey(r.Key) || len(r.Value) > MaxValueLen {
			return Result{Err: ErrBadRequest}
		}
		kv, ok := s.kvs[r.Key]
		if !ok || kv.Value != r.Expect {
			res := Result{Found: ok}
			if ok {
				res.Value = kv.Value
			}
			return res
		}
		return Result{OK: true, Found: true, Value: kv.Value, Rev: s.put(r.Key, r.Value, kv.Session)}
	case OpRange:
		keys := make([]string, 0)
		for k := range s.kvs {
			if strings.HasPrefix(k, r.Key) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		if len(keys) > MaxRange {
			keys = keys[:MaxRange]
		}
		res := Result{Rev: s.rev}
		for _, k := range keys {
			res.KVs = append(res.KVs, *s.kvs[k])
		}
		return res
	case OpSessionNew:
		ttl := min(max(r.TTL, MinSessionTTL), MaxSessionTTL)
		s.sessions[index] = &Session{ID: index, TTL: ttl, LastRenew: index}
		return Result{OK: true, Session: index}
	case OpKeepAlive:
		ss := s.sessions[r.Session]
		if ss == nil {
			return Result{Err: ErrNoSession}
		}
		ss.LastRenew = index
		return Result{OK: true, Session: ss.ID}
	case OpSessionClose:
		if s.sessions[r.Session] == nil {
			return Result{Err: ErrNoSession}
		}
		s.endSession(r.Session)
		return Result{OK: true}
	case OpExpire:
		if r.ClientID != 0 {
			return Result{Err: ErrForbidden}
		}
		ss := s.sessions[r.Session]
		if ss == nil || ss.LastRenew != r.LastRenew {
			return Result{} // renewed (or gone) since the leader decided: keep it
		}
		s.endSession(r.Session)
		return Result{OK: true}
	case OpLock:
		if r.Lock == "" || len(r.Lock) > MaxKeyLen {
			return Result{Err: ErrBadRequest}
		}
		if s.sessions[r.Session] == nil {
			return Result{Err: ErrNoSession}
		}
		l := s.locks[r.Lock]
		switch {
		case l == nil:
			s.locks[r.Lock] = &Lock{Name: r.Lock, Holder: r.Session, Token: index}
			return Result{OK: true, Token: index, Holder: r.Session}
		case l.Holder == r.Session:
			return Result{OK: true, Token: l.Token, Holder: l.Holder}
		default:
			return Result{Holder: l.Holder}
		}
	case OpUnlock:
		l := s.locks[r.Lock]
		if l == nil || l.Holder != r.Session || l.Token != r.Token {
			return Result{Err: ErrNotHolder}
		}
		delete(s.locks, r.Lock)
		return Result{OK: true}
	case OpLockStatus:
		if l := s.locks[r.Lock]; l != nil {
			return Result{Found: true, Holder: l.Holder, Token: l.Token}
		}
		return Result{}
	}
	return Result{Err: ErrBadRequest}
}

func (s *Store) put(key, value string, session uint64) uint64 {
	s.rev++
	kv := s.kvs[key]
	if kv == nil {
		kv = &KeyValue{Key: key, CreateRev: s.rev}
		s.kvs[key] = kv
	}
	kv.Value, kv.ModRev, kv.Session = value, s.rev, session
	kv.Version++
	s.events = append(s.events, Event{Rev: s.rev, Type: EventPut, Key: key, Value: value})
	return s.rev
}

func (s *Store) del(key string) uint64 {
	s.rev++
	delete(s.kvs, key)
	s.events = append(s.events, Event{Rev: s.rev, Type: EventDelete, Key: key})
	return s.rev
}

// endSession deletes the session's keys (in key order) and frees its locks.
func (s *Store) endSession(id uint64) {
	delete(s.sessions, id)
	var keys []string
	for k, kv := range s.kvs {
		if kv.Session == id {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		s.del(k)
	}
	for name, l := range s.locks {
		if l.Holder == id {
			delete(s.locks, name)
		}
	}
}

func (s *Store) trimEvents() {
	if over := len(s.events) - EventHistory; over > 0 {
		s.compactRev = s.events[over-1].Rev
		s.events = slices.Clone(s.events[over:])
	}
}

// ErrCompacted is returned by EventsSince when the history no longer reaches back.
var ErrCompacted = fmt.Errorf("kv: requested revision is compacted")

// EventsSince returns events with Rev >= from, oldest first.
func (s *Store) EventsSince(from uint64) ([]Event, error) {
	if from <= s.compactRev {
		return nil, ErrCompacted
	}
	i := sort.Search(len(s.events), func(i int) bool { return s.events[i].Rev >= from })
	return slices.Clone(s.events[i:]), nil
}

// Sessions returns the live sessions, by ID.
func (s *Store) Sessions() []Session {
	out := make([]Session, 0, len(s.sessions))
	for _, ss := range s.sessions {
		out = append(out, *ss)
	}
	slices.SortFunc(out, func(a, b Session) int { return int64cmp(a.ID, b.ID) })
	return out
}

// Locks returns the held locks, by name.
func (s *Store) Locks() []Lock {
	out := make([]Lock, 0, len(s.locks))
	for _, l := range s.locks {
		out = append(out, *l)
	}
	slices.SortFunc(out, func(a, b Lock) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// KVs returns all keys in order.
func (s *Store) KVs() []KeyValue {
	out := make([]KeyValue, 0, len(s.kvs))
	for _, kv := range s.kvs {
		out = append(out, *kv)
	}
	slices.SortFunc(out, func(a, b KeyValue) int { return strings.Compare(a.Key, b.Key) })
	return out
}

func int64cmp(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

type snapshotV1 struct {
	Version    int                     `json:"version"`
	Applied    uint64                  `json:"applied"`
	Rev        uint64                  `json:"rev"`
	CompactRev uint64                  `json:"compactRev"`
	KVs        []KeyValue              `json:"kvs"`
	Sessions   []Session               `json:"sessions"`
	Locks      []Lock                  `json:"locks"`
	Clients    map[uint64]*clientEntry `json:"clients"`
	Events     []Event                 `json:"events"`
}

// Snapshot serializes the whole state deterministically.
func (s *Store) Snapshot() []byte {
	b, err := json.Marshal(snapshotV1{
		Version: 1, Applied: s.applied, Rev: s.rev, CompactRev: s.compactRev,
		KVs: s.KVs(), Sessions: s.Sessions(), Locks: s.Locks(), Clients: s.clients, Events: s.events,
	})
	if err != nil {
		panic(err) // only plain data: cannot fail
	}
	return b
}

// Restore replaces the state with a snapshot.
func (s *Store) Restore(data []byte) error {
	var snap snapshotV1
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("kv: restore: %w", err)
	}
	if snap.Version != 1 {
		return fmt.Errorf("kv: restore: unknown snapshot version %d", snap.Version)
	}
	n := New()
	n.applied, n.rev, n.compactRev, n.events = snap.Applied, snap.Rev, snap.CompactRev, snap.Events
	for i := range snap.KVs {
		kv := snap.KVs[i]
		n.kvs[kv.Key] = &kv
	}
	for i := range snap.Sessions {
		ss := snap.Sessions[i]
		n.sessions[ss.ID] = &ss
	}
	for i := range snap.Locks {
		l := snap.Locks[i]
		n.locks[l.Name] = &l
	}
	if snap.Clients != nil {
		n.clients = snap.Clients
	}
	*s = *n
	return nil
}

// Hash is a digest of the state, for comparing replicas.
func (s *Store) Hash() string {
	h := sha256.Sum256(s.Snapshot())
	return hex.EncodeToString(h[:8])
}
