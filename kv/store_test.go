package kv

import (
	"encoding/json"
	"fmt"
	"testing"
)

type applier struct {
	t     *testing.T
	s     *Store
	index uint64
}

func (a *applier) do(r Request) Result {
	a.t.Helper()
	a.index++
	b, err := json.Marshal(r)
	if err != nil {
		a.t.Fatal(err)
	}
	res, _ := a.s.Apply(a.index, b)
	return res
}

func TestPutGetDeleteCAS(t *testing.T) {
	a := &applier{t: t, s: New()}
	if r := a.do(Request{Op: OpGet, Key: "a"}); r.Found {
		t.Fatal("empty store has a")
	}
	if r := a.do(Request{Op: OpPut, Key: "a", Value: "1"}); r.Found || r.Rev != 1 {
		t.Fatalf("first put: %+v", r)
	}
	if r := a.do(Request{Op: OpPut, Key: "a", Value: "2"}); !r.Found || r.Value != "1" || r.Rev != 2 {
		t.Fatalf("second put should return previous value: %+v", r)
	}
	if r := a.do(Request{Op: OpCAS, Key: "a", Expect: "1", Value: "3"}); r.OK {
		t.Fatal("cas with wrong expectation swapped")
	}
	if r := a.do(Request{Op: OpCAS, Key: "a", Expect: "2", Value: "3"}); !r.OK {
		t.Fatal("cas with right expectation failed")
	}
	if r := a.do(Request{Op: OpGet, Key: "a"}); r.Value != "3" {
		t.Fatalf("get after cas: %+v", r)
	}
	if r := a.do(Request{Op: OpDelete, Key: "a"}); !r.OK {
		t.Fatal("delete existing key")
	}
	if r := a.do(Request{Op: OpDelete, Key: "a"}); r.OK {
		t.Fatal("delete missing key reported OK")
	}
	if r := a.do(Request{Op: OpPut, Key: "", Value: "x"}); r.Err != ErrBadRequest {
		t.Fatal("empty key accepted")
	}
}

func TestDeduplication(t *testing.T) {
	a := &applier{t: t, s: New()}
	first := a.do(Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: "v1"})
	again := a.do(Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: "v1"})
	if first.Rev != again.Rev || a.s.Rev() != 1 {
		t.Fatalf("retry was applied twice: %+v %+v rev=%d", first, again, a.s.Rev())
	}
	a.do(Request{ClientID: 7, Seq: 2, Op: OpPut, Key: "k", Value: "v2"})
	if r := a.do(Request{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: "v1"}); r.Err != ErrStale {
		t.Fatalf("old sequence number: %+v", r)
	}
}

func TestSessionsLocksAndFencing(t *testing.T) {
	a := &applier{t: t, s: New()}
	s1 := a.do(Request{Op: OpSessionNew, TTL: 1000}).Session
	s2 := a.do(Request{Op: OpSessionNew, TTL: 1000}).Session
	a.do(Request{Op: OpPut, Key: "eph", Value: "x", Session: s1})
	g1 := a.do(Request{Op: OpLock, Lock: "L", Session: s1})
	if !g1.OK || g1.Token == 0 {
		t.Fatalf("first acquire: %+v", g1)
	}
	if r := a.do(Request{Op: OpLock, Lock: "L", Session: s2}); r.OK || r.Holder != s1 {
		t.Fatalf("second session got a held lock: %+v", r)
	}
	if r := a.do(Request{Op: OpPut, Key: "res", Value: "a", Lock: "L", Token: g1.Token}); r.Err != "" {
		t.Fatalf("fenced write with current token: %+v", r)
	}
	// The leader decides s1 expired, but s1 renewed in between: no effect.
	lr := a.s.sessions[s1].LastRenew
	a.do(Request{Op: OpKeepAlive, Session: s1})
	if r := a.do(Request{Op: OpExpire, Session: s1, LastRenew: lr}); r.OK {
		t.Fatal("expired a session that was renewed")
	}
	// A real expiry deletes its keys and frees its locks.
	lr = a.s.sessions[s1].LastRenew
	if r := a.do(Request{Op: OpExpire, Session: s1, LastRenew: lr}); !r.OK {
		t.Fatal("expire failed")
	}
	if r := a.do(Request{Op: OpGet, Key: "eph"}); r.Found {
		t.Fatal("session key survived expiry")
	}
	g2 := a.do(Request{Op: OpLock, Lock: "L", Session: s2})
	if !g2.OK || g2.Token <= g1.Token {
		t.Fatalf("tokens must grow: %d then %d", g1.Token, g2.Token)
	}
	if r := a.do(Request{Op: OpPut, Key: "res", Value: "stale", Lock: "L", Token: g1.Token}); r.Err != ErrFenced {
		t.Fatalf("stale token accepted: %+v", r)
	}
	if r := a.do(Request{Op: OpLock, Lock: "L", Session: s1}); r.Err != ErrNoSession {
		t.Fatalf("expired session acquired a lock: %+v", r)
	}
	if r := a.do(Request{Op: OpUnlock, Lock: "L", Session: s2, Token: g1.Token}); r.Err != ErrNotHolder {
		t.Fatal("unlock with wrong token succeeded")
	}
	if r := a.do(Request{Op: OpUnlock, Lock: "L", Session: s2, Token: g2.Token}); !r.OK {
		t.Fatal("unlock failed")
	}
	if r := a.do(Request{ClientID: 1, Seq: 1, Op: OpExpire, Session: s2}); r.Err != ErrForbidden {
		t.Fatal("client was allowed to expire a session")
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	a := &applier{t: t, s: New()}
	sess := a.do(Request{Op: OpSessionNew, TTL: 500}).Session
	for i := 0; i < 50; i++ {
		a.do(Request{ClientID: 3, Seq: uint64(i + 1), Op: OpPut, Key: fmt.Sprint("k", i%7), Value: fmt.Sprint(i)})
	}
	a.do(Request{Op: OpLock, Lock: "L", Session: sess})
	restored := New()
	if err := restored.Restore(a.s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if restored.Hash() != a.s.Hash() {
		t.Fatal("restored state differs")
	}
	b := &applier{t: t, s: restored, index: a.index}
	if r := b.do(Request{ClientID: 3, Seq: 50, Op: OpPut, Key: "k0", Value: "dup"}); r.Rev == 0 || restored.Rev() != a.s.Rev() {
		t.Fatal("dedup table was not restored")
	}
}

func TestEventHistoryCompaction(t *testing.T) {
	a := &applier{t: t, s: New()}
	for i := 0; i < EventHistory+10; i++ {
		a.do(Request{Op: OpPut, Key: "k", Value: fmt.Sprint(i)})
	}
	if _, err := a.s.EventsSince(1); err != ErrCompacted {
		t.Fatalf("expected compaction error, got %v", err)
	}
	evs, err := a.s.EventsSince(a.s.Rev())
	if err != nil || len(evs) != 1 || evs[0].Rev != a.s.Rev() {
		t.Fatalf("latest event: %v %v", evs, err)
	}
}
