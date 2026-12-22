package check

import (
	"testing"

	"github.com/anishathalye/porcupine"
)

func op(client int, call, ret int64, in, out interface{}) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Call: call, Return: ret, Input: in, Output: out}
}

func TestKVModelAcceptsAndRejects(t *testing.T) {
	ok := []porcupine.Operation{
		op(1, 1, 2, KVInput{Op: "put", Key: "x", Value: "a"}, KVOutput{}),
		op(2, 3, 6, KVInput{Op: "put", Key: "x", Value: "b"}, KVOutput{Found: true, Value: "a"}),
		op(3, 4, 5, KVInput{Op: "get", Key: "x"}, KVOutput{Found: true, Value: "a"}), // concurrent with put b
		op(1, 7, 8, KVInput{Op: "cas", Key: "x", Expect: "b", Value: "c"}, KVOutput{OK: true}),
		op(2, 9, 10, KVInput{Op: "delete", Key: "x"}, KVOutput{OK: true}),
	}
	if r := KV(ok); !r.OK {
		t.Fatalf("valid history rejected: %s", r.Detail)
	}
	stale := []porcupine.Operation{
		op(1, 1, 2, KVInput{Op: "put", Key: "x", Value: "a"}, KVOutput{}),
		op(1, 3, 4, KVInput{Op: "put", Key: "x", Value: "b"}, KVOutput{Found: true, Value: "a"}),
		op(2, 5, 6, KVInput{Op: "get", Key: "x"}, KVOutput{Found: true, Value: "a"}), // stale read
	}
	if r := KV(stale); r.OK {
		t.Fatal("stale read accepted")
	}
	unknown := []porcupine.Operation{
		op(1, 1, 1<<62, KVInput{Op: "put", Key: "x", Value: "a"}, KVOutput{Unknown: true}),
		op(2, 5, 6, KVInput{Op: "get", Key: "x"}, KVOutput{Found: true, Value: "a"}),
		op(2, 7, 8, KVInput{Op: "get", Key: "x"}, KVOutput{Found: true, Value: "a"}),
	}
	if r := KV(unknown); !r.OK {
		t.Fatalf("an operation with unknown outcome may have taken effect: %s", r.Detail)
	}
}

func TestLockModelFencing(t *testing.T) {
	good := []porcupine.Operation{
		op(1, 1, 2, LockInput{Op: "acquire", Lock: "L", Session: 10}, LockOutput{OK: true, Token: 5}),
		op(1, 3, 4, LockInput{Op: "fenced-put", Lock: "L", Session: 10, Token: 5}, LockOutput{OK: true}),
		// session 10 silently expires; session 20 takes over
		op(2, 5, 6, LockInput{Op: "acquire", Lock: "L", Session: 20}, LockOutput{OK: true, Token: 9}),
		op(1, 7, 8, LockInput{Op: "fenced-put", Lock: "L", Session: 10, Token: 5}, LockOutput{OK: false}),
	}
	if r := Locks(good); !r.OK {
		t.Fatalf("valid lock history rejected: %s", r.Detail)
	}
	staleWrite := append(good[:3:3],
		op(1, 7, 8, LockInput{Op: "fenced-put", Lock: "L", Session: 10, Token: 5}, LockOutput{OK: true}))
	if r := Locks(staleWrite); r.OK {
		t.Fatal("write with a stale fencing token accepted")
	}
	shrinking := []porcupine.Operation{
		op(1, 1, 2, LockInput{Op: "acquire", Lock: "L", Session: 10}, LockOutput{OK: true, Token: 9}),
		op(1, 3, 4, LockInput{Op: "release", Lock: "L", Session: 10, Token: 9}, LockOutput{OK: true}),
		op(2, 5, 6, LockInput{Op: "acquire", Lock: "L", Session: 20}, LockOutput{OK: true, Token: 4}),
	}
	if r := Locks(shrinking); r.OK {
		t.Fatal("decreasing fencing token accepted")
	}
}
