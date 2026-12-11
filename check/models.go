// Package check holds the linearizability models Raftkeep's histories are
// checked against with Porcupine (github.com/anishathalye/porcupine, MIT).
//
// Operations whose outcome the client never learned (it gave up, or the run
// ended) are marked Unknown: they get an infinite return time and the models
// accept any output for them, which is the standard sound encoding of
// "may or may not have happened".
package check

import (
	"fmt"
	"time"

	"github.com/anishathalye/porcupine"
)

// ---- key-value register model (one partition per key) ----

// KVInput is a single-key operation.
type KVInput struct {
	Op     string // get, put, delete, cas
	Key    string
	Value  string
	Expect string
}

// KVOutput is what the client saw.
type KVOutput struct {
	Unknown bool
	Value   string
	Found   bool
	OK      bool
}

type kvState struct {
	Value string
	Found bool
}

// KVModel is a linearizable key-value map with get/put/delete/cas.
var KVModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var order []string
		for _, op := range history {
			k := op.Input.(KVInput).Key
			if _, ok := byKey[k]; !ok {
				order = append(order, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(order))
		for _, k := range order {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return kvState{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		s, in, out := state.(kvState), input.(KVInput), output.(KVOutput)
		switch in.Op {
		case "get":
			return out.Unknown || (out.Found == s.Found && out.Value == s.Value), s
		case "put":
			// The previous value is returned too; check it.
			ok := out.Unknown || (out.Found == s.Found && (!s.Found || out.Value == s.Value))
			return ok, kvState{Value: in.Value, Found: true}
		case "delete":
			return out.Unknown || out.OK == s.Found, kvState{}
		case "cas":
			swapped := s.Found && s.Value == in.Expect
			next := s
			if swapped {
				next = kvState{Value: in.Value, Found: true}
			}
			return out.Unknown || out.OK == swapped, next
		}
		return false, s
	},
	Equal: func(a, b interface{}) bool { return a.(kvState) == b.(kvState) },
	DescribeOperation: func(input, output interface{}) string {
		in, out := input.(KVInput), output.(KVOutput)
		res := "?"
		if !out.Unknown {
			res = fmt.Sprintf("found=%v ok=%v %q", out.Found, out.OK, out.Value)
		}
		switch in.Op {
		case "put":
			return fmt.Sprintf("put(%s, %q) -> %s", in.Key, in.Value, res)
		case "cas":
			return fmt.Sprintf("cas(%s, %q -> %q) -> %s", in.Key, in.Expect, in.Value, res)
		}
		return fmt.Sprintf("%s(%s) -> %s", in.Op, in.Key, res)
	},
	DescribeState: func(state interface{}) string {
		s := state.(kvState)
		if !s.Found {
			return "<absent>"
		}
		return fmt.Sprintf("%q", s.Value)
	},
}

// ---- lock model (one partition per lock) ----

// LockInput is a lock operation.
type LockInput struct {
	Op      string // acquire, release, fenced-put
	Lock    string
	Session uint64
	Token   uint64 // release and fenced-put
}

// LockOutput is what the client saw.
type LockOutput struct {
	Unknown bool
	Err     bool // the request failed (for example: session not found)
	OK      bool
	Token   uint64
	Holder  uint64
}

type lockState struct {
	Holder   uint64
	Token    uint64 // token of the current holder (0 if unknown)
	MaxToken uint64 // highest token ever granted that a client saw
}

// LockModel checks mutual exclusion and fencing. Sessions can expire at any
// moment without a client operation, so before every step the model may
// silently release the lock: the model therefore checks that tokens only
// grow, that a busy answer is only given while someone could hold the lock,
// and above all that a fenced write is only accepted with the current token.
var LockModel = porcupine.NondeterministicModel{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byLock := map[string][]porcupine.Operation{}
		var order []string
		for _, op := range history {
			k := op.Input.(LockInput).Lock
			if _, ok := byLock[k]; !ok {
				order = append(order, k)
			}
			byLock[k] = append(byLock[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(order))
		for _, k := range order {
			out = append(out, byLock[k])
		}
		return out
	},
	Init: func() []interface{} { return []interface{}{lockState{}} },
	Step: func(state, input, output interface{}) []interface{} {
		s0, in, out := state.(lockState), input.(LockInput), output.(LockOutput)
		starts := []lockState{s0}
		if s0.Holder != 0 {
			starts = append(starts, lockState{MaxToken: s0.MaxToken}) // silent expiry
		}
		var next []interface{}
		for _, s := range starts {
			next = append(next, lockStep(s, in, out)...)
		}
		return next
	},
	Equal: func(a, b interface{}) bool { return a.(lockState) == b.(lockState) },
	DescribeOperation: func(input, output interface{}) string {
		in, out := input.(LockInput), output.(LockOutput)
		res := "?"
		if !out.Unknown {
			res = fmt.Sprintf("ok=%v err=%v tok=%d holder=%d", out.OK, out.Err, out.Token, out.Holder)
		}
		return fmt.Sprintf("%s(%s, sess=%d, tok=%d) -> %s", in.Op, in.Lock, in.Session, in.Token, res)
	},
	DescribeState: func(state interface{}) string {
		s := state.(lockState)
		return fmt.Sprintf("holder=%d tok=%d max=%d", s.Holder, s.Token, s.MaxToken)
	},
}

func lockStep(s lockState, in LockInput, out LockOutput) []interface{} {
	switch in.Op {
	case "acquire":
		free := s.Holder == 0
		mine := s.Holder == in.Session
		switch {
		case out.Unknown:
			res := []interface{}{s}
			if free {
				res = append(res, lockState{Holder: in.Session, MaxToken: s.MaxToken})
			}
			return res
		case out.Err:
			return []interface{}{s}
		case out.OK && free && out.Token > s.MaxToken:
			return []interface{}{lockState{Holder: in.Session, Token: out.Token, MaxToken: out.Token}}
		case out.OK && mine && (s.Token == 0 || out.Token == s.Token):
			return []interface{}{lockState{Holder: in.Session, Token: out.Token, MaxToken: max(s.MaxToken, out.Token)}}
		case !out.OK && !free && !mine:
			return []interface{}{s}
		}
		return nil
	case "release":
		matches := s.Holder == in.Session && s.Holder != 0 && (s.Token == 0 || s.Token == in.Token)
		released := lockState{MaxToken: s.MaxToken}
		switch {
		case out.Unknown:
			if matches {
				return []interface{}{s, released}
			}
			return []interface{}{s}
		case out.OK && matches:
			return []interface{}{released}
		case !out.OK && !matches:
			return []interface{}{s}
		}
		return nil
	case "fenced-put":
		current := s.Holder != 0 && s.Token != 0 && s.Token == in.Token
		switch {
		case out.Unknown, s.Holder != 0 && s.Token == 0: // outcome or holder's token unknown
			return []interface{}{s}
		case out.OK == current:
			return []interface{}{s}
		}
		return nil
	}
	return nil
}

// Result of checking one history.
type Result struct {
	Ops    int
	OK     bool
	Detail string // set when not OK
}

// Timeout bounds each check; an undecided check counts as a failure.
const Timeout = 60 * time.Second

// KV checks a key-value history.
func KV(ops []porcupine.Operation) Result {
	return run(KVModel, ops, Timeout)
}

// KVWithin is KV with a custom time limit.
func KVWithin(ops []porcupine.Operation, limit time.Duration) Result {
	return run(KVModel, ops, limit)
}

// LocksWithin is Locks with a custom time limit.
func LocksWithin(ops []porcupine.Operation, limit time.Duration) Result {
	return run(LockModel.ToModel(), ops, limit)
}

// Locks checks a lock history.
func Locks(ops []porcupine.Operation) Result {
	return run(LockModel.ToModel(), ops, Timeout)
}

func run(m porcupine.Model, ops []porcupine.Operation, limit time.Duration) Result {
	res, info := porcupine.CheckOperationsVerbose(m, ops, limit)
	r := Result{Ops: len(ops), OK: res == porcupine.Ok}
	switch res {
	case porcupine.Illegal:
		r.Detail = describeFailure(m, info)
	case porcupine.Unknown:
		r.Detail = "linearizability check timed out"
	}
	return r
}

func describeFailure(m porcupine.Model, info porcupine.LinearizationInfo) string {
	parts := info.PartialLinearizationsOperations()
	for _, partition := range parts {
		longest := []porcupine.Operation{}
		for _, lin := range partition {
			if len(lin) > len(longest) {
				longest = lin
			}
		}
		if len(longest) == 0 {
			continue
		}
		s := "not linearizable; longest valid prefix ends with:"
		start := max(0, len(longest)-5)
		for _, op := range longest[start:] {
			s += "\n  " + m.DescribeOperation(op.Input, op.Output)
		}
		return s
	}
	return "not linearizable"
}
