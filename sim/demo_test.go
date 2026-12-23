package sim

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestDemoScenario drives the demo API the way the page does: elect a leader,
// write, kill the leader, partition, add a node, write again, check.
func TestDemoScenario(t *testing.T) {
	d := NewDemo(42, 3)
	d.Step(3000)
	leader := func() uint64 {
		for _, n := range d.State().Nodes {
			if n.State == "leader" {
				return n.ID
			}
		}
		return 0
	}
	if leader() == 0 {
		t.Fatal("no leader after 3s")
	}
	mustAct := func(a Action) {
		t.Helper()
		if _, err := d.Act(a); err != nil {
			t.Fatalf("%+v: %v", a, err)
		}
	}
	waitAnswer := func() {
		t.Helper()
		for i := 0; i < 200 && d.State().YouBusy; i++ {
			d.Step(50)
		}
		if d.State().YouBusy {
			t.Fatal("request never answered")
		}
	}
	mustAct(Action{Do: "put", Key: "hello", Value: "world"})
	waitAnswer()
	mustAct(Action{Do: "kill", Node: leader()})
	d.Step(3000)
	if leader() == 0 {
		t.Fatal("no new leader after killing the old one")
	}
	mustAct(Action{Do: "get", Key: "hello"})
	waitAnswer()
	if r := d.State().Results; !strings.HasPrefix(r[len(r)-1].Result, `"world"`) {
		t.Fatalf("read after failover: %+v", r[len(r)-1])
	}
	mustAct(Action{Do: "isolate-leader"})
	d.Step(3000)
	mustAct(Action{Do: "heal"})
	for _, n := range d.State().Nodes {
		if !n.Up {
			mustAct(Action{Do: "restart", Node: n.ID})
		}
	}
	d.Step(2000)
	mustAct(Action{Do: "add-node"})
	mustAct(Action{Do: "chaos", On: true})
	d.Step(10000)
	mustAct(Action{Do: "chaos", On: false})
	mustAct(Action{Do: "heal"})
	mustAct(Action{Do: "drop", Rate: 0})
	for _, n := range d.State().Nodes {
		if !n.Up {
			mustAct(Action{Do: "restart", Node: n.ID})
		}
	}
	d.Step(5000)
	c := d.Check()
	if !c.OK {
		t.Fatalf("check failed: %+v", c)
	}
	if c.KVOps < 5 {
		t.Fatalf("too few operations: %+v", c)
	}
	b, err := json.Marshal(d.State())
	if err != nil || len(b) > 1<<20 {
		t.Fatalf("state json: %d bytes, %v", len(b), err)
	}
	t.Logf("%d kv ops, %d lock ops, state %d bytes", c.KVOps, c.LockOps, len(b))
}

// TestDemoStateHasNoNullLists: the page iterates these lists, so they must be
// JSON arrays even when empty.
func TestDemoStateHasNoNullLists(t *testing.T) {
	d := NewDemo(1, 3)
	b, _ := json.Marshal(d.State())
	for _, f := range []string{`"messages":null`, `"nodes":null`, `"log":null`, `"results":null`, `"violations":null`} {
		if strings.Contains(string(b), f) {
			t.Errorf("state has %s", f)
		}
	}
}

// TestDemoGuidedTourActions drives the actions the page's guided tour uses:
// crash the leader, restart everything, split with the leader on the small
// side, heal. It also checks the fields the page draws (timers, votes, logs).
func TestDemoGuidedTourActions(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		d := NewDemo(11, nodes)
		d.Step(3000)
		leader := func() DemoNode {
			var best DemoNode
			for _, n := range d.State().Nodes {
				if n.State == "leader" && n.Term > best.Term {
					best = n
				}
			}
			return best
		}
		l := leader()
		if l.ID == 0 {
			t.Fatalf("%d nodes: no leader after 3s", nodes)
		}
		for _, n := range d.State().Nodes {
			if n.Timer < 0 || n.Timer > 1 {
				t.Fatalf("node %d timer %v, want 0 to 1", n.ID, n.Timer)
			}
			if n.State == "leader" && n.Timer != 0 {
				t.Fatalf("leader %d has an election timer %v", n.ID, n.Timer)
			}
			if n.ID == l.ID && n.VotedFor != l.ID {
				t.Fatalf("leader %d voted for %d in its own term", n.ID, n.VotedFor)
			}
		}
		if _, err := d.Act(Action{Do: "restart-all"}); err == nil {
			t.Fatalf("%d nodes: restart-all with nothing down should say so", nodes)
		}
		if _, err := d.Act(Action{Do: "kill-leader"}); err != nil {
			t.Fatal(err)
		}
		d.Step(3000)
		l2 := leader()
		if l2.ID == 0 || l2.ID == l.ID || l2.Term <= l.Term {
			t.Fatalf("%d nodes: after crashing leader %d (term %d) got leader %d (term %d)", nodes, l.ID, l.Term, l2.ID, l2.Term)
		}
		if _, err := d.Act(Action{Do: "restart-all"}); err != nil {
			t.Fatal(err)
		}
		d.Step(3000)
		if _, err := d.Act(Action{Do: "split-leader"}); err != nil {
			t.Fatal(err)
		}
		st := d.State()
		small := 0
		for _, n := range st.Nodes {
			if n.Side == 1 {
				small++
			}
		}
		if !st.Partition || small != (nodes-1)/2 || st.YourSide != 0 {
			t.Fatalf("%d nodes: split put %d nodes on the small side (want %d), you on side %d", nodes, small, (nodes-1)/2, st.YourSide)
		}
		d.Step(4000)
		l3 := leader()
		var l3side int
		for _, n := range d.State().Nodes {
			if n.ID == l3.ID {
				l3side = n.Side
			}
		}
		if l3.ID == 0 || l3side != 0 || l3.Term <= l2.Term {
			t.Fatalf("%d nodes: majority side should elect a new leader, got %+v on side %d", nodes, l3, l3side)
		}
		if _, err := d.Act(Action{Do: "heal"}); err != nil {
			t.Fatal(err)
		}
		d.Step(3000)
		st = d.State()
		for _, n := range st.Nodes {
			if !n.Up || len(n.Log) == 0 || len(n.Log) > demoLogTail {
				t.Fatalf("%d nodes: node %d up=%v with %d log entries", nodes, n.ID, n.Up, len(n.Log))
			}
		}
		if c := d.Check(); !c.OK {
			t.Fatalf("%d nodes: check failed: %+v", nodes, c)
		}
	}
}

// TestDemoBackgroundSwitch: pausing the background clients stops their
// entries reaching the log, your own requests still go through and are marked
// as yours, and resuming starts each client again exactly once.
func TestDemoBackgroundSwitch(t *testing.T) {
	d := NewDemo(5, 3)
	d.Step(3000)
	if !d.State().Background {
		t.Fatal("background clients should start on")
	}
	if _, err := d.Act(Action{Do: "background", On: false}); err != nil {
		t.Fatal(err)
	}
	d.Step(2000) // let in-flight requests and the session expiry settle
	commitOf := func() uint64 {
		for _, n := range d.State().Nodes {
			if n.State == "leader" {
				return n.Commit
			}
		}
		t.Fatal("no leader")
		return 0
	}
	before := commitOf()
	d.Step(3000)
	if after := commitOf(); after != before {
		t.Fatalf("log grew from %d to %d with background clients paused", before, after)
	}
	if _, err := d.Act(Action{Do: "put", Key: "mine", Value: "yes"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100 && d.State().YouBusy; i++ {
		d.Step(50)
	}
	mine := 0
	for _, n := range d.State().Nodes {
		for _, e := range n.Log {
			if e.Mine {
				mine++
				if e.Text != "put mine=yes" {
					t.Fatalf("entry marked as yours: %+v", e)
				}
			}
		}
	}
	if mine != 3 || commitOf() != before+1 {
		t.Fatalf("your put: %d marked copies (want 3), commit %d (want %d)", mine, commitOf(), before+1)
	}
	if _, err := d.Act(Action{Do: "background", On: true}); err != nil {
		t.Fatal(err)
	}
	if len(d.s.parked) != 0 {
		t.Fatalf("%d parked steps left after resuming", len(d.s.parked))
	}
	d.Step(5000)
	if commitOf() < before+10 {
		t.Fatalf("background clients did not resume: commit %d", commitOf())
	}
	if c := d.Check(); !c.OK {
		t.Fatalf("check failed: %+v", c)
	}
}

// TestDemoAnswersSayWhatHappened: a delete or swap on a key that isn't there says so, instead of
// "done at revision 0" or blaming the expected value.
func TestDemoAnswersSayWhatHappened(t *testing.T) {
	d := NewDemo(7, 3)
	d.Step(3000)
	ask := func(a Action) string {
		t.Helper()
		if _, err := d.Act(a); err != nil {
			t.Fatalf("%+v: %v", a, err)
		}
		for i := 0; i < 200 && d.State().YouBusy; i++ {
			d.Step(50)
		}
		r := d.State().Results
		return r[len(r)-1].Result
	}
	if got := ask(Action{Do: "delete", Key: "nothing-here"}); got != "not found, nothing deleted" {
		t.Fatalf("delete of a missing key: %q", got)
	}
	if got := ask(Action{Do: "cas", Key: "nothing-here", Old: "", Value: "x"}); got != "not swapped: the key does not exist" {
		t.Fatalf("swap of a missing key: %q", got)
	}
	ask(Action{Do: "put", Key: "k", Value: "a"})
	if got := ask(Action{Do: "cas", Key: "k", Old: "b", Value: "c"}); got != `not swapped: the value was not "b"` {
		t.Fatalf("swap with the wrong old value: %q", got)
	}
	if got := ask(Action{Do: "delete", Key: "k"}); !strings.HasPrefix(got, "done at revision ") || got == "done at revision 0" {
		t.Fatalf("delete of a present key: %q", got)
	}
}
