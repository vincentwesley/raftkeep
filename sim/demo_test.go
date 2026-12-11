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
