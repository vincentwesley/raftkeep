package netnode

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
)

func startCluster(t *testing.T, dir string, ids ...raft.NodeID) (map[raft.NodeID]*Node, map[raft.NodeID]string) {
	t.Helper()
	lns := map[raft.NodeID]net.Listener{}
	peers := map[raft.NodeID]string{}
	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[id], peers[id] = ln, ln.Addr().String()
	}
	nodes := map[raft.NodeID]*Node{}
	for _, id := range ids {
		n, err := Start(Options{ID: id, Peers: peers, DataDir: filepath.Join(dir, fmt.Sprint(id)), Listener: lns[id], TickMs: 10, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		t.Cleanup(n.Close)
	}
	return nodes, peers
}

func TestClusterOverHTTP(t *testing.T) {
	dir := t.TempDir()
	nodes, peers := startCluster(t, dir, 1, 2, 3)
	var eps []string
	for _, id := range []raft.NodeID{1, 2, 3} {
		eps = append(eps, peers[id])
	}
	c, err := NewClient(eps)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := c.Do(ctx, kv.Request{Op: kv.OpPut, Key: "greeting", Value: "hello"}); err != nil {
		t.Fatal(err)
	}
	res, err := c.Do(ctx, kv.Request{Op: kv.OpGet, Key: "greeting"})
	if err != nil || res.Value != "hello" {
		t.Fatalf("get: %+v %v", res, err)
	}

	// Stop the leader: the other two elect a new one and keep serving.
	leader := findLeader(t, nodes)
	nodes[leader].Close()
	if _, err := c.Do(ctx, kv.Request{Op: kv.OpPut, Key: "greeting", Value: "still here"}); err != nil {
		t.Fatal(err)
	}

	// Restart it from its data directory: it catches up.
	ln, err := net.Listen("tcp", peers[leader])
	if err != nil {
		t.Fatal(err)
	}
	n, err := Start(Options{ID: leader, Peers: peers, DataDir: filepath.Join(dir, fmt.Sprint(leader)), Listener: ln, TickMs: 10, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	nodes[leader] = n
	deadline := time.Now().Add(10 * time.Second)
	for {
		ch := make(chan string, 1)
		_ = n.exec(func() {
			v := ""
			for _, kvp := range n.srv.Store().KVs() {
				if kvp.Key == "greeting" {
					v = kvp.Value
				}
			}
			ch <- v
		})
		if <-ch == "still here" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("restarted node did not catch up")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func findLeader(t *testing.T, nodes map[raft.NodeID]*Node) raft.NodeID {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			ch := make(chan bool, 1)
			if n.exec(func() { ch <- n.srv.Node().IsLeader() }) == nil && <-ch {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return 0
}

func TestTransferLeadershipOverHTTP(t *testing.T) {
	nodes, peers := startCluster(t, t.TempDir(), 1, 2, 3)
	leader := findLeader(t, nodes)
	to := raft.NodeID(1)
	for to == leader {
		to++
	}
	body := fmt.Sprintf(`{"to":%d}`, to)
	resp, err := http.Post("http://"+peers[leader]+"/v1/leader", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("transfer: HTTP %d", resp.StatusCode)
	}
	if got := findLeader(t, nodes); got != to {
		t.Fatalf("leader %d after transfer, want %d", got, to)
	}
	// A follower refuses: only the leader can hand over.
	resp, err = http.Post("http://"+peers[leader]+"/v1/leader", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("transfer from a follower: HTTP %d, want 409", resp.StatusCode)
	}
}
