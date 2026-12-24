// Package netnode runs one Raftkeep replica over real HTTP: peers exchange
// Raft messages, and clients use a small JSON API.
//
// It has no authentication and no TLS. Run it on loopback or a private network
// you trust, never on an address reachable from the internet.
package netnode

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vincentwesley/raftkeep/filestore"
	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/raft"
	"github.com/vincentwesley/raftkeep/server"
)

// Limits on what one request may carry or hold.
const (
	maxRaftBody   = 64 << 20
	maxClientBody = 1 << 20
	maxWatchers   = 64
	watchBuffer   = 1024
	requestWait   = 10 * time.Second
)

// Options configures a node.
type Options struct {
	ID raft.NodeID
	// Peers maps every initial member (including this node) to its host:port.
	Peers map[raft.NodeID]string
	// Join starts the node with no membership: an existing cluster adds it
	// with POST /v1/members on the leader.
	Join    bool
	DataDir string
	// Listener is optional; by default the node listens on Peers[ID].
	Listener net.Listener
	// TickMs is the length of one Raft tick. Default 50 (election timeout 0.5 to 1 s).
	TickMs int64
	Logf   func(format string, args ...interface{})
}

// Node is a running replica.
type Node struct {
	opts    Options
	srv     *server.Server
	ln      net.Listener
	httpSrv *http.Server
	inbox   chan func()
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once

	mu      sync.Mutex
	peers   map[raft.NodeID]string
	senders map[raft.NodeID]chan []raft.Message
	client  *http.Client
	wg      sync.WaitGroup
	watches int
}

// Start opens storage, starts the Raft loop and serves HTTP.
func Start(opts Options) (*Node, error) {
	if opts.TickMs <= 0 {
		opts.TickMs = 50
	}
	if opts.Logf == nil {
		opts.Logf = log.Printf
	}
	if _, ok := opts.Peers[opts.ID]; !ok && opts.Listener == nil {
		return nil, fmt.Errorf("netnode: no address for node %d", opts.ID)
	}
	store, err := filestore.Open(opts.DataDir)
	if err != nil {
		return nil, err
	}
	var bootstrap []raft.NodeID
	if !opts.Join {
		for id := range opts.Peers {
			bootstrap = append(bootstrap, id)
		}
	}
	n := &Node{
		opts: opts, inbox: make(chan func(), 1024), stop: make(chan struct{}), done: make(chan struct{}),
		peers: map[raft.NodeID]string{}, senders: map[raft.NodeID]chan []raft.Message{},
		client: &http.Client{Timeout: 3 * time.Second},
	}
	for id, addr := range opts.Peers {
		n.peers[id] = addr
	}
	n.srv, err = server.New(server.Options{
		ID: opts.ID, Peers: bootstrap, Storage: store, Rand: rand.New(rand.NewSource(time.Now().UnixNano())),
		ElectionTick: 10, HeartbeatTick: 2, TickMs: opts.TickMs, SnapshotEvery: 1024,
		OnConfChange: n.onConfChange,
	})
	if err != nil {
		return nil, err
	}
	n.ln = opts.Listener
	if n.ln == nil {
		if n.ln, err = net.Listen("tcp", opts.Peers[opts.ID]); err != nil {
			return nil, err
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", n.handleRaft)
	mux.HandleFunc("POST /v1/do", n.handleDo)
	mux.HandleFunc("GET /v1/status", n.handleStatus)
	mux.HandleFunc("GET /v1/watch", n.handleWatch)
	mux.HandleFunc("POST /v1/members", n.handleMembers)
	mux.HandleFunc("POST /v1/leader", n.handleTransfer)
	n.httpSrv = &http.Server{Handler: guard(mux, n.knownHost), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	go n.loop()
	go func() {
		if err := n.httpSrv.Serve(n.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			opts.Logf("node %d: http: %v", opts.ID, err)
		}
	}()
	return n, nil
}

// knownHost reports whether host (lower case, no port) is the host part of a current member's address.
func (n *Node) knownHost(host string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, addr := range n.peers {
		if h, _, err := net.SplitHostPort(addr); err == nil && strings.EqualFold(strings.TrimSuffix(h, "."), host) {
			return true
		}
	}
	return false
}

// Addr is the address the node listens on.
func (n *Node) Addr() string { return n.ln.Addr().String() }

// Close stops the node. Its data directory stays, so it can be restarted.
func (n *Node) Close() {
	n.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		close(n.stop)
		<-n.done
		_ = n.httpSrv.Shutdown(ctx)
		n.mu.Lock()
		for id, ch := range n.senders {
			close(ch)
			delete(n.senders, id)
		}
		n.mu.Unlock()
		n.wg.Wait()
	})
}

func (n *Node) loop() {
	defer close(n.done)
	t := time.NewTicker(time.Duration(n.opts.TickMs) * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			n.srv.Close()
			return
		case <-t.C:
			n.srv.Tick()
		case fn := <-n.inbox:
			fn()
		}
		n.dispatch(n.srv.Messages())
	}
}

// exec runs fn on the loop goroutine.
func (n *Node) exec(fn func()) error {
	select {
	case n.inbox <- fn:
		return nil
	case <-n.stop:
		return errors.New("node stopped")
	}
}

func (n *Node) onConfChange(cc raft.ConfChange) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if cc.Op == raft.AddNode && len(cc.Context) > 0 {
		n.peers[cc.Node] = string(cc.Context)
	}
	verb := "added"
	if cc.Op == raft.RemoveNode {
		verb = "removed"
	}
	n.opts.Logf("node %d: membership change applied: node %d %s", n.opts.ID, cc.Node, verb)
}

// ---- outgoing Raft traffic ----

func (n *Node) dispatch(msgs []raft.Message) {
	if len(msgs) == 0 {
		return
	}
	byPeer := map[raft.NodeID][]raft.Message{}
	for _, m := range msgs {
		byPeer[m.To] = append(byPeer[m.To], m)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for to, batch := range byPeer {
		ch, ok := n.senders[to]
		if !ok {
			ch = make(chan []raft.Message, 256)
			n.senders[to] = ch
			n.wg.Add(1)
			go n.sendLoop(to, ch)
		}
		select {
		case ch <- batch:
		default: // peer is slow or down: drop, Raft retransmits
		}
	}
}

func (n *Node) sendLoop(to raft.NodeID, ch chan []raft.Message) {
	defer n.wg.Done()
	for batch := range ch {
		n.mu.Lock()
		addr := n.peers[to]
		n.mu.Unlock()
		if addr == "" {
			continue
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(batch); err != nil {
			continue
		}
		resp, err := n.client.Post("http://"+addr+"/raft", "application/octet-stream", &buf)
		if err != nil {
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

// ---- HTTP handlers ----

func (n *Node) handleRaft(w http.ResponseWriter, r *http.Request) {
	var msgs []raft.Message
	if err := gob.NewDecoder(http.MaxBytesReader(w, r.Body, maxRaftBody)).Decode(&msgs); err != nil {
		http.Error(w, "bad message", http.StatusBadRequest)
		return
	}
	_ = n.exec(func() {
		for _, m := range msgs {
			if m.To == n.opts.ID {
				n.srv.Step(m)
			}
		}
	})
	w.WriteHeader(http.StatusNoContent)
}

// DoResponse is the JSON answer of POST /v1/do.
type DoResponse struct {
	Result kv.Result `json:"result"`
	Error  string    `json:"error,omitempty"`
	Leader string    `json:"leader,omitempty"` // leader address, when this node is not the leader
}

func (n *Node) handleDo(w http.ResponseWriter, r *http.Request) {
	var req kv.Request
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxClientBody)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, DoResponse{Error: "bad request"})
		return
	}
	ch := make(chan DoResponse, 1)
	err := n.exec(func() {
		n.srv.Submit(req, func(res kv.Result, err error) {
			out := DoResponse{Result: res}
			if err != nil {
				out.Error = err.Error()
				var nl server.NotLeaderError
				if errors.As(err, &nl) {
					out.Error = "not leader"
					n.mu.Lock()
					out.Leader = n.peers[nl.Leader]
					n.mu.Unlock()
				}
			}
			ch <- out
		})
	})
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, DoResponse{Error: err.Error()})
		return
	}
	select {
	case out := <-ch:
		code := http.StatusOK
		if out.Error != "" {
			code = http.StatusServiceUnavailable
			if out.Error == server.ErrBad.Error() {
				code = http.StatusBadRequest
			}
		}
		writeJSON(w, code, out)
	case <-time.After(requestWait):
		writeJSON(w, http.StatusGatewayTimeout, DoResponse{Error: "timed out waiting for the cluster; retry"})
	case <-r.Context().Done():
	}
}

// Status is the JSON answer of GET /v1/status.
type Status struct {
	ID        raft.NodeID   `json:"id"`
	State     string        `json:"state"`
	Term      uint64        `json:"term"`
	Leader    raft.NodeID   `json:"leader"`
	Commit    uint64        `json:"commit"`
	Applied   uint64        `json:"applied"`
	LastIndex uint64        `json:"lastIndex"`
	SnapIndex uint64        `json:"snapIndex"`
	Voters    []raft.NodeID `json:"voters"`
	Revision  uint64        `json:"revision"`
	Keys      int           `json:"keys"`
}

func (n *Node) handleStatus(w http.ResponseWriter, r *http.Request) {
	ch := make(chan Status, 1)
	if err := n.exec(func() {
		st := n.srv.Node().Status()
		ch <- Status{ID: st.ID, State: st.State.String(), Term: st.Term, Leader: st.Lead, Commit: st.Commit,
			Applied: st.Applied, LastIndex: st.LastIndex, SnapIndex: st.SnapIndex, Voters: st.Config.Voters,
			Revision: n.srv.Store().Rev(), Keys: len(n.srv.Store().KVs())}
	}); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, <-ch)
}

// handleWatch streams events as newline-delimited JSON. Query: key, prefix=1,
// rev (first revision to send; default: only future events).
func (n *Node) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	q := r.URL.Query()
	rev, _ := strconv.ParseUint(q.Get("rev"), 10, 64)
	n.mu.Lock()
	if n.watches >= maxWatchers {
		n.mu.Unlock()
		http.Error(w, "too many watchers", http.StatusTooManyRequests)
		return
	}
	n.watches++
	n.mu.Unlock()
	defer func() { n.mu.Lock(); n.watches--; n.mu.Unlock() }()

	events := make(chan kv.Event, watchBuffer)
	closed := make(chan error, 1)
	idCh := make(chan int, 1)
	var overflow bool
	wt := &server.Watcher{Key: q.Get("key"), Prefix: q.Get("prefix") == "1", NextRev: rev}
	wt.Notify = func(ev kv.Event) {
		select {
		case events <- ev:
		default:
			if !overflow {
				overflow = true
				n.srv.CancelWatch(wt.ID)
				notify(closed, errors.New("watcher too slow; reconnect from the last revision"))
			}
		}
	}
	wt.Closed = func(err error) { notify(closed, err) }
	if err := n.exec(func() {
		id, err := n.srv.Watch(wt)
		if err != nil {
			notify(closed, err)
			id = 0
		}
		idCh <- id
	}); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	id := <-idCh
	defer func() {
		if id != 0 {
			_ = n.exec(func() { n.srv.CancelWatch(id) })
		}
	}()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	enc := json.NewEncoder(w)
	for {
		select {
		case ev := <-events:
			if enc.Encode(ev) != nil {
				return
			}
			flusher.Flush()
		case err := <-closed:
			_ = enc.Encode(map[string]string{"error": err.Error()})
			return
		case <-r.Context().Done():
			return
		case <-n.stop:
			return
		}
	}
}

// MembersRequest is the body of POST /v1/members.
type MembersRequest struct {
	Op   string      `json:"op"` // add or remove
	ID   raft.NodeID `json:"id"`
	Addr string      `json:"addr,omitempty"`
}

func (n *Node) handleMembers(w http.ResponseWriter, r *http.Request) {
	var mr MembersRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxClientBody)).Decode(&mr); err != nil || mr.ID == raft.None {
		writeJSON(w, http.StatusBadRequest, DoResponse{Error: "bad request"})
		return
	}
	cc := raft.ConfChange{Node: mr.ID}
	switch mr.Op {
	case "add":
		if _, _, err := net.SplitHostPort(mr.Addr); err != nil {
			writeJSON(w, http.StatusBadRequest, DoResponse{Error: "addr must be host:port"})
			return
		}
		cc.Op, cc.Context = raft.AddNode, []byte(mr.Addr)
	case "remove":
		cc.Op = raft.RemoveNode
	default:
		writeJSON(w, http.StatusBadRequest, DoResponse{Error: "op must be add or remove"})
		return
	}
	ch := make(chan DoResponse, 1)
	if err := n.exec(func() {
		n.srv.ProposeConfChange(cc, func(_ kv.Result, err error) {
			out := DoResponse{}
			if err != nil {
				out.Error = err.Error()
			}
			ch <- out
		})
	}); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, DoResponse{Error: err.Error()})
		return
	}
	select {
	case out := <-ch:
		code := http.StatusOK
		if out.Error != "" {
			code = http.StatusConflict
		}
		writeJSON(w, code, out)
	case <-time.After(requestWait):
		writeJSON(w, http.StatusGatewayTimeout, DoResponse{Error: "timed out"})
	}
}

// TransferRequest is the body of POST /v1/leader: hand leadership to To.
type TransferRequest struct {
	To raft.NodeID `json:"to"`
}

// handleTransfer asks this node, which must be the leader, to hand
// leadership to another voter, and answers once that voter leads (or after
// requestWait).
func (n *Node) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var tr TransferRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxClientBody)).Decode(&tr); err != nil || tr.To == raft.None {
		writeJSON(w, http.StatusBadRequest, DoResponse{Error: "bad request"})
		return
	}
	errc := make(chan error, 1)
	if err := n.exec(func() { errc <- n.srv.TransferLeadership(tr.To) }); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, DoResponse{Error: err.Error()})
		return
	}
	if err := <-errc; err != nil {
		writeJSON(w, http.StatusConflict, DoResponse{Error: err.Error()})
		return
	}
	deadline := time.Now().Add(requestWait)
	for time.Now().Before(deadline) {
		lead := make(chan raft.NodeID, 1)
		if err := n.exec(func() { lead <- n.srv.Node().Leader() }); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, DoResponse{Error: err.Error()})
			return
		}
		if <-lead == tr.To {
			writeJSON(w, http.StatusOK, DoResponse{})
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	writeJSON(w, http.StatusGatewayTimeout, DoResponse{Error: "timed out waiting for the new leader"})
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// notify sends without blocking the Raft loop.
func notify(ch chan error, err error) {
	select {
	case ch <- err:
	default:
	}
}
