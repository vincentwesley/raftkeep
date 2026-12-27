// Command raftkeep runs Raftkeep nodes, talks to a cluster, and runs the
// fault-injection checks. Run "raftkeep help" for usage.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/vincentwesley/raftkeep/kv"
	"github.com/vincentwesley/raftkeep/netnode"
	"github.com/vincentwesley/raftkeep/raft"
	"github.com/vincentwesley/raftkeep/sim"
)

// version is set at build time with -ldflags "-X main.version=v0.1.0".
var version = "dev"

const usage = `raftkeep: a small replicated key-value store and lock service built on Raft.
By Vin, Vin's Atelier. Provided as is, with no warranty.

Run a cluster:
  raftkeep local [-data DIR]                     three nodes in this process on 127.0.0.1:7001-7003
  raftkeep serve -id N -peers 1=HOST:PORT,... -data DIR [-join]

Talk to it (default endpoints 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003, or -endpoints):
  raftkeep put KEY VALUE        raftkeep get KEY            raftkeep del KEY
  raftkeep cas KEY OLD NEW      raftkeep range PREFIX       raftkeep watch PREFIX [-rev N]
  raftkeep session-new [-ttl 10s]   raftkeep keepalive SESSION
  raftkeep lock NAME SESSION    raftkeep unlock NAME SESSION TOKEN
  raftkeep put-fenced KEY VALUE LOCK TOKEN
  raftkeep status               raftkeep members add ID HOST:PORT | members remove ID
  raftkeep transfer ID          hand leadership to node ID (for maintenance on the leader)

Check it:
  raftkeep check [-report FILE]          run the fixed-seed fault-injection suites CI runs
  raftkeep check -from S -count N [-nodes 3] [-membership] [-transfers] [-duplicate]
  raftkeep sim -seed S [-nodes N] [-membership] [-transfers] [-duplicate]
                                         narrate one simulated run (CI seeds use their suite's settings)

  raftkeep version
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "help", "-h", "--help":
		fmt.Print(usage)
	case "version":
		fmt.Println("raftkeep", version)
	case "check":
		err = runCheck(args)
	case "sim":
		err = runSim(args)
	case "serve":
		err = runServe(args)
	case "local":
		err = runLocal(args)
	case "status":
		err = runStatus(args)
	case "watch":
		err = runWatch(args)
	case "members":
		err = runMembers(args)
	case "transfer":
		err = runTransfer(args)
	default:
		err = runClient(cmd, args)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftkeep:", err)
		os.Exit(1)
	}
}

// parseArgs parses flags that may come before, between or after the
// positional arguments; fs.Args() then holds just the positional ones.
func parseArgs(fs *flag.FlagSet, args []string) {
	var pos []string
	for {
		_ = fs.Parse(args) // ExitOnError: never returns an error
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	_ = fs.Parse(pos) // no flags left; this just stores the positional arguments
}

// ---- checks ----

func runCheck(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	report := fs.String("report", "", "also write the Markdown summary to this file (appends)")
	from := fs.Int64("from", 0, "first seed of a custom run (default: run the CI suites)")
	count := fs.Int("count", 100, "number of seeds in a custom run")
	nodes := fs.Int("nodes", 3, "nodes in a custom run")
	membership := fs.Bool("membership", false, "add membership changes to a custom run")
	transfers := fs.Bool("transfers", false, "add leadership transfers to a custom run")
	duplicate := fs.Bool("duplicate", false, "let the network deliver some messages twice in a custom run")
	parseArgs(fs, args)
	suites := sim.CISuites
	if *from != 0 {
		n, m, t, d := *nodes, *membership, *transfers, *duplicate
		suites = []sim.Suite{{Name: fmt.Sprintf("custom, %d nodes, membership=%v, transfers=%v, duplicate=%v", n, m, t, d),
			FirstSeed: *from, Count: *count,
			Configure: func(c *sim.Config) { c.Nodes, c.Membership, c.Transfers, c.Duplicate = n, m, t, d }}}
	}
	start := time.Now()
	var reps []sim.SuiteReport
	failed := 0
	for _, su := range suites {
		fmt.Fprintf(os.Stderr, "running %q, seeds %d to %d...\n", su.Name, su.FirstSeed, su.FirstSeed+int64(su.Count)-1)
		rep := sim.RunSuite(su, func(r sim.Result) {
			if !r.OK() {
				fmt.Fprintln(os.Stderr, "  FAIL", r.Summary())
			}
		})
		failed += rep.Failed
		reps = append(reps, rep)
	}
	md := sim.Markdown(reps) + fmt.Sprintf("\nWall time: %s. Reproduce any run with `raftkeep sim -seed S`.\n", time.Since(start).Round(time.Millisecond))
	fmt.Print(md)
	if *report != "" {
		f, err := os.OpenFile(*report, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err := f.WriteString("## Raftkeep fault-injection check\n\n" + md); err != nil {
			return err
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d runs failed", failed)
	}
	return nil
}

func runSim(args []string) error {
	fs := flag.NewFlagSet("sim", flag.ExitOnError)
	seed := fs.Int64("seed", 1, "seed")
	nodes := fs.Int("nodes", 0, "initial nodes (default: as in the CI suite that owns the seed, else 3)")
	membership := fs.Bool("membership", false, "random membership changes (default: as in the CI suite that owns the seed)")
	transfers := fs.Bool("transfers", false, "random leadership transfers (default: as in the CI suite that owns the seed)")
	duplicate := fs.Bool("duplicate", false, "duplicated messages (default: as in the CI suite that owns the seed)")
	parseArgs(fs, args)
	cfg := sim.DefaultConfig(*seed)
	for _, su := range sim.CISuites {
		if *seed >= su.FirstSeed && *seed < su.FirstSeed+int64(su.Count) {
			su.Configure(&cfg)
		}
	}
	if *nodes > 0 {
		cfg.Nodes = *nodes
	}
	if *membership {
		cfg.Membership = true
	}
	if *transfers {
		cfg.Transfers = true
	}
	if *duplicate {
		cfg.Duplicate = true
	}
	cfg.Track = true
	r, lines := sim.RunNarrated(cfg)
	for _, l := range lines {
		fmt.Printf("%6dms  %s\n", l.At, l.Text)
	}
	fmt.Println(r.Summary())
	for _, v := range r.Violations {
		fmt.Println("  violation:", v)
	}
	if !r.KV.OK {
		fmt.Println("  kv:", r.KV.Detail)
	}
	if !r.Locks.OK {
		fmt.Println("  locks:", r.Locks.Detail)
	}
	if !r.OK() {
		return errors.New("checks failed")
	}
	return nil
}

// ---- running nodes ----

func parsePeers(s string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || n == 0 {
			return nil, fmt.Errorf("bad peer %q (want ID=HOST:PORT)", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("bad address in %q: %v", part, err)
		}
		peers[raft.NodeID(n)] = addr
	}
	return peers, nil
}

func warnIfExposed(addr string) {
	host, _, _ := net.SplitHostPort(addr)
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		fmt.Fprintf(os.Stderr, "warning: %s is not a loopback address. Raftkeep has no authentication or TLS: only use it on a network you trust.\n", addr)
	}
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	id := fs.Uint64("id", 0, "this node's ID")
	peersFlag := fs.String("peers", "", "every initial member as ID=HOST:PORT, comma-separated (include this node)")
	data := fs.String("data", "", "data directory")
	join := fs.Bool("join", false, "start empty and wait to be added to an existing cluster")
	tick := fs.Int64("tick", 50, "tick length in ms")
	parseArgs(fs, args)
	if *id == 0 || *peersFlag == "" || *data == "" {
		return errors.New("serve needs -id, -peers and -data")
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	if _, ok := peers[raft.NodeID(*id)]; !ok {
		return fmt.Errorf("-peers has no address for node %d", *id)
	}
	warnIfExposed(peers[raft.NodeID(*id)])
	n, err := netnode.Start(netnode.Options{ID: raft.NodeID(*id), Peers: peers, Join: *join, DataDir: *data, TickMs: *tick})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "node %d listening on %s (data in %s). Ctrl-C to stop.\n", *id, n.Addr(), *data)
	waitForInterrupt()
	n.Close()
	return nil
}

func runLocal(args []string) error {
	fs := flag.NewFlagSet("local", flag.ExitOnError)
	data := fs.String("data", "raftkeep-data", "parent directory for the three nodes' data")
	port := fs.Int("port", 7001, "first port (uses three consecutive ports)")
	parseArgs(fs, args)
	peers := map[raft.NodeID]string{}
	for i := 0; i < 3; i++ {
		peers[raft.NodeID(i+1)] = fmt.Sprintf("127.0.0.1:%d", *port+i)
	}
	var nodes []*netnode.Node
	for i := 1; i <= 3; i++ {
		n, err := netnode.Start(netnode.Options{ID: raft.NodeID(i), Peers: peers, DataDir: filepath.Join(*data, fmt.Sprintf("node%d", i))})
		if err != nil {
			for _, m := range nodes {
				m.Close()
			}
			return err
		}
		nodes = append(nodes, n)
	}
	fmt.Fprintf(os.Stderr, "three nodes running on 127.0.0.1:%d-%d (data in %s). Try: raftkeep put hello world\nCtrl-C to stop.\n", *port, *port+2, *data)
	waitForInterrupt()
	for _, n := range nodes {
		n.Close()
	}
	return nil
}

func waitForInterrupt() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	<-ch
}

// ---- client commands ----

func endpointsFlag(fs *flag.FlagSet) *string {
	def := os.Getenv("RAFTKEEP_ENDPOINTS")
	if def == "" {
		def = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
	}
	return fs.String("endpoints", def, "comma-separated HOST:PORT list (or set RAFTKEEP_ENDPOINTS)")
}

func splitEndpoints(s string) []string {
	var out []string
	for _, e := range strings.Split(s, ",") {
		if e = strings.TrimSpace(e); e != "" {
			out = append(out, e)
		}
	}
	return out
}

func runClient(cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	eps := endpointsFlag(fs)
	ttl := fs.Duration("ttl", 10*time.Second, "session TTL (session-new)")
	timeout := fs.Duration("timeout", 15*time.Second, "how long to keep retrying")
	parseArgs(fs, args)
	a := fs.Args()
	need := func(n int) error {
		if len(a) != n {
			return fmt.Errorf("%s needs %d arguments (see raftkeep help)", cmd, n)
		}
		return nil
	}
	u64 := func(s string) uint64 { v, _ := strconv.ParseUint(s, 10, 64); return v }
	var req kv.Request
	var err error
	switch cmd {
	case "put":
		err, req = need(2), kv.Request{Op: kv.OpPut}
		if err == nil {
			req.Key, req.Value = a[0], a[1]
		}
	case "put-fenced":
		err, req = need(4), kv.Request{Op: kv.OpPut}
		if err == nil {
			req.Key, req.Value, req.Lock, req.Token = a[0], a[1], a[2], u64(a[3])
		}
	case "get", "del":
		err, req = need(1), kv.Request{Op: kv.OpGet}
		if cmd == "del" {
			req.Op = kv.OpDelete
		}
		if err == nil {
			req.Key = a[0]
		}
	case "cas":
		err, req = need(3), kv.Request{Op: kv.OpCAS}
		if err == nil {
			req.Key, req.Expect, req.Value = a[0], a[1], a[2]
		}
	case "range":
		req = kv.Request{Op: kv.OpRange}
		if len(a) > 0 {
			req.Key = a[0]
		}
	case "session-new":
		req = kv.Request{Op: kv.OpSessionNew, TTL: ttl.Milliseconds()}
	case "keepalive":
		err, req = need(1), kv.Request{Op: kv.OpKeepAlive}
		if err == nil {
			req.Session = u64(a[0])
		}
	case "session-close":
		err, req = need(1), kv.Request{Op: kv.OpSessionClose}
		if err == nil {
			req.Session = u64(a[0])
		}
	case "lock":
		err, req = need(2), kv.Request{Op: kv.OpLock}
		if err == nil {
			req.Lock, req.Session = a[0], u64(a[1])
		}
	case "unlock":
		err, req = need(3), kv.Request{Op: kv.OpUnlock}
		if err == nil {
			req.Lock, req.Session, req.Token = a[0], u64(a[1]), u64(a[2])
		}
	case "lock-status":
		err, req = need(1), kv.Request{Op: kv.OpLockStatus}
		if err == nil {
			req.Lock = a[0]
		}
	default:
		fmt.Print(usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		return err
	}
	c, err := netnode.NewClient(splitEndpoints(*eps))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	res, err := c.Do(ctx, req)
	if err != nil {
		return err
	}
	if err := printJSON(res); err != nil {
		return err
	}
	if res.Err != "" {
		return errors.New(res.Err)
	}
	return nil
}

func printJSON(v interface{}) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	eps := endpointsFlag(fs)
	parseArgs(fs, args)
	hc := &http.Client{Timeout: 2 * time.Second}
	var rows []string
	for _, ep := range splitEndpoints(*eps) {
		resp, err := hc.Get("http://" + ep + "/v1/status")
		if err != nil {
			rows = append(rows, fmt.Sprintf("%-22s unreachable", ep))
			continue
		}
		var st netnode.Status
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&st)
		resp.Body.Close()
		if err != nil {
			rows = append(rows, fmt.Sprintf("%-22s bad answer: %v", ep, err))
			continue
		}
		rows = append(rows, fmt.Sprintf("%-22s node %d  %-13s term %-4d leader %-3d commit %-6d applied %-6d voters %v  rev %d  keys %d",
			ep, st.ID, st.State, st.Term, st.Leader, st.Commit, st.Applied, st.Voters, st.Revision, st.Keys))
	}
	sort.Strings(rows)
	fmt.Println(strings.Join(rows, "\n"))
	return nil
}

func runWatch(args []string) error {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	eps := endpointsFlag(fs)
	rev := fs.Uint64("rev", 0, "first revision to show (default: only new events)")
	parseArgs(fs, args)
	prefix := ""
	if fs.NArg() > 0 {
		prefix = fs.Arg(0)
	}
	next := *rev
	for {
		for _, ep := range splitEndpoints(*eps) {
			q := url.Values{"key": {prefix}, "prefix": {"1"}}
			if next > 0 {
				q.Set("rev", strconv.FormatUint(next, 10))
			}
			resp, err := http.Get("http://" + ep + "/v1/watch?" + q.Encode())
			if err != nil {
				continue
			}
			sc := bufio.NewScanner(resp.Body)
			for sc.Scan() {
				var ev kv.Event
				if json.Unmarshal(sc.Bytes(), &ev) == nil && ev.Rev > 0 {
					fmt.Printf("rev %d  %s  %s  %s\n", ev.Rev, ev.Type, ev.Key, ev.Value)
					next = ev.Rev + 1
				} else {
					fmt.Fprintln(os.Stderr, "watch:", sc.Text())
				}
			}
			resp.Body.Close()
			fmt.Fprintf(os.Stderr, "watch stream from %s ended; reconnecting from rev %d\n", ep, next)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func runMembers(args []string) error {
	fs := flag.NewFlagSet("members", flag.ExitOnError)
	eps := endpointsFlag(fs)
	parseArgs(fs, args)
	a := fs.Args()
	if len(a) < 2 || (a[0] == "add" && len(a) != 3) || (a[0] != "add" && a[0] != "remove") {
		return errors.New("usage: raftkeep members add ID HOST:PORT | members remove ID")
	}
	id, err := strconv.ParseUint(a[1], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("bad node ID %q", a[1])
	}
	body := netnode.MembersRequest{Op: a[0], ID: raft.NodeID(id)}
	if a[0] == "add" {
		body.Addr = a[2]
	}
	b, _ := json.Marshal(body)
	hc := &http.Client{Timeout: 15 * time.Second}
	// The request must reach the leader; try each endpoint.
	var last string
	for _, ep := range splitEndpoints(*eps) {
		resp, err := hc.Post("http://"+ep+"/v1/members", "application/json", strings.NewReader(string(b)))
		if err != nil {
			last = err.Error()
			continue
		}
		var out netnode.DoResponse
		_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out)
		resp.Body.Close()
		if out.Error == "" && resp.StatusCode == http.StatusOK {
			fmt.Println("membership change committed")
			return nil
		}
		last = out.Error
	}
	return fmt.Errorf("membership change failed: %s", last)
}

func runTransfer(args []string) error {
	fs := flag.NewFlagSet("transfer", flag.ExitOnError)
	eps := endpointsFlag(fs)
	parseArgs(fs, args)
	a := fs.Args()
	if len(a) != 1 {
		return errors.New("usage: raftkeep transfer ID")
	}
	id, err := strconv.ParseUint(a[0], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("bad node ID %q", a[0])
	}
	b, _ := json.Marshal(netnode.TransferRequest{To: raft.NodeID(id)})
	hc := &http.Client{Timeout: 15 * time.Second}
	// Only the leader can hand over; try each endpoint.
	var last string
	for _, ep := range splitEndpoints(*eps) {
		resp, err := hc.Post("http://"+ep+"/v1/leader", "application/json", strings.NewReader(string(b)))
		if err != nil {
			last = err.Error()
			continue
		}
		var out netnode.DoResponse
		_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out)
		resp.Body.Close()
		if out.Error == "" && resp.StatusCode == http.StatusOK {
			fmt.Printf("node %d is the leader now\n", id)
			return nil
		}
		last = out.Error
	}
	return fmt.Errorf("leadership transfer failed: %s", last)
}
