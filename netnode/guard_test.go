package netnode

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vincentwesley/raftkeep/raft"
)

func TestGuardRefusesWhatABrowserCanSendCrossSite(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h := guard(ok, func(string) bool { return false })
	cases := []struct {
		name, method, path, ctype, site string
		want                            int
	}{
		{"CLI do", "POST", "/v1/do", "application/json", "", 204},
		{"JSON with charset", "POST", "/v1/members", "application/json; charset=utf-8", "", 204},
		{"peer raft", "POST", "/raft", "application/octet-stream", "", 204},
		{"status read", "GET", "/v1/status", "", "", 204},
		{"same-origin page", "POST", "/v1/do", "application/json", "same-origin", 204},
		{"form post from a page", "POST", "/v1/do", "application/x-www-form-urlencoded", "", 415},
		{"text/plain from a page", "POST", "/v1/members", "text/plain", "", 415},
		{"no content type", "POST", "/v1/do", "", "", 415},
		{"raft as JSON", "POST", "/raft", "application/json", "", 415},
		{"cross-site POST", "POST", "/v1/do", "application/json", "cross-site", 403},
		{"same-site POST", "POST", "/v1/members", "application/json", "same-site", 403},
		{"cross-site watch", "GET", "/v1/watch", "", "cross-site", 403},
	}
	for _, c := range cases {
		r := httptest.NewRequest(c.method, c.path, strings.NewReader("{}"))
		r.Host = "127.0.0.1:7001"
		if c.ctype != "" {
			r.Header.Set("Content-Type", c.ctype)
		}
		if c.site != "" {
			r.Header.Set("Sec-Fetch-Site", c.site)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s: got %d, want %d", c.name, w.Code, c.want)
		}
	}
}

func TestGuardRefusesUnknownHostNames(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	members := map[string]bool{"node2.lan": true}
	h := guard(ok, func(host string) bool { return members[host] })
	cases := []struct {
		host string
		want int
	}{
		{"127.0.0.1:7001", 204},
		{"10.0.0.5:7001", 204},
		{"[::1]:7001", 204},
		{"localhost:7001", 204},
		{"LocalHost:7001", 204},
		{"demo.localhost:7001", 204},
		{"node2.lan:7002", 204},
		{"NODE2.LAN.:7002", 204},
		{"", 204},
		{"evil.example:7001", 421},
		{"localhost.evil.example:7001", 421},
		{"127.0.0.1.nip.io:7001", 421},
		{"node2.lan.evil.example:7002", 421},
		{"evil.example", 421},
	}
	for _, c := range cases {
		r := httptest.NewRequest("GET", "/v1/status", nil)
		r.Host = c.host
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("Host %q: got %d, want %d", c.host, w.Code, c.want)
		}
	}
}

func TestNodeKnowsMemberHostNames(t *testing.T) {
	n := &Node{peers: map[raft.NodeID]string{1: "127.0.0.1:7001", 2: "Node2.lan:7002", 3: "bad-address"}}
	for host, want := range map[string]bool{"node2.lan": true, "127.0.0.1": true, "node3.lan": false, "bad-address": false} {
		if got := n.knownHost(host); got != want {
			t.Errorf("knownHost(%q) = %v, want %v", host, got, want)
		}
	}
}
