package netnode

import (
	"mime"
	"net"
	"net/http"
	"strings"
)

// guard turns away requests that a web page on another site could make the browser send.
//
// The API has no login: it trusts whoever can reach the port. A page the user has open can still reach a node on
// localhost or the LAN through the browser, and a "simple" cross-site POST (text/plain or a form) is sent without
// asking the server first. So:
//
//   - a request the browser marks as coming from another site (Sec-Fetch-Site) is refused,
//   - a POST must carry the content type our own clients send (application/json, or application/octet-stream for
//     /raft). Browsers can't send those cross-site without a CORS preflight, which this server never approves, and
//   - the Host header must be an IP address, localhost, or the host name of a cluster member (knownHost). This stops
//     DNS rebinding: a page on a site the attacker controls can point that site's name at 127.0.0.1 and then talk
//     to the node as "same-origin", but the browser still sends the attacker's name in Host, so it is refused here.
//
// Requests from the raftkeep CLI, the Go client, other nodes and curl send no Sec-Fetch-Site header and pass.
func guard(h http.Handler, knownHost func(host string) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hostAllowed(r.Host, knownHost) {
			http.Error(w, "unknown Host: use an IP address, localhost or a cluster member's address", http.StatusMisdirectedRequest)
			return
		}
		switch r.Header.Get("Sec-Fetch-Site") {
		case "", "same-origin", "none":
		default:
			http.Error(w, "cross-site request refused", http.StatusForbidden)
			return
		}
		if r.Method == http.MethodPost {
			want := "application/json"
			if r.URL.Path == "/raft" {
				want = "application/octet-stream"
			}
			if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != want {
				http.Error(w, "Content-Type must be "+want, http.StatusUnsupportedMediaType)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}

// hostAllowed reports whether a request's Host header names this machine in a way a rebinding attack can't fake:
// an IP literal, localhost (or a *.localhost name, which browsers resolve to loopback themselves), or a host name
// that appears in the cluster's member addresses. An empty Host (HTTP/1.0 tools) is allowed: browsers always send one.
func hostAllowed(hostport string, knownHost func(host string) bool) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(strings.Trim(host, "[]")), ".")
	switch {
	case host == "":
		return true
	case net.ParseIP(host) != nil:
		return true
	case host == "localhost" || strings.HasSuffix(host, ".localhost"):
		return true
	}
	return knownHost != nil && knownHost(host)
}
