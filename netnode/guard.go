package netnode

import (
	"mime"
	"net/http"
)

// guard turns away requests that a web page on another site could make the browser send.
//
// The API has no login: it trusts whoever can reach the port. A page the user has open can still reach a node on
// localhost or the LAN through the browser, and a "simple" cross-site POST (text/plain or a form) is sent without
// asking the server first. So:
//   - a request the browser marks as coming from another site (Sec-Fetch-Site) is refused, and
//   - a POST must carry the content type our own clients send (application/json, or application/octet-stream for
//     /raft). Browsers can't send those cross-site without a CORS preflight, which this server never approves.
//
// Requests from the raftkeep CLI, the Go client, other nodes and curl send no Sec-Fetch-Site header and pass.
func guard(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
