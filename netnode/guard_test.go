package netnode

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGuardRefusesWhatABrowserCanSendCrossSite(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h := guard(ok)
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
