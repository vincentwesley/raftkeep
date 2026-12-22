package netnode

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/vincentwesley/raftkeep/kv"
)

// Client talks to a cluster over HTTP. It follows leader hints and retries
// with the same ClientID and Seq, so each request takes effect at most once.
// A Client is safe for concurrent use, but it sends one request at a time.
type Client struct {
	endpoints []string
	http      *http.Client
	mu        sync.Mutex
	id        uint64
	seq       uint64
	next      string
}

// NewClient returns a client for the given host:port endpoints.
func NewClient(endpoints []string) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("no endpoints")
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	id := binary.BigEndian.Uint64(b[:]) | 1 // never zero
	return &Client{endpoints: endpoints, http: &http.Client{Timeout: requestWait + 2*time.Second}, id: id}, nil
}

// Do runs one command, retrying until ctx ends.
func (c *Client) Do(ctx context.Context, req kv.Request) (kv.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	req.ClientID, req.Seq = c.id, c.seq
	body, err := json.Marshal(req)
	if err != nil {
		return kv.Result{}, err
	}
	backoff := 50 * time.Millisecond
	var lastErr error
	for attempt := 0; ; attempt++ {
		target := c.next
		if target == "" {
			target = c.endpoints[attempt%len(c.endpoints)]
		}
		out, err := c.post(ctx, target, body)
		switch {
		case err == nil && out.Error == "":
			c.next = target
			return out.Result, nil
		case err == nil && out.Error == "not leader" && out.Leader != "" && out.Leader != target:
			c.next = out.Leader
			continue
		case err == nil && out.Error == "bad request":
			return kv.Result{}, errors.New("bad request")
		case err == nil:
			lastErr = errors.New(out.Error)
		default:
			lastErr = err
		}
		c.next = ""
		select {
		case <-ctx.Done():
			return kv.Result{}, fmt.Errorf("giving up: %w (last error: %v)", ctx.Err(), lastErr)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 500*time.Millisecond)
	}
}

func (c *Client) post(ctx context.Context, addr string, body []byte) (DoResponse, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/do", bytes.NewReader(body))
	if err != nil {
		return DoResponse{}, err
	}
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(r)
	if err != nil {
		return DoResponse{}, err
	}
	defer resp.Body.Close()
	var out DoResponse
	if err := json.NewDecoder(http.MaxBytesReader(nil, resp.Body, 16<<20)).Decode(&out); err != nil {
		return DoResponse{}, err
	}
	return out, nil
}
