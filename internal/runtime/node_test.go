package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type capturedRequest struct {
	Method        string
	Path          string
	UserAgent     string
	Authorization string
	Idempotency   string
	Fence         string
	ContentType   string
	Body          map[string]any
}

type testServer struct {
	mu       sync.Mutex
	requests []capturedRequest
	status   int
	respond  func(w http.ResponseWriter, r *http.Request)
}

func (s *testServer) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		s.mu.Lock()
		s.requests = append(s.requests, capturedRequest{
			Method:        r.Method,
			Path:          r.URL.Path,
			UserAgent:     r.Header.Get("User-Agent"),
			Authorization: r.Header.Get("Authorization"),
			Idempotency:   r.Header.Get("Idempotency-Key"),
			Fence:         r.Header.Get("X-Fence-Token"),
			ContentType:   r.Header.Get("Content-Type"),
			Body:          body,
		})
		s.mu.Unlock()
		if s.respond != nil {
			s.respond(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(s.status)
		if s.status == http.StatusOK {
			_, _ = w.Write([]byte(`{"id":"att_01","schema_version":"1.0","revision":2,"created_at":"2026-11-24T00:00:00Z","updated_at":"2026-11-24T00:00:00Z","job_id":"job_01","system_id":"sys_01","fence_token":7,"lease_expires_at_ms":123,"handoff_mode":"jit_ephemeral","isolation_class":"container","estimated_units":1,"state":"running"}`))
		} else {
			_, _ = w.Write([]byte(`{"id":"att_01","state":"accepted"}`))
		}
	})
}

const (
	testNodeResponseBytes = 1 << 16
	// testNodeRequestTimeout is generous so healthy round trips never trip it
	// on a loaded CI runner; the hang test uses its own short bound.
	testNodeRequestTimeout = 30 * time.Second
)

func newTestClient(t *testing.T, srv *httptest.Server) *NodeClient {
	t.Helper()
	c, err := NewNodeClient(NodeClientConfig{
		BaseURL:  srv.URL,
		SystemID: "sys_01",
		Token:    "node-jwt-token",
		Version:  "9.9.9-test",

		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   testNodeRequestTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func lastRequest(t *testing.T, s *testServer) capturedRequest {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.requests) == 0 {
		t.Fatal("no request captured")
	}
	return s.requests[len(s.requests)-1]
}

func TestNodeClientConfigValidation(t *testing.T) {
	base := NodeClientConfig{BaseURL: "https://cp.example", SystemID: "sys_01", Token: "tok", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout}
	if _, err := NewNodeClient(base); err != nil {
		t.Fatalf("base config rejected: %v", err)
	}
	for _, mutate := range []func(*NodeClientConfig){
		func(c *NodeClientConfig) { c.BaseURL = "not a url" },
		func(c *NodeClientConfig) { c.BaseURL = "ftp://x" },
		func(c *NodeClientConfig) { c.BaseURL = "https://user:pw@x" },
		func(c *NodeClientConfig) { c.BaseURL = "" },
		func(c *NodeClientConfig) { c.SystemID = "" },
		func(c *NodeClientConfig) { c.SystemID = "sys/01" },
		func(c *NodeClientConfig) { c.SystemID = "sys 01" },
		func(c *NodeClientConfig) { c.SystemID = "sys?01" },
		func(c *NodeClientConfig) { c.SystemID = "." },
		func(c *NodeClientConfig) { c.SystemID = ".." },
		func(c *NodeClientConfig) { c.Token = "" },
		func(c *NodeClientConfig) { c.Version = "bad\nversion" },
		func(c *NodeClientConfig) { c.MaxResponseBytes = 0 },
		func(c *NodeClientConfig) { c.MaxResponseBytes = -1 },
		func(c *NodeClientConfig) { c.RequestTimeout = 0 },
		func(c *NodeClientConfig) { c.RequestTimeout = -time.Second },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewNodeClient(cfg); err == nil {
			t.Fatalf("config %+v accepted", cfg)
		}
	}
}

func TestNodeClientHeartbeat(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)

	err := c.Heartbeat(context.Background(), Heartbeat{
		Capacity:       Capacity{CPUMillis: 4000, MemoryBytes: 1 << 30, DiskBytes: 1 << 40},
		AvailableSlots: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	req := lastRequest(t, ts)
	if req.Method != http.MethodPost || req.Path != "/v1/node/sys_01/heartbeat" {
		t.Fatalf("request = %s %s", req.Method, req.Path)
	}
	if req.UserAgent != "chefgroep-exec-runner/9.9.9-test" {
		t.Fatalf("UA = %q", req.UserAgent)
	}
	if req.Authorization != "Bearer node-jwt-token" {
		t.Fatalf("auth = %q", req.Authorization)
	}
	if req.Idempotency == "" {
		t.Fatal("missing Idempotency-Key")
	}
	if req.Fence != "" {
		t.Fatal("unexpected fence header on heartbeat")
	}
	if req.Body["available_slots"] != float64(3) {
		t.Fatalf("body = %v", req.Body)
	}
}

func TestNodeClientClaimRenewComplete(t *testing.T) {
	ts := &testServer{status: http.StatusOK}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	ctx := context.Background()

	att, err := c.ClaimLease(ctx, "att_01")
	if err != nil {
		t.Fatal(err)
	}
	if att.ID != "att_01" || att.FenceToken != 7 || att.LeaseExpiresAtMs != 123 || att.State != "running" {
		t.Fatalf("attempt = %+v", att)
	}
	req := lastRequest(t, ts)
	if req.Path != "/v1/node/sys_01/leases/claim" {
		t.Fatalf("claim path = %s", req.Path)
	}
	if req.Body["attempt_id"] != "att_01" {
		t.Fatalf("claim body = %v", req.Body)
	}

	att, err = c.RenewLease(ctx, "att_01", 7)
	if err != nil {
		t.Fatal(err)
	}
	if att.FenceToken != 7 {
		t.Fatalf("renewed attempt = %+v", att)
	}
	req = lastRequest(t, ts)
	if req.Path != "/v1/node/attempts/att_01/lease/renew" || req.Fence != "7" {
		t.Fatalf("renew req = %s fence=%q", req.Path, req.Fence)
	}
	if req.ContentType != "" {
		t.Fatalf("renew should have no body, got content-type %q", req.ContentType)
	}

	att, err = c.CompleteAttempt(ctx, "att_01", 7, Completion{ExitCode: 0, CompletionID: "cmp_1"})
	if err != nil {
		t.Fatal(err)
	}
	if att.ID != "att_01" {
		t.Fatalf("completed attempt = %+v", att)
	}
	req = lastRequest(t, ts)
	if req.Path != "/v1/node/attempts/att_01/complete" || req.Fence != "7" {
		t.Fatalf("complete req = %s fence=%q", req.Path, req.Fence)
	}
	if req.Body["exit_code"] != float64(0) || req.Body["completion_id"] != "cmp_1" {
		t.Fatalf("complete body = %v", req.Body)
	}
}

func TestNodeClientAppendLogs(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)

	err := c.AppendLogs(context.Background(), "att_01", 9, 42, []string{"line1", "line2"})
	if err != nil {
		t.Fatal(err)
	}
	req := lastRequest(t, ts)
	if req.Path != "/v1/node/attempts/att_01/logs" || req.Fence != "9" {
		t.Fatalf("logs req = %s fence=%q", req.Path, req.Fence)
	}
	if req.Body["offset"] != float64(42) {
		t.Fatalf("offset = %v", req.Body["offset"])
	}
	msgs, ok := req.Body["messages"].([]any)
	if !ok || len(msgs) != 2 {
		t.Fatalf("messages = %v", req.Body["messages"])
	}
}

func TestNodeClientBadAttemptID(t *testing.T) {
	ts := &testServer{status: http.StatusOK}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	for _, id := range []string{"", "att/01", "att 01", "att?01", ".", ".."} {
		if _, err := c.RenewLease(context.Background(), id, 1); err == nil {
			t.Fatalf("attempt id %q accepted", id)
		}
		if err := c.AppendLogs(context.Background(), id, 1, 0, nil); err == nil {
			t.Fatalf("attempt id %q accepted for logs", id)
		}
	}
}

func TestNodeClientAPIError(t *testing.T) {
	ts := &testServer{
		status: http.StatusConflict,
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"type":"https://x/problems/fence","title":"Fence mismatch","status":409,"code":"ERR_FENCE_MISMATCH"}`))
		},
	}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)

	_, err := c.RenewLease(context.Background(), "att_01", 3)
	var ae *APIError
	if !errors.As(err, &ae) {
		t.Fatalf("err = %v; want *APIError", err)
	}
	if ae.Status != 409 || ae.Problem.Code != "ERR_FENCE_MISMATCH" || ae.Problem.Title != "Fence mismatch" {
		t.Fatalf("api error = %+v", ae)
	}
}

func TestNodeClientNonJSONError(t *testing.T) {
	ts := &testServer{
		status: http.StatusBadGateway,
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream sad"))
		},
	}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	_, err := c.ClaimLease(context.Background(), "att_01")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 502 {
		t.Fatalf("err = %v; want *APIError 502", err)
	}
}

func TestNodeClientTransportError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	c, err := NewNodeClient(NodeClientConfig{BaseURL: url, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Heartbeat(context.Background(), Heartbeat{}); err == nil {
		t.Fatal("expected transport error")
	}
}

// TestNodeClientRequestTimeout pins that RequestTimeout bounds a stalled
// control plane even when the caller passes a context without a deadline.
func TestNodeClientRequestTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	const bound = 50 * time.Millisecond
	c, err := NewNodeClient(NodeClientConfig{BaseURL: srv.URL, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: bound})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Heartbeat(context.Background(), Heartbeat{}) }()
	select {
	case err := <-done:
		var nerr interface{ Timeout() bool }
		if err == nil || !errors.As(err, &nerr) || !nerr.Timeout() {
			t.Fatalf("err = %v; want a client timeout error", err)
		}
	case <-time.After(testNodeRequestTimeout):
		t.Fatal("heartbeat did not honour RequestTimeout against a stalled server")
	}
}

func TestNodeClientResponseLimit(t *testing.T) {
	ts := &testServer{status: http.StatusOK}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	for _, tt := range []struct {
		name    string
		limit   int64
		wantErr bool
	}{
		{"configured bound enforced", 16, true},
		{"generous bound", testNodeResponseBytes, false},
		{"max int64 bound does not wrap", math.MaxInt64, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewNodeClient(NodeClientConfig{BaseURL: srv.URL, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: tt.limit, RequestTimeout: testNodeRequestTimeout})
			if err != nil {
				t.Fatal(err)
			}
			att, err := c.ClaimLease(context.Background(), "att_01")
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "exceeds 16 bytes") {
					t.Fatalf("err = %v; want response-size error", err)
				}
				return
			}
			if err != nil || att.ID != "att_01" {
				t.Fatalf("claim = %+v, %v; want decoded attempt", att, err)
			}
		})
	}
}

func TestNodeClientIdemKeyFailure(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	c.idem = func() (string, error) { return "", errors.New("no entropy") }
	if err := c.Heartbeat(context.Background(), Heartbeat{}); err == nil || !strings.Contains(err.Error(), "idempotency") {
		t.Fatalf("err = %v; want idempotency failure", err)
	}
}

func TestNodeClientIdemKeysUnique(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	for i := 0; i < 2; i++ {
		if err := c.Heartbeat(context.Background(), Heartbeat{}); err != nil {
			t.Fatal(err)
		}
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.requests) != 2 || ts.requests[0].Idempotency == ts.requests[1].Idempotency {
		t.Fatalf("idempotency keys not unique: %+v", ts.requests)
	}
}

func TestNodeClientNoRedirect(t *testing.T) {
	ts := &testServer{
		status: http.StatusFound,
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(http.StatusFound)
		},
	}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	_, err := c.ClaimLease(context.Background(), "att_01")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != http.StatusFound {
		t.Fatalf("err = %v; want APIError 302", err)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.requests) != 1 {
		t.Fatalf("redirect was followed: %d requests", len(ts.requests))
	}
}

func TestNodeClientDecodeError(t *testing.T) {
	ts := &testServer{
		status: http.StatusOK,
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{not json"))
		},
	}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	if _, err := c.ClaimLease(context.Background(), "att_01"); err == nil {
		t.Fatal("expected decode error")
	}
}

func TestNodeClientContextCancel(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Heartbeat(ctx, Heartbeat{}); err == nil {
		t.Fatal("expected context error")
	}
}
