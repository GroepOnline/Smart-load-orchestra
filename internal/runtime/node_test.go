package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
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
			_, _ = w.Write([]byte(`{"id":"att_01","schema_version":"1.0","revision":2,"created_at":"2026-11-24T00:00:00Z","updated_at":"2026-11-24T00:00:00Z","job_id":"job_01HF7YAT004ZTR3BYN73C0QP75","system_id":"sys_01","fence_token":7,"lease_expires_at_ms":123,"handoff_mode":"jit_ephemeral","isolation_class":"container","estimated_units":1,"state":"running"}`))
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
		Endpoints: []string{srv.URL},
		SystemID:  "sys_01",
		Token:     "node-jwt-token",
		Version:   "9.9.9-test",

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
	base := NodeClientConfig{Endpoints: []string{"https://cp.example"}, SystemID: "sys_01", Token: "tok", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout}
	if _, err := NewNodeClient(base); err != nil {
		t.Fatalf("base config rejected: %v", err)
	}
	for _, mutate := range []func(*NodeClientConfig){
		func(c *NodeClientConfig) { c.Endpoints = nil },
		func(c *NodeClientConfig) { c.Endpoints = []string{} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"not a url"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"ftp://x"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"https://user:pw@x"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{""} },
		// A base URL with a query or fragment would swallow the appended API
		// path into the query string, so both forms are refused.
		func(c *NodeClientConfig) { c.Endpoints = []string{"https://cp.example?tenant=1"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"https://cp.example#frag"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"mailto:ops@cp.example"} },
		// Plain http would send the bearer JWT in clear text, so it is
		// refused everywhere except loopback.
		func(c *NodeClientConfig) { c.Endpoints = []string{"http://cp.example"} },
		func(c *NodeClientConfig) { c.Endpoints = []string{"https://cp.example", "bad"} },
		func(c *NodeClientConfig) { c.SystemID = "" },
		func(c *NodeClientConfig) { c.SystemID = "sys/01" },
		func(c *NodeClientConfig) { c.SystemID = "sys 01" },
		func(c *NodeClientConfig) { c.SystemID = "sys?01" },
		func(c *NodeClientConfig) { c.SystemID = "sys%2F01" },
		func(c *NodeClientConfig) { c.SystemID = "sys_ü" },
		func(c *NodeClientConfig) { c.SystemID = "." },
		func(c *NodeClientConfig) { c.SystemID = ".." },
		func(c *NodeClientConfig) { c.Token = "" },
		func(c *NodeClientConfig) { c.Token = "tok\r\nX-Injected: 1" },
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
	// Plain http is accepted on loopback (the local chef-server or a test
	// server), where the token cannot leave the machine.
	for _, raw := range []string{"http://127.0.0.1:8080", "http://localhost:8080", "http://[::1]:8080"} {
		if _, err := NewNodeClient(NodeClientConfig{Endpoints: []string{raw}, SystemID: "sys_01", Token: "tok", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout}); err != nil {
			t.Fatalf("loopback endpoint %q rejected: %v", raw, err)
		}
	}
	// A trailing slash is normalised rather than rejected, so both spellings
	// of the same endpoint build the same request path.
	for _, raw := range []string{"https://cp.example", "https://cp.example/", "https://cp.example///"} {
		c, err := NewNodeClient(NodeClientConfig{Endpoints: []string{raw}, SystemID: "sys_01", Token: "tok", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout})
		if err != nil {
			t.Fatalf("%q rejected: %v", raw, err)
		}
		if got := c.endpoints[0]; got != "https://cp.example" {
			t.Fatalf("endpoint %q normalised to %q", raw, got)
		}
	}
}

func validHeartbeat() Heartbeat {
	return Heartbeat{
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 30},
		AvailableSlots: 1,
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

func TestGetAttemptJobReadsImpactWithoutMutationKey(t *testing.T) {
	server := &testServer{}
	server.respond = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"job_id":"job_01HF7YAT004ZTR3BYN73C0QP75","source_id":"src_01HF7YAT00WBSRZFD8Z37HR6B7","profile_id":"prf_01HF7YAT01JKA4Y4FW9RWGNGW3","trust_tier":"trusted","handoff_mode":"jit_ephemeral","impact":{"workload_id":"workload","workload_version":"v1","repo":"org/repo","head_sha":"1111111111111111111111111111111111111111","tree_sha":"2222222222222222222222222222222222222222","command":"go test ./...","lockfile_digest":"sha256:3333333333333333333333333333333333333333333333333333333333333333","platform":"linux/amd64","policy_digest":"sha256:4444444444444444444444444444444444444444444444444444444444444444","scan_freshness_sec":60,"scanned_at":"2026-12-10T00:00:00Z","dependency_closure":[],"unknown_changes":true}}`))
	}
	ts := httptest.NewServer(server.handler(t))
	defer ts.Close()
	client := newTestClient(t, ts)

	job, err := client.GetAttemptJob(context.Background(), "att_01")
	if err != nil {
		t.Fatal(err)
	}
	if job.JobID != "job_01HF7YAT004ZTR3BYN73C0QP75" || job.Impact.HeadSHA != "1111111111111111111111111111111111111111" {
		t.Fatalf("job=%+v", job)
	}
	req := lastRequest(t, server)
	if req.Method != http.MethodGet || req.Path != "/v1/node/attempts/att_01/job" {
		t.Fatalf("request=%+v", req)
	}
	if req.Idempotency != "" {
		t.Fatalf("GET carried mutation idempotency key %q", req.Idempotency)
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

	measured := int64(2)
	durationMS := int64(2123)
	att, err = c.CompleteAttempt(ctx, "att_01", 7, Completion{ExitCode: 0, CompletionID: "cmp_1", MeasuredUsage: &measured, MeasuredDurationMS: &durationMS})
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
	if req.Body["exit_code"] != float64(0) || req.Body["completion_id"] != "cmp_1" || req.Body["measured_usage"] != float64(2) || req.Body["measured_duration_ms"] != float64(2123) {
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
	c, err := NewNodeClient(NodeClientConfig{Endpoints: []string{url}, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: testNodeRequestTimeout})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Heartbeat(context.Background(), validHeartbeat()); err == nil {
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
	c, err := NewNodeClient(NodeClientConfig{Endpoints: []string{srv.URL}, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: testNodeResponseBytes, RequestTimeout: bound})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Heartbeat(context.Background(), validHeartbeat()) }()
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
			c, err := NewNodeClient(NodeClientConfig{Endpoints: []string{srv.URL}, SystemID: "sys_01", Token: "t", Version: "1.0.0", MaxResponseBytes: tt.limit, RequestTimeout: testNodeRequestTimeout})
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
	if err := c.Heartbeat(context.Background(), validHeartbeat()); err == nil || !strings.Contains(err.Error(), "idempotency") {
		t.Fatalf("err = %v; want idempotency failure", err)
	}
}

func TestNodeClientIdemKeysUnique(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	for i := 0; i < 2; i++ {
		if err := c.Heartbeat(context.Background(), validHeartbeat()); err != nil {
			t.Fatal(err)
		}
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.requests) != 2 || ts.requests[0].Idempotency == ts.requests[1].Idempotency {
		t.Fatalf("idempotency keys not unique: %+v", ts.requests)
	}
}

func TestNodeClientCompletionIdempotencyKeyFollowsCompletionID(t *testing.T) {
	ts := &testServer{status: http.StatusOK}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	c := newTestClient(t, srv)
	completion := Completion{ExitCode: 0, CompletionID: "cmp_stable"}
	for i := 0; i < 2; i++ {
		if _, err := c.CompleteAttempt(context.Background(), "att_01", 7, completion); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.CompleteAttempt(context.Background(), "att_01", 7, Completion{ExitCode: 0, CompletionID: "cmp_other"}); err != nil {
		t.Fatal(err)
	}
	independent := newTestClient(t, srv)
	if _, err := independent.CompleteAttempt(context.Background(), "att_01", 7, completion); err != nil {
		t.Fatal(err)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.requests) != 4 {
		t.Fatalf("requests=%d, want 4", len(ts.requests))
	}
	if ts.requests[0].Idempotency == "" || ts.requests[0].Idempotency != ts.requests[1].Idempotency {
		t.Fatalf("same completion id keys=%q,%q, want one stable replay key", ts.requests[0].Idempotency, ts.requests[1].Idempotency)
	}
	if ts.requests[2].Idempotency == "" || ts.requests[2].Idempotency == ts.requests[0].Idempotency {
		t.Fatalf("different completion id key=%q must differ from %q", ts.requests[2].Idempotency, ts.requests[0].Idempotency)
	}
	if ts.requests[3].Idempotency == "" || ts.requests[3].Idempotency == ts.requests[0].Idempotency {
		t.Fatalf("independent client key=%q must not be derivable from public completion identity %q", ts.requests[3].Idempotency, ts.requests[0].Idempotency)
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
	if err := c.Heartbeat(ctx, validHeartbeat()); err == nil {
		t.Fatal("expected context error")
	}
}

// scriptedDoer replaces the HTTP transport so a test can decide, per call,
// whether an endpoint answers. It records the endpoint hosts and the
// Idempotency-Key of every attempt.
type scriptedDoer struct {
	mu    sync.Mutex
	hosts []string
	keys  []string
	calls int
	fn    func(call int, req *http.Request) (*http.Response, error)
}

func (d *scriptedDoer) Do(req *http.Request) (*http.Response, error) {
	d.mu.Lock()
	d.calls++
	call := d.calls
	d.hosts = append(d.hosts, req.URL.Host)
	d.keys = append(d.keys, req.Header.Get("Idempotency-Key"))
	d.mu.Unlock()
	return d.fn(call, req)
}

func (d *scriptedDoer) seen() (hosts, keys []string, calls int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.hosts...), append([]string(nil), d.keys...), d.calls
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func newScriptedClient(t *testing.T, endpoints ...string) *NodeClient {
	t.Helper()
	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        endpoints,
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   testNodeRequestTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestNodeClientEndpointFallback pins the control_endpoints[] fallback: a
// transport failure moves on to the next endpoint, the successful attempt
// returns the decoded Attempt, and both attempts carry the same
// Idempotency-Key so the replay is safe.
func TestNodeClientEndpointFallback(t *testing.T) {
	c := newScriptedClient(t, "https://a.example", "https://b.example")
	d := &scriptedDoer{fn: func(call int, _ *http.Request) (*http.Response, error) {
		if call == 1 {
			return nil, errors.New("dial tcp: connection refused")
		}
		return jsonResponse(http.StatusOK, `{"id":"att_01","fence_token":7}`), nil
	}}
	c.client = d

	att, err := c.ClaimLease(context.Background(), "att_01")
	if err != nil {
		t.Fatal(err)
	}
	if att.ID != "att_01" || att.FenceToken != 7 {
		t.Fatalf("attempt = %+v", att)
	}
	hosts, keys, calls := d.seen()
	if calls != 2 || len(hosts) != 2 || hosts[0] != "a.example" || hosts[1] != "b.example" {
		t.Fatalf("endpoint order = %v (%d calls); want a.example then b.example", hosts, calls)
	}
	if keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("idempotency keys = %v; want one stable key per logical mutation", keys)
	}
}

// TestNodeClientNoFallbackOnStatus pins that an HTTP response — even a 5xx —
// is authoritative: the client reports it instead of replaying the mutation
// on the next endpoint.
func TestNodeClientNoFallbackOnStatus(t *testing.T) {
	c := newScriptedClient(t, "https://a.example", "https://b.example")
	d := &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return jsonResponse(http.StatusServiceUnavailable, `{"title":"unavailable","status":503}`), nil
	}}
	c.client = d

	_, err := c.ClaimLease(context.Background(), "att_01")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != http.StatusServiceUnavailable {
		t.Fatalf("err = %v; want *APIError 503", err)
	}
	if hosts, _, calls := d.seen(); calls != 1 || len(hosts) != 1 {
		t.Fatalf("client retried a status response: %v (%d calls)", hosts, calls)
	}
}

// TestNodeClientAllEndpointsFail pins the aggregated error and that every
// endpoint was tried.
func TestNodeClientAllEndpointsFail(t *testing.T) {
	c := newScriptedClient(t, "https://a.example", "https://b.example")
	d := &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	}}
	c.client = d

	_, err := c.ClaimLease(context.Background(), "att_01")
	if err == nil || !strings.Contains(err.Error(), "no control endpoint answered") {
		t.Fatalf("err = %v; want an aggregated endpoint error", err)
	}
	if hosts, _, _ := d.seen(); len(hosts) != 2 {
		t.Fatalf("tried %v; want both endpoints", hosts)
	}
	if !strings.Contains(err.Error(), "a.example") || !strings.Contains(err.Error(), "b.example") {
		t.Fatalf("err = %v; want both endpoints named", err)
	}
}

// TestNodeClientCancelStopsFallback pins that an already-cancelled context
// does not fan out over the remaining endpoints.
func TestNodeClientCancelStopsFallback(t *testing.T) {
	c := newScriptedClient(t, "https://a.example", "https://b.example")
	d := &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return nil, context.Canceled
	}}
	c.client = d

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.ClaimLease(ctx, "att_01"); err == nil {
		t.Fatal("expected context error")
	}
	if hosts, _, _ := d.seen(); len(hosts) != 1 {
		t.Fatalf("tried %v; want the fallback to stop after cancellation", hosts)
	}
}

// TestNodeClientRealEndpointFallback exercises the same fallback through the
// real http.Client: a refused connection must fall through to the live server.
func TestNodeClientRealEndpointFallback(t *testing.T) {
	ts := &testServer{status: http.StatusAccepted}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()

	c := newScriptedClient(t, "http://127.0.0.1:1", srv.URL)
	if err := c.Heartbeat(context.Background(), validHeartbeat()); err != nil {
		t.Fatalf("fallback heartbeat failed: %v", err)
	}
	if req := lastRequest(t, ts); req.Path != "/v1/node/sys_01/heartbeat" {
		t.Fatalf("path = %s", req.Path)
	}
}

// TestNodeClientEmptySuccessBody pins that a 2xx without a body is an error,
// not a zero-value Attempt that looks like a valid lease.
func TestNodeClientEmptySuccessBody(t *testing.T) {
	c := newScriptedClient(t, "https://a.example")
	c.client = &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return jsonResponse(http.StatusOK, ""), nil
	}}
	_, err := c.ClaimLease(context.Background(), "att_01")
	if err == nil || !strings.Contains(err.Error(), "empty response body") {
		t.Fatalf("err = %v; want an empty-body error", err)
	}
}

// TestNodeClientRejectsContractViolations pins the node-v1 minimums the
// client enforces locally: X-Fence-Token >= 1 and LogBatch.offset >= 0.
func TestNodeClientRejectsContractViolations(t *testing.T) {
	c := newScriptedClient(t, "https://a.example")
	d := &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return jsonResponse(http.StatusOK, `{"id":"att_01"}`), nil
	}}
	c.client = d
	ctx := context.Background()

	for _, fence := range []int64{0, -1, math.MinInt64} {
		if _, err := c.RenewLease(ctx, "att_01", fence); err == nil {
			t.Fatalf("renew with fence %d accepted", fence)
		}
		if _, err := c.CompleteAttempt(ctx, "att_01", fence, Completion{ExitCode: 0, CompletionID: "cmp_1"}); err == nil {
			t.Fatalf("complete with fence %d accepted", fence)
		}
		if err := c.AppendLogs(ctx, "att_01", fence, 0, []string{"x"}); err == nil {
			t.Fatalf("logs with fence %d accepted", fence)
		}
	}
	if err := c.AppendLogs(ctx, "att_01", 1, -1, []string{"x"}); err == nil {
		t.Fatal("negative log offset accepted")
	}
	if _, _, calls := d.seen(); calls != 0 {
		t.Fatalf("%d requests sent for contract-invalid input; want 0", calls)
	}
}

// TestHeartbeatValidation pins the node-v1 Heartbeat minimums.
func TestHeartbeatValidation(t *testing.T) {
	valid := validHeartbeat()
	if err := valid.validate(); err != nil {
		t.Fatalf("valid heartbeat rejected: %v", err)
	}
	for _, tt := range []struct {
		name string
		hb   Heartbeat
	}{
		{"zero cpu", Heartbeat{Capacity: Capacity{MemoryBytes: 1}, AvailableSlots: 0}},
		{"negative cpu", Heartbeat{Capacity: Capacity{CPUMillis: -1, MemoryBytes: 1}}},
		{"zero memory", Heartbeat{Capacity: Capacity{CPUMillis: 1}}},
		{"negative disk", Heartbeat{Capacity: Capacity{CPUMillis: 1, MemoryBytes: 1, DiskBytes: -1}}},
		{"negative slots", Heartbeat{Capacity: Capacity{CPUMillis: 1, MemoryBytes: 1}, AvailableSlots: -1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.hb.validate(); err == nil {
				t.Fatal("invalid heartbeat accepted")
			}
		})
	}
	c := newScriptedClient(t, "https://a.example")
	d := &scriptedDoer{fn: func(int, *http.Request) (*http.Response, error) {
		return jsonResponse(http.StatusAccepted, ""), nil
	}}
	c.client = d
	if err := c.Heartbeat(context.Background(), Heartbeat{}); err == nil {
		t.Fatal("invalid heartbeat reached the transport")
	}
	if _, _, calls := d.seen(); calls != 0 {
		t.Fatalf("%d requests sent for an invalid heartbeat; want 0", calls)
	}
}

// TestValidatePathID pins the allowlist: anything outside the unreserved
// characters is refused, including percent-encoded traversal.
func TestValidatePathID(t *testing.T) {
	for _, id := range []string{"sys_01", "att_01", "a.b~c-d", "0123456789", "ABCxyz"} {
		if err := validatePathID("id", id); err != nil {
			t.Fatalf("%q rejected: %v", id, err)
		}
	}
	for _, id := range []string{"", ".", "..", "a/b", `a\b`, "a?b", "a#b", "a b", "a%b", "%2e%2e", "a\x00b", "a\nb", "ü"} {
		if err := validatePathID("id", id); err == nil {
			t.Fatalf("%q accepted", id)
		}
	}
}

// TestNodeClientFallbackSharesTimeoutBudget pins that RequestTimeout is a
// budget for the whole call subdivided across endpoints: each stalled endpoint
// times out after its share so every endpoint is tried without multiplying the
// total wait past the shared RequestTimeout budget.
func TestNodeClientFallbackSharesTimeoutBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 150 * time.Millisecond
		c, err := NewNodeClient(NodeClientConfig{
			Endpoints:        []string{"https://a.example", "https://b.example", "https://c.example"},
			SystemID:         "sys_01",
			Token:            "tok",
			Version:          "1.0.0",
			MaxResponseBytes: testNodeResponseBytes,
			RequestTimeout:   bound,
		})
		if err != nil {
			t.Fatal(err)
		}
		d := &scriptedDoer{fn: func(_ int, req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}}
		c.client = d

		start := time.Now()
		if err := c.Heartbeat(context.Background(), validHeartbeat()); err == nil {
			t.Fatal("stalled endpoints reported success")
		}
		elapsed := time.Since(start)
		if hosts, _, calls := d.seen(); calls != 3 || len(hosts) != 3 {
			t.Fatalf("%d endpoint attempts (%v); want all 3 endpoints tried within the shared budget", calls, hosts)
		}
		if elapsed > 3*bound {
			t.Fatalf("call took %v; want the shared %v budget to bound the fallback", elapsed, bound)
		}
	})
}

func TestNodeClientStalledPrimaryFailsOverToSecondary(t *testing.T) {
	release := make(chan struct{})
	var primaryMu sync.Mutex
	var primaryKeys []string
	primary := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		primaryMu.Lock()
		primaryKeys = append(primaryKeys, r.Header.Get("Idempotency-Key"))
		primaryMu.Unlock()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer primary.Close()
	defer close(release)

	secondaryTS := &testServer{
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case strings.HasSuffix(r.URL.Path, "/lease/renew"):
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"att_01","schema_version":"1.0","revision":2,"created_at":"2026-11-24T00:00:00Z","updated_at":"2026-11-24T00:00:00Z","job_id":"job_01HF7YAT004ZTR3BYN73C0QP75","system_id":"sys_01","fence_token":7,"lease_expires_at_ms":456,"handoff_mode":"jit_ephemeral","isolation_class":"container","estimated_units":1,"state":"running"}`))
			case strings.HasSuffix(r.URL.Path, "/heartbeat"):
				w.WriteHeader(http.StatusAccepted)
			case strings.HasSuffix(r.URL.Path, "/job"):
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"job_01HF7YAT004ZTR3BYN73C0QP75","source_id":"src_01HF7YAT00WBSRZFD8Z37HR6B7","profile_id":"prf_01HF7YAT01JKA4Y4FW9RWGNGW3","trust_tier":"trusted","handoff_mode":"jit_ephemeral","impact":{"workload_id":"workload","workload_version":"v1","repo":"org/repo","head_sha":"1111111111111111111111111111111111111111","tree_sha":"2222222222222222222222222222222222222222","command":"go test ./...","lockfile_digest":"sha256:3333333333333333333333333333333333333333333333333333333333333333","platform":"linux/amd64","policy_digest":"sha256:4444444444444444444444444444444444444444444444444444444444444444","scan_freshness_sec":60,"scanned_at":"2026-12-10T00:00:00Z","dependency_closure":[],"unknown_changes":true}}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		},
	}
	secondary := httptest.NewServer(secondaryTS.handler(t))
	defer secondary.Close()

	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{primary.URL, secondary.URL},
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	att, err := c.RenewLease(context.Background(), "att_01", 7)
	if err != nil {
		t.Fatalf("RenewLease failover failed: %v", err)
	}
	if att.LeaseExpiresAtMs != 456 {
		t.Fatalf("renewed attempt = %+v", att)
	}
	if err := c.Heartbeat(context.Background(), validHeartbeat()); err != nil {
		t.Fatalf("Heartbeat failover failed: %v", err)
	}
	job, err := c.GetAttemptJob(context.Background(), "att_01")
	if err != nil {
		t.Fatalf("GetAttemptJob failover failed: %v", err)
	}
	if job.JobID != "job_01HF7YAT004ZTR3BYN73C0QP75" {
		t.Fatalf("attempt job = %+v", job)
	}

	primaryMu.Lock()
	gotPrimaryKeys := append([]string(nil), primaryKeys...)
	primaryMu.Unlock()
	secondaryTS.mu.Lock()
	gotSecondaryReqs := append([]capturedRequest(nil), secondaryTS.requests...)
	secondaryTS.mu.Unlock()
	if len(gotPrimaryKeys) != 3 || len(gotSecondaryReqs) != 3 {
		t.Fatalf("primary=%d secondary=%d requests; want 3 each", len(gotPrimaryKeys), len(gotSecondaryReqs))
	}
	if gotPrimaryKeys[0] == "" || gotPrimaryKeys[0] != gotSecondaryReqs[0].Idempotency {
		t.Fatalf("RenewLease idempotency key mismatch: primary=%q secondary=%q", gotPrimaryKeys[0], gotSecondaryReqs[0].Idempotency)
	}
	if gotPrimaryKeys[1] == "" || gotPrimaryKeys[1] != gotSecondaryReqs[1].Idempotency {
		t.Fatalf("Heartbeat idempotency key mismatch: primary=%q secondary=%q", gotPrimaryKeys[1], gotSecondaryReqs[1].Idempotency)
	}
	if gotPrimaryKeys[2] != "" || gotSecondaryReqs[2].Idempotency != "" {
		t.Fatalf("GetAttemptJob carried idempotency key: primary=%q secondary=%q", gotPrimaryKeys[2], gotSecondaryReqs[2].Idempotency)
	}
}

func TestNodeClientOpenOfferChannelFailsOverWhenPrimaryBlackholes(t *testing.T) {
	release := make(chan struct{})
	primary := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer primary.Close()
	defer close(release)

	secondaryState, secondary := newDaemonTestServer(t, 1)
	secondaryState.offers <- "att_ws_failover"

	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{primary.URL, secondary.URL},
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pass a context without a deadline (mirroring Daemon.awaitOffer's waitCtx).
	conn, err := c.OpenOfferChannel(context.Background())
	if err != nil {
		t.Fatalf("OpenOfferChannel failover failed: %v", err)
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "test done") }()

	readCtx, cancelRead := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRead()
	attemptID, err := WaitOffer(readCtx, conn)
	if err != nil {
		t.Fatalf("WaitOffer after failover failed: %v", err)
	}
	if attemptID != "att_ws_failover" {
		t.Fatalf("attemptID = %q; want att_ws_failover", attemptID)
	}
}

func TestNodeClientSingleEndpointRetainsFullTimeout(t *testing.T) {
	const (
		timeout = 200 * time.Millisecond
		delay   = 120 * time.Millisecond
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			w.WriteHeader(http.StatusAccepted)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   timeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Heartbeat(context.Background(), validHeartbeat()); err != nil {
		t.Fatalf("single-endpoint heartbeat truncated before %v timeout: %v", timeout, err)
	}
}

func TestNodeClientOpenOfferChannelSharesTimeoutAcrossTicketAndDial(t *testing.T) {
	const (
		timeout     = 200 * time.Millisecond
		ticketDelay = 120 * time.Millisecond
	)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ws-ticket") {
			timer := time.NewTimer(ticketDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ticket":"tk_shared","expires_at":"2026-12-22T12:00:00Z"}`))
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	c, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01",
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   timeout,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err = c.OpenOfferChannel(context.Background())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected OpenOfferChannel to fail when WebSocket dial stalls")
	}
	// Without a shared deadline, ticketDelay (120ms) + dial timeout (200ms) >= 320ms.
	if elapsed >= timeout+ticketDelay-20*time.Millisecond {
		t.Fatalf("OpenOfferChannel took %v; expected shared %v timeout across ticket and dial", elapsed, timeout)
	}
}
