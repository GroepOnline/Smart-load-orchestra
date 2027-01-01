package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestEnrollmentClient(t *testing.T, srv *httptest.Server) *EnrollmentClient {
	t.Helper()
	c, err := NewEnrollmentClient(EnrollmentClientConfig{
		Endpoints:        []string{srv.URL},
		Token:            "node-enroll-jwt",
		Version:          "9.9.9-test",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   testNodeRequestTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestEnrollmentClientConfigValidation(t *testing.T) {
	base := EnrollmentClientConfig{
		Endpoints:        []string{"https://cp.example"},
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   testNodeRequestTimeout,
	}
	if _, err := NewEnrollmentClient(base); err != nil {
		t.Fatalf("base config rejected: %v", err)
	}
	for _, mutate := range []func(*EnrollmentClientConfig){
		func(c *EnrollmentClientConfig) { c.Endpoints = nil },
		func(c *EnrollmentClientConfig) { c.Endpoints = []string{"http://cp.example"} },
		func(c *EnrollmentClientConfig) { c.Token = "" },
		func(c *EnrollmentClientConfig) { c.Token = "bad\ntoken" },
		func(c *EnrollmentClientConfig) { c.Version = "bad\r\nversion" },
		func(c *EnrollmentClientConfig) { c.MaxResponseBytes = 0 },
		func(c *EnrollmentClientConfig) { c.RequestTimeout = 0 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewEnrollmentClient(cfg); err == nil {
			t.Fatalf("expected error for config %+v", cfg)
		}
	}
}

func TestEnrollmentRequestValidation(t *testing.T) {
	valid := EnrollmentRequest{
		Capabilities: []string{"linux", "moby-rootless"},
		Resources:    Capacity{CPUMillis: 4000, MemoryBytes: 8192, DiskBytes: 10240},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	for _, tc := range []EnrollmentRequest{
		{Capabilities: nil, Resources: valid.Resources},
		{Capabilities: []string{" "}, Resources: valid.Resources},
		{Capabilities: valid.Capabilities, Resources: Capacity{CPUMillis: 0, MemoryBytes: 8192}},
		{Capabilities: valid.Capabilities, Resources: Capacity{CPUMillis: 4000, MemoryBytes: 0}},
		{Capabilities: valid.Capabilities, Resources: Capacity{CPUMillis: 4000, MemoryBytes: 8192, DiskBytes: -1}},
	} {
		if err := tc.Validate(); err == nil {
			t.Fatalf("expected error for invalid enrollment request %+v", tc)
		}
	}
}

func TestEnrollmentClientEnrollAndGet(t *testing.T) {
	var (
		mu   sync.Mutex
		reqs []capturedRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		mu.Lock()
		reqs = append(reqs, capturedRequest{
			Method:        r.Method,
			Path:          r.URL.Path,
			UserAgent:     r.Header.Get("User-Agent"),
			Authorization: r.Header.Get("Authorization"),
			Idempotency:   r.Header.Get("Idempotency-Key"),
			ContentType:   r.Header.Get("Content-Type"),
			Body:          body,
		})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":1,"created_at":"2026-12-21T00:00:00Z","updated_at":"2026-12-21T00:00:00Z","status":"pending","resources":{"cpu_millis":4000,"memory_bytes":8192,"disk_bytes":20480},"capabilities":["linux","moby-rootless"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_01/status":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":2,"created_at":"2026-12-21T00:00:00Z","updated_at":"2026-12-21T00:01:00Z","status":"approved","resources":{"cpu_millis":4000,"memory_bytes":8192,"disk_bytes":20480},"capabilities":["linux","moby-rootless"],"system_id":"sys_01"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := newTestEnrollmentClient(t, srv)
	req := EnrollmentRequest{
		Capabilities: []string{"linux", "moby-rootless"},
		Resources:    Capacity{CPUMillis: 4000, MemoryBytes: 8192, DiskBytes: 20480},
	}

	reg, err := c.Enroll(context.Background(), req, "enroll-idem-1")
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if reg.ID != "reg_01" || reg.Status != "pending" || reg.SystemID != nil {
		t.Fatalf("unexpected registration: %+v", reg)
	}

	status, err := c.GetEnrollment(context.Background(), "reg_01")
	if err != nil {
		t.Fatalf("GetEnrollment: %v", err)
	}
	if status.ID != "reg_01" || status.Status != "approved" || status.SystemID == nil || *status.SystemID != "sys_01" {
		t.Fatalf("unexpected status: %+v", status)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if reqs[0].Method != http.MethodPost || reqs[0].Path != "/v1/node/enroll" || reqs[0].Idempotency != "enroll-idem-1" {
		t.Fatalf("unexpected enroll req: %+v", reqs[0])
	}
	if reqs[0].UserAgent != "chefgroep-exec-runner/9.9.9-test" || reqs[0].Authorization != "Bearer node-enroll-jwt" {
		t.Fatalf("unexpected headers: %+v", reqs[0])
	}
	if reqs[1].Method != http.MethodGet || reqs[1].Path != "/v1/node/enroll/reg_01/status" || reqs[1].Idempotency != "" {
		t.Fatalf("unexpected get req: %+v", reqs[1])
	}
}

func TestEnrollmentClientTokenRefreshAndGuards(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer fresh-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"reg_02","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
	}))
	defer srv.Close()

	ts := &rotatingTokenSource{tokens: []string{"stale-token", "fresh-token"}}
	c, err := NewEnrollmentClient(EnrollmentClientConfig{
		Endpoints:        []string{srv.URL},
		TokenSource:      ts,
		Version:          "1.0.0",
		MaxResponseBytes: testNodeResponseBytes,
		RequestTimeout:   testNodeRequestTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := c.Enroll(context.Background(), EnrollmentRequest{
		Capabilities: []string{"linux"},
		Resources:    Capacity{CPUMillis: 2000, MemoryBytes: 4096},
	}, "")
	if err != nil {
		t.Fatalf("Enroll with refresh: %v", err)
	}
	if reg.ID != "reg_02" || calls.Load() != 2 {
		t.Fatalf("reg=%+v calls=%d", reg, calls.Load())
	}

	// Reject bad idempotency key and path traversal on GetEnrollment.
	if _, err := c.Enroll(context.Background(), EnrollmentRequest{
		Capabilities: []string{"linux"},
		Resources:    Capacity{CPUMillis: 2000, MemoryBytes: 4096},
	}, "bad\nkey"); err == nil {
		t.Fatal("control char idempotency key accepted")
	}
	if _, err := c.GetEnrollment(context.Background(), "../escape"); err == nil {
		t.Fatal("unsafe regID accepted")
	}

	// Redirect must not be followed (bearer token leak guard).
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://evil.example/steal", http.StatusFound)
	}))
	defer redir.Close()
	rc := newTestEnrollmentClient(t, redir)
	_, err = rc.Enroll(context.Background(), EnrollmentRequest{
		Capabilities: []string{"linux"},
		Resources:    Capacity{CPUMillis: 1000, MemoryBytes: 1024},
	}, "key-redir")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusFound {
		t.Fatalf("redirect err=%v, want APIError 302", err)
	}

	// Oversized response must fail closed.
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(strings.Repeat("a", 128)))
	}))
	defer big.Close()
	bc, err := NewEnrollmentClient(EnrollmentClientConfig{
		Endpoints:        []string{big.URL},
		Token:            "tok",
		Version:          "1.0.0",
		MaxResponseBytes: 32,
		RequestTimeout:   testNodeRequestTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bc.Enroll(context.Background(), EnrollmentRequest{
		Capabilities: []string{"linux"},
		Resources:    Capacity{CPUMillis: 1000, MemoryBytes: 1024},
	}, "key-big"); err == nil || !strings.Contains(err.Error(), "exceeds 32 bytes") {
		t.Fatalf("oversized err=%v, want exceeds 32 bytes", err)
	}
}

type rotatingTokenSource struct {
	mu     sync.Mutex
	tokens []string
	idx    int
}

func (s *rotatingTokenSource) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx >= len(s.tokens) {
		return s.tokens[len(s.tokens)-1], nil
	}
	return s.tokens[s.idx], nil
}

func (s *rotatingTokenSource) Invalidate(failed string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx < len(s.tokens) && s.tokens[s.idx] == failed && s.idx+1 < len(s.tokens) {
		s.idx++
		return true
	}
	return false
}

func TestNewEnrollmentIdempotencyKeyAndProbeSandboxWithTimeout(t *testing.T) {
	k1, err := NewEnrollmentIdempotencyKey()
	if err != nil || k1 == "" {
		t.Fatalf("NewEnrollmentIdempotencyKey #1: key=%q err=%v", k1, err)
	}
	k2, err := NewEnrollmentIdempotencyKey()
	if err != nil || k2 == "" || k1 == k2 {
		t.Fatalf("NewEnrollmentIdempotencyKey #2: k1=%q k2=%q err=%v", k1, k2, err)
	}
	if err := ProbeSandboxWithTimeout(context.Background(), nil, time.Second); err != nil {
		t.Fatalf("ProbeSandboxWithTimeout(nil): %v", err)
	}
	parent, cancel := context.WithCancel(context.Background())
	intakeCtx, attemptCtx, stop := DaemonSignalContexts(parent)
	cancel()
	<-intakeCtx.Done()
	<-attemptCtx.Done()
	stop()
}
