package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestJobSubmitFileAndStdin(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "tok-secret-job-submit")

	type captured struct {
		method      string
		path        string
		query       string
		key         string
		contentType string
		auth        string
		ua          string
		body        string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = captured{
			method:      r.Method,
			path:        r.URL.Path,
			query:       r.URL.RawQuery,
			key:         r.Header.Get("Idempotency-Key"),
			contentType: r.Header.Get("Content-Type"),
			auth:        r.Header.Get("Authorization"),
			ua:          r.Header.Get("User-Agent"),
			body:        string(raw),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"job_01","state":"queued"}`)
	}))
	defer server.Close()

	// 1. Submit from a file with --dry-run, --idempotency-key, and --expected-dispatch-mode.
	payload := `{"tenant_id":"t-alpha","pool_id":"pl_01"}`
	payloadPath := filepath.Join(t.TempDir(), "job.json")
	if err := os.WriteFile(payloadPath, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}

	out, _, err := runCLI(t, []string{
		"job", "submit",
		"--endpoint", server.URL,
		"--file", payloadPath,
		"--idempotency-key", "submit-k1",
		"--dry-run",
		"--expected-dispatch-mode", "live",
	}, "")
	if err != nil {
		t.Fatalf("job submit file: %v", err)
	}
	if !strings.Contains(out, `"id":"job_01"`) || strings.Contains(out, "tok-secret-job-submit") {
		t.Fatalf("job submit output = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs" {
		t.Fatalf("unexpected method/path: %+v", req)
	}
	if req.query != "dry_run=true&expected_dispatch_mode=live" {
		t.Fatalf("query = %q; want dry_run=true&expected_dispatch_mode=live", req.query)
	}
	if req.key != "submit-k1" || req.contentType != "application/json" || req.body != payload {
		t.Fatalf("unexpected headers/body: %+v", req)
	}
	if req.auth != "Bearer tok-secret-job-submit" || !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("unexpected auth/ua: %+v", req)
	}

	// 2. Submit from stdin with leading flags before "submit" and auto-generated idempotency key.
	out, _, err = runCLI(t, []string{
		"job", "--endpoint", server.URL, "--file", "-", "--expected-dispatch-mode", "canary", "submit",
	}, payload)
	if err != nil {
		t.Fatalf("job submit stdin with leading flags: %v", err)
	}
	if !strings.Contains(out, `"state":"queued"`) {
		t.Fatalf("job submit stdin output = %q", out)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs" || req.query != "expected_dispatch_mode=canary" {
		t.Fatalf("unexpected stdin submit request: %+v", req)
	}
	if !strings.HasPrefix(req.key, "cli-submit-") {
		t.Fatalf("auto-generated key = %q; want cli-submit-*", req.key)
	}
}

func TestJobSubmitValidationReplayHintAndRedaction(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "super-secret-submit-token")

	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	validFile := filepath.Join(t.TempDir(), "job.json")
	if err := os.WriteFile(validFile, []byte(`{"tenant_id":"t-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	badJSONFile := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badJSONFile, []byte(`{not json`), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		args  []string
		stdin string
		want  string
	}{
		{[]string{"job", "submit", "--endpoint", noRequestServer.URL}, "", "--file is required"},
		{[]string{"job", "submit", "extra", "--file", validFile, "--endpoint", noRequestServer.URL}, "", "does not accept positional arguments"},
		{[]string{"job", "submit", "--file", validFile, "--dry-run", "--watch", "--endpoint", noRequestServer.URL}, "", "--dry-run cannot be combined with --watch"},
		{[]string{"job", "submit", "--file", validFile, "--idempotency-key", "  ", "--endpoint", noRequestServer.URL}, "", "invalid --idempotency-key"},
		{[]string{"job", "submit", "--file", validFile, "--expected-dispatch-mode", "bogus", "--endpoint", noRequestServer.URL}, "", "invalid --expected-dispatch-mode"},
		{[]string{"job", "submit", "--file", validFile, "--poll-interval", "0s", "--endpoint", noRequestServer.URL}, "", "--poll-interval must be positive"},
		{[]string{"job", "submit", "--file", validFile, "--timeout", "0s", "--endpoint", noRequestServer.URL}, "", "--timeout must be positive"},
		{[]string{"job", "submit", "--file", badJSONFile, "--endpoint", noRequestServer.URL}, "", "not valid JSON"},
		{[]string{"job", "submit", "--file", "-", "--endpoint", noRequestServer.URL}, "{bad", "not valid JSON"},
		{[]string{"job", "submit", "--file", filepath.Join(t.TempDir(), "missing.json"), "--endpoint", noRequestServer.URL}, "", "read "},
	} {
		_, _, err := runCLI(t, tc.args, tc.stdin)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want substring %q", tc.args, err, tc.want)
		}
	}

	// Transport error with generated key includes replay hint.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	_, _, err := runCLI(t, []string{"job", "submit", "--file", validFile, "--endpoint", closedURL}, "")
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key cli-submit-") {
		t.Fatalf("transport err = %v; want generated --idempotency-key hint", err)
	}

	// Explicit key does not append replay hint.
	_, _, err = runCLI(t, []string{"job", "submit", "--file", validFile, "--idempotency-key", "explicit-1", "--endpoint", closedURL}, "")
	if err == nil || strings.Contains(err.Error(), "retry safely with") {
		t.Fatalf("explicit-key transport err = %v; should not append replay hint", err)
	}

	// Non-2xx response redacts bearer token.
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"title":"Conflict","detail":"leaked super-secret-submit-token"}`)
	}))
	defer errServer.Close()
	_, _, err = runCLI(t, []string{"job", "submit", "--file", validFile, "--endpoint", errServer.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("conflict err = %v; want 409", err)
	}
	if strings.Contains(err.Error(), "super-secret-submit-token") || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("error did not redact bearer token: %v", err)
	}
}

func TestJobSubmitWatchWithTransientRetries(t *testing.T) {
	isolateEnv(t)

	var (
		mu       sync.Mutex
		getCalls int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs" {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"job_watch_01","state":"queued"}`)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs/job_watch_01" {
			mu.Lock()
			getCalls++
			n := getCalls
			mu.Unlock()
			switch n {
			case 1:
				_, _ = io.WriteString(w, `{"id":"job_watch_01","state":"queued"}`)
			case 2:
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"title":"Too Many Requests"}`)
			case 3:
				_, _ = io.WriteString(w, `{"id":"job_watch_01","state":"running"}`)
			case 4:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"title":"Unavailable"}`)
			default:
				_, _ = io.WriteString(w, `{"id":"job_watch_01","state":"succeeded","revision":4}`)
			}
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	start := time.Now()
	out, stderr, err := runCLI(t, []string{
		"job", "submit",
		"--endpoint", server.URL,
		"--file", "-",
		"--watch",
		"--poll-interval", "10ms",
		"--exit-status",
	}, `{"tenant_id":"t-alpha"}`)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("job submit --watch: %v", err)
	}
	if !strings.Contains(out, `"state":"succeeded"`) || !strings.Contains(out, `"revision":4`) {
		t.Fatalf("stdout = %q; want terminal job JSON", out)
	}
	wantStderr := "job job_watch_01: queued\njob job_watch_01: running\njob job_watch_01: succeeded\n"
	if stderr != wantStderr {
		t.Fatalf("stderr = %q; want %q", stderr, wantStderr)
	}
	if elapsed < minPollInterval {
		t.Fatalf("elapsed = %v < minPollInterval = %v; poll interval was not clamped", elapsed, minPollInterval)
	}
}

func TestJobWatchExitStatusTimeoutAndCancellation(t *testing.T) {
	isolateEnv(t)

	// 1. --exit-status returns error for failed and cancelled, nil without --exit-status.
	for _, tc := range []struct {
		state      string
		exitStatus bool
		wantErr    bool
	}{
		{"succeeded", true, false},
		{"failed", false, false},
		{"failed", true, true},
		{"cancelled", false, false},
		{"cancelled", true, true},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"job_term","state":"`+tc.state+`"}`)
		}))
		args := []string{"job", "--endpoint", server.URL, "--poll-interval", "100ms", "watch", "job_term"}
		if tc.exitStatus {
			args = append(args, "--exit-status")
		}
		out, stderr, err := runCLI(t, args, "")
		server.Close()
		if tc.wantErr && err == nil {
			t.Errorf("state=%s exitStatus=%t: got nil, want error", tc.state, tc.exitStatus)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("state=%s exitStatus=%t: unexpected err: %v", tc.state, tc.exitStatus, err)
		}
		if !strings.Contains(out, `"state":"`+tc.state+`"`) {
			t.Errorf("state=%s stdout = %q; want terminal JSON", tc.state, out)
		}
		if !strings.Contains(stderr, "job job_term: "+tc.state) {
			t.Errorf("state=%s stderr = %q; want state line", tc.state, stderr)
		}
	}

	// 2. --timeout expires with an error when job stays non-terminal.
	var polls atomic.Int32
	runningServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"job_slow","state":"running"}`)
	}))
	defer runningServer.Close()

	_, _, err := runCLI(t, []string{
		"job", "watch", "job_slow",
		"--endpoint", runningServer.URL,
		"--poll-interval", "100ms",
		"--timeout", "150ms",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "running") {
		t.Fatalf("timeout err = %v; want timed out error with last state", err)
	}

	// 3. SIGINT / parent context cancellation exits cleanly (nil).
	polls.Store(0)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(120 * time.Millisecond)
		cancel()
	}()
	var stdout, stderr bytes.Buffer
	if err := jobWatchCmd(ctx, []string{
		"job_slow", "--endpoint", runningServer.URL, "--poll-interval", "100ms", "--timeout", "5s",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("job watch cancel returned error: %v", err)
	}
	if polls.Load() < 1 {
		t.Fatal("expected at least one poll before context cancellation")
	}
}

func TestJobWatchValidationAndHelp(t *testing.T) {
	isolateEnv(t)

	for _, args := range [][]string{
		{"job", "watch", "--endpoint", "http://127.0.0.1:1"},
		{"job", "watch", "job_01", "extra", "--endpoint", "http://127.0.0.1:1"},
		{"job", "watch", "../policy", "--endpoint", "http://127.0.0.1:1"},
		{"job", "watch", "job_01", "--poll-interval", "0s", "--endpoint", "http://127.0.0.1:1"},
		{"job", "watch", "job_01", "--timeout", "-1s", "--endpoint", "http://127.0.0.1:1"},
	} {
		if _, _, err := runCLI(t, args, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", args)
		}
	}

	// Help output works for both subcommands and top-level usage mentions submit & watch.
	for _, args := range [][]string{
		{"job", "submit", "--help"},
		{"job", "watch", "--help"},
	} {
		if _, _, err := runCLI(t, args, ""); err != nil {
			t.Errorf("%v returned error: %v", args, err)
		}
	}
	out, _, err := runCLI(t, []string{"help"}, "")
	if err != nil {
		t.Fatalf("help returned error: %v", err)
	}
	if !strings.Contains(out, "submit") || !strings.Contains(out, "watch") {
		t.Fatalf("usage missing submit/watch:\n%s", out)
	}
}

func TestJobSubmitRetryableStatusHint(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	_, _, err := runCLI(t, []string{"job", "submit", "--file", "-", "--endpoint", server.URL}, "{}")
	if err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-submit-") {
		t.Fatalf("missing replay hint: %v", err)
	}
}

func TestJobWatchRejectsInvalidSnapshot(t *testing.T) {
	isolateEnv(t)
	for _, doc := range []string{`{"id":"job_other","state":"succeeded"}`, `{"id":"job_1","state":"unknown"}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, doc)
		}))
		_, _, err := runCLI(t, []string{"job", "watch", "job_1", "--timeout", "1s", "--endpoint", server.URL}, "")
		server.Close()
		if err == nil || !strings.Contains(err.Error(), "decode /v1/control/jobs/job_1") {
			t.Fatalf("invalid snapshot %s: %v", doc, err)
		}
	}
}
