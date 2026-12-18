package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestJobListCommandFiltersAndValidation(t *testing.T) {
	isolateEnv(t)
	var (
		mu      sync.Mutex
		gotPath string
		gotQ    string
		gotAuth string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotQ = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[{"id":"job_01"}],"next_cursor":"job_01"}`)
	}))
	defer server.Close()

	t.Setenv(envAuthToken, "tok-secret-job-list")
	out, _, err := runCLI(t, []string{
		"job", "list",
		"--endpoint", server.URL,
		"--state", "queued",
		"--tenant-id", "t-alpha",
		"--repository-id", "4242",
		"--pool-id", "pl_01",
		"--cursor", "job_00",
		"--limit", "25",
	}, "")
	if err != nil {
		t.Fatalf("job list: %v", err)
	}
	if !strings.Contains(out, `"job_01"`) || strings.Contains(out, "tok-secret-job-list") {
		t.Fatalf("unexpected job list output: %q", out)
	}
	mu.Lock()
	path, query, auth := gotPath, gotQ, gotAuth
	mu.Unlock()
	if path != "/v1/control/jobs" {
		t.Fatalf("path = %q, want /v1/control/jobs", path)
	}
	for _, want := range []string{"cursor=job_00", "limit=25", "pool_id=pl_01", "repository_id=4242", "state=queued", "tenant_id=t-alpha"} {
		if !strings.Contains(query, want) {
			t.Fatalf("query %q missing %q", query, want)
		}
	}
	if auth != "Bearer tok-secret-job-list" {
		t.Fatalf("auth header = %q, want Bearer token", auth)
	}

	// Flags before "list" subcommand also work.
	if _, _, err := runCLI(t, []string{"job", "--endpoint", server.URL, "--state", "running", "list"}, ""); err != nil {
		t.Fatalf("job --state running list: %v", err)
	}

	// Validation errors.
	for _, badArgs := range [][]string{
		{"job", "list", "--endpoint", server.URL, "--state", "bogus"},
		{"job", "list", "--endpoint", server.URL, "--tenant-id", "  "},
		{"job", "list", "--endpoint", server.URL, "--pool-id", ""},
		{"job", "list", "--endpoint", server.URL, "--repository-id", "0"},
		{"job", "list", "--endpoint", server.URL, "--limit", "0"},
		{"job", "list", "--endpoint", server.URL, "--limit", "201"},
		{"job", "list", "--endpoint", server.URL, "extra_arg"},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
	}
}

func TestLogsCommandCursorAndFollowStreaming(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "tok-secret-logs-stream")

	var (
		mu          sync.Mutex
		logRequests []string
		attChecks   int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/telemetry/attempts/att_01/logs" {
			mu.Lock()
			cursor := r.URL.Query().Get("cursor")
			logRequests = append(logRequests, cursor)
			checks := attChecks
			mu.Unlock()
			switch {
			case cursor == "":
				_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"line-1"}],"next_cursor":"1"}`)
			case cursor == "1":
				_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"line-2"}]}`)
			case cursor == "2" && checks == 0:
				_, _ = io.WriteString(w, `{"items":[]}`)
			case cursor == "2" && checks >= 1:
				_, _ = io.WriteString(w, `{"items":[{"offset":3,"message":"line-3-final\n"}]}`)
			default:
				_, _ = io.WriteString(w, `{"items":[]}`)
			}
			return
		}
		if r.URL.Path == "/v1/telemetry/attempts/att_01" {
			mu.Lock()
			attChecks++
			c := attChecks
			mu.Unlock()
			if c == 1 {
				_, _ = io.WriteString(w, `{"id":"att_01","state":"running"}`)
			} else {
				_, _ = io.WriteString(w, `{"id":"att_01","state":"succeeded"}`)
			}
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	// Single page with --cursor returns raw JSON.
	out, _, err := runCLI(t, []string{"logs", "att_01", "--cursor", "1", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --cursor: %v", err)
	}
	if !strings.Contains(out, `"line-2"`) {
		t.Fatalf("logs --cursor output = %q", out)
	}

	// Reset recorded requests and run --follow (pass 10ms to confirm clamping to 100ms still completes quickly).
	mu.Lock()
	logRequests = nil
	attChecks = 0
	mu.Unlock()

	var stdout, stderr bytes.Buffer
	start := time.Now()
	err = logsCmd(context.Background(), []string{
		"att_01", "--follow", "--poll-interval", "10ms", "--endpoint", server.URL,
	}, strings.NewReader(""), &stdout, &stderr)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("logs --follow: %v", err)
	}
	wantOut := "line-1\nline-2\nline-3-final\n"
	if stdout.String() != wantOut {
		t.Fatalf("follow output = %q, want %q", stdout.String(), wantOut)
	}
	if elapsed < minLogPollInterval {
		t.Fatalf("follow elapsed=%v < minLogPollInterval=%v; polling frequency was not capped", elapsed, minLogPollInterval)
	}
	if strings.Contains(stdout.String(), "tok-secret-logs-stream") {
		t.Fatal("CHEF_AUTH_TOKEN leaked in stdout")
	}
}

func TestLogsCommandFollowCancellationAndValidation(t *testing.T) {
	isolateEnv(t)
	var polls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/logs") {
			polls.Add(1)
			_, _ = io.WriteString(w, `{"items":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"att_01","state":"running"}`)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(120 * time.Millisecond)
		cancel()
	}()

	var stdout, stderr bytes.Buffer
	if err := logsCmd(ctx, []string{"att_01", "--follow", "--poll-interval", "100ms", "--endpoint", server.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("logs --follow cancel returned error: %v", err)
	}
	if polls.Load() < 1 {
		t.Fatal("expected at least one poll before cancellation")
	}

	// Invalid flags.
	for _, badArgs := range [][]string{
		{"logs", "att_01", "--cursor", "-1", "--endpoint", server.URL},
		{"logs", "att_01", "--cursor", "abc", "--endpoint", server.URL},
		{"logs", "att_01", "--poll-interval", "0s", "--endpoint", server.URL},
		{"logs", "att_01", "--poll-interval", "-5s", "--endpoint", server.URL},
		{"logs", "--endpoint", server.URL},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
	}
}
