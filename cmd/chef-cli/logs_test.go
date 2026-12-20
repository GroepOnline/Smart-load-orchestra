package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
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
		{"job", "list", "--endpoint", server.URL, "extra_arg"},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
	}
}

func TestJobListForwardsLimitAndSurfacesServer400(t *testing.T) {
	isolateEnv(t)
	var (
		mu       sync.Mutex
		gotPath  string
		gotQuery string
		hits     int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"title":"Bad Request","detail":"limit 150 exceeds max_page_limit 100"}`)
	}))
	defer server.Close()

	_, _, err := runCLI(t, []string{"job", "list", "--endpoint", server.URL, "--limit", "150"}, "")
	if err == nil {
		t.Fatal("expected server 400 error for --limit 150, got nil")
	}
	if !strings.Contains(err.Error(), "400") || !strings.Contains(err.Error(), "max_page_limit 100") {
		t.Fatalf("unexpected error = %v; want 400 with server detail", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits != 1 || gotPath != "/v1/control/jobs" || gotQuery != "limit=150" {
		t.Fatalf("server saw hits=%d path=%q query=%q; want 1 GET /v1/control/jobs?limit=150", hits, gotPath, gotQuery)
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

	// Reset recorded requests and run --follow (default format is jsonl; pass 10ms to confirm clamping to 100ms).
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
	wantJSONL := "{\"offset\":1,\"message\":\"line-1\"}\n{\"offset\":2,\"message\":\"line-2\"}\n{\"offset\":3,\"message\":\"line-3-final\\n\"}\n"
	if stdout.String() != wantJSONL {
		t.Fatalf("follow default jsonl output = %q, want %q", stdout.String(), wantJSONL)
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("follow jsonl lines = %d, want 3", len(lines))
	}
	wantOffsets := []int64{1, 2, 3}
	wantMessages := []string{"line-1", "line-2", "line-3-final\n"}
	for i, line := range lines {
		var rec attemptLogRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decode jsonl line %d (%q): %v", i, line, err)
		}
		if rec.Offset != wantOffsets[i] || rec.Message != wantMessages[i] {
			t.Fatalf("jsonl line %d = %+v, want offset=%d message=%q", i, rec, wantOffsets[i], wantMessages[i])
		}
	}
	if elapsed < minLogPollInterval {
		t.Fatalf("follow elapsed=%v < minLogPollInterval=%v; polling frequency was not capped", elapsed, minLogPollInterval)
	}
	if strings.Contains(stdout.String(), "tok-secret-logs-stream") || strings.Contains(stderr.String(), "tok-secret-logs-stream") {
		t.Fatal("CHEF_AUTH_TOKEN leaked in output")
	}

	// Reset recorded requests and run --follow --format text to reproduce plain text stream.
	mu.Lock()
	logRequests = nil
	attChecks = 0
	mu.Unlock()

	stdout.Reset()
	stderr.Reset()
	err = logsCmd(context.Background(), []string{
		"att_01", "--follow", "--format", "text", "--poll-interval", "10ms", "--endpoint", server.URL,
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("logs --follow --format text: %v", err)
	}
	wantOut := "line-1\nline-2\nline-3-final\n"
	if stdout.String() != wantOut {
		t.Fatalf("follow text output = %q, want %q", stdout.String(), wantOut)
	}
	mu.Lock()
	gotCursors := append([]string(nil), logRequests...)
	mu.Unlock()
	if wantCursors := []string{"", "1", "2", "3"}; !slices.Equal(gotCursors, wantCursors) {
		t.Fatalf("follow text cursors = %v, want %v", gotCursors, wantCursors)
	}
	if strings.Contains(stdout.String(), "tok-secret-logs-stream") || strings.Contains(stderr.String(), "tok-secret-logs-stream") {
		t.Fatal("CHEF_AUTH_TOKEN leaked in output")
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

func TestLogsCommandFollowTransientRecoveryAndPermanentFailure(t *testing.T) {
	isolateEnv(t)

	// 1. Recover from transient 503, abrupt network drop, and 429 on status check.
	var (
		logCalls    atomic.Int32
		statusCalls atomic.Int32
	)
	recoveryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/telemetry/attempts/att_01/logs" {
			n := logCalls.Add(1)
			switch n {
			case 1:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"title":"Service Unavailable"}`)
				return
			case 2:
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
				w.WriteHeader(http.StatusBadGateway)
				return
			case 3:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"recovered-line"}]}`)
				return
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
		}
		if r.URL.Path == "/v1/telemetry/attempts/att_01" {
			n := statusCalls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"title":"Too Many Requests"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"att_01","state":"succeeded"}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer recoveryServer.Close()

	var stdout, stderr bytes.Buffer
	err := logsCmd(context.Background(), []string{
		"att_01", "--follow", "--poll-interval", "100ms", "--endpoint", recoveryServer.URL,
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("logs --follow transient recovery failed: %v", err)
	}
	if stdout.String() != "{\"offset\":1,\"message\":\"recovered-line\"}\n" {
		t.Fatalf("stdout = %q, want %q", stdout.String(), "{\"offset\":1,\"message\":\"recovered-line\"}\n")
	}
	if logCalls.Load() < 3 || statusCalls.Load() < 2 {
		t.Fatalf("expected retries on logs (%d) and status (%d)", logCalls.Load(), statusCalls.Load())
	}

	// 2. Permanent 4xx fails immediately without retrying.
	var permCalls atomic.Int32
	permServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		permCalls.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"title":"Not Found"}`)
	}))
	defer permServer.Close()

	stdout.Reset()
	err = logsCmd(context.Background(), []string{
		"att_missing", "--follow", "--poll-interval", "100ms", "--endpoint", permServer.URL,
	}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("permanent 404 err = %v; want 404 error", err)
	}
	if permCalls.Load() != 1 {
		t.Fatalf("permanent 404 made %d calls; want exactly 1 (no retry)", permCalls.Load())
	}

	// 3. Persistent 503 fails after bounded consecutive retries instead of spinning forever.
	var exhaustCalls atomic.Int32
	exhaustServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		exhaustCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"title":"Service Unavailable"}`)
	}))
	defer exhaustServer.Close()

	stdout.Reset()
	req := logsRequest{
		endpoint:     exhaustServer.URL,
		attemptID:    "att_01",
		follow:       true,
		pollInterval: 10 * time.Millisecond,
	}
	err = followAttemptLogs(context.Background(), req, &stdout)
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("persistent 503 err = %v; want 503 error", err)
	}
	if got := int(exhaustCalls.Load()); got != maxFollowRetries+1 {
		t.Fatalf("persistent 503 made %d calls; want %d", got, maxFollowRetries+1)
	}

	// 4. Backoff is capped at maxFollowBackoff.
	if d := followBackoff(2*time.Second, 4); d != maxFollowBackoff {
		t.Fatalf("followBackoff(2s, 4) = %v; want %v", d, maxFollowBackoff)
	}
}

func TestLogsCommandFormatsAndAllPagination(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "tok-secret-logs-all")

	var (
		mu      sync.Mutex
		cursors []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/attempts/att_01/logs" {
			http.NotFound(w, r)
			return
		}
		cursor := r.URL.Query().Get("cursor")
		mu.Lock()
		cursors = append(cursors, cursor)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch cursor {
		case "":
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"alpha"},{"offset":2,"message":"beta\n"}],"next_cursor":"2"}`)
		case "2":
			_, _ = io.WriteString(w, `{"items":[{"offset":3,"message":"gamma"}],"next_cursor":"3"}`)
		case "3":
			_, _ = io.WriteString(w, `{"items":[{"offset":4,"message":"delta"}]}`)
		default:
			_, _ = io.WriteString(w, `{"items":[]}`)
		}
	}))
	defer server.Close()

	// 1. Single-page default preserves raw API JSON (including next_cursor).
	out, _, err := runCLI(t, []string{"logs", "att_01", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs single default: %v", err)
	}
	wantRaw := "{\"items\":[{\"offset\":1,\"message\":\"alpha\"},{\"offset\":2,\"message\":\"beta\\n\"}],\"next_cursor\":\"2\"}\n"
	if out != wantRaw {
		t.Fatalf("single default output = %q, want %q", out, wantRaw)
	}

	// 2. Single-page --format json matches raw API JSON.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--format", "json", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs single --format json: %v", err)
	}
	if out != wantRaw {
		t.Fatalf("single --format json output = %q, want %q", out, wantRaw)
	}

	// 3. Single-page --format jsonl emits offset and message per line.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--format", "jsonl", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs single --format jsonl: %v", err)
	}
	wantSingleJSONL := "{\"offset\":1,\"message\":\"alpha\"}\n{\"offset\":2,\"message\":\"beta\\n\"}\n"
	if out != wantSingleJSONL {
		t.Fatalf("single --format jsonl = %q, want %q", out, wantSingleJSONL)
	}

	// 4. Single-page --format text emits plain message lines.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--format", "text", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs single --format text: %v", err)
	}
	if out != "alpha\nbeta\n" {
		t.Fatalf("single --format text = %q, want %q", out, "alpha\nbeta\n")
	}

	// 5. --all defaults to consolidated JSON across all pages.
	mu.Lock()
	cursors = nil
	mu.Unlock()
	out, stderrOut, err := runCLI(t, []string{"logs", "att_01", "--all", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --all: %v", err)
	}
	var page attemptLogsPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		t.Fatalf("decode logs --all JSON: %v (%q)", err, out)
	}
	if len(page.Items) != 4 || page.Items[0].Offset != 1 || page.Items[3].Offset != 4 || page.Items[3].Message != "delta" {
		t.Fatalf("unexpected --all items: %+v", page)
	}
	if page.NextCursor != "" {
		t.Fatalf("consolidated --all page has next_cursor=%q, want empty", page.NextCursor)
	}
	if strings.Contains(out, "tok-secret-logs-all") || strings.Contains(stderrOut, "tok-secret-logs-all") {
		t.Fatal("CHEF_AUTH_TOKEN leaked in output")
	}
	mu.Lock()
	gotCursors := append([]string(nil), cursors...)
	mu.Unlock()
	if strings.Join(gotCursors, ",") != ",2,3" {
		t.Fatalf("--all cursors = %v, want ['', '2', '3']", gotCursors)
	}

	// 6. --all --format jsonl emits all records as JSONL.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--cursor", "2", "--format", "jsonl", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --all --format jsonl: %v", err)
	}
	wantAllJSONL := "{\"offset\":3,\"message\":\"gamma\"}\n{\"offset\":4,\"message\":\"delta\"}\n"
	if out != wantAllJSONL {
		t.Fatalf("--all --format jsonl = %q, want %q", out, wantAllJSONL)
	}

	// 7. --all --format text emits all messages as plain text.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--format", "text", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --all --format text: %v", err)
	}
	if out != "alpha\nbeta\ngamma\ndelta\n" {
		t.Fatalf("--all --format text = %q, want %q", out, "alpha\nbeta\ngamma\ndelta\n")
	}

	// 8. Help text documents --format, --all, and --follow default format.
	_, helpErr, err := runCLI(t, []string{"logs", "--help"}, "")
	if err != nil {
		t.Fatalf("logs --help: %v", err)
	}
	for _, want := range []string{"--all", "--format", "jsonl", "text"} {
		if !strings.Contains(helpErr, want) {
			t.Fatalf("logs --help missing %q in %q", want, helpErr)
		}
	}
}

func TestLogsCommandAllCycleDetectionAndEmptyPages(t *testing.T) {
	isolateEnv(t)

	var hits atomic.Int32
	cycleServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("cursor") {
		case "":
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"one"}],"next_cursor":"c1"}`)
		case "c1":
			// Repeats c1 to simulate a server cursor cycle.
			_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"two"}],"next_cursor":"c1"}`)
		default:
			_, _ = io.WriteString(w, `{"items":[]}`)
		}
	}))
	defer cycleServer.Close()

	out, _, err := runCLI(t, []string{"logs", "att_01", "--all", "--endpoint", cycleServer.URL}, "")
	if err != nil {
		t.Fatalf("logs --all cycle: %v", err)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("cycle pagination made %d requests, want 2", got)
	}
	var page attemptLogsPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		t.Fatalf("decode cycle output: %v", err)
	}
	if len(page.Items) != 2 {
		t.Fatalf("cycle items = %+v, want 2 items", page.Items)
	}

	// Empty page emits {"items":[]} (not null).
	emptyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[]}`)
	}))
	defer emptyServer.Close()

	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--endpoint", emptyServer.URL}, "")
	if err != nil {
		t.Fatalf("logs --all empty: %v", err)
	}
	if out != "{\"items\":[]}\n" {
		t.Fatalf("empty --all output = %q, want %q", out, "{\"items\":[]}\n")
	}
}

func TestLogsCommandValidationFailsBeforeHTTP(t *testing.T) {
	isolateEnv(t)

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cases := []struct {
		name     string
		args     []string
		wantText []string
	}{
		{
			name:     "follow with json format",
			args:     []string{"logs", "att_01", "--follow", "--format", "json", "--endpoint", server.URL},
			wantText: []string{"--format json", "--format jsonl", "--format text"},
		},
		{
			name:     "all combined with follow",
			args:     []string{"logs", "att_01", "--all", "--follow", "--endpoint", server.URL},
			wantText: []string{"--all", "--follow"},
		},
		{
			name:     "unknown format",
			args:     []string{"logs", "att_01", "--format", "yaml", "--endpoint", server.URL},
			wantText: []string{"invalid --format", "yaml"},
		},
		{
			name:     "empty explicit format",
			args:     []string{"logs", "att_01", "--format", "", "--endpoint", server.URL},
			wantText: []string{"invalid --format"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := runCLI(t, tc.args, "")
			if err == nil {
				t.Fatalf("%v unexpectedly succeeded", tc.args)
			}
			for _, want := range tc.wantText {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q missing %q", err.Error(), want)
				}
			}
		})
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("validation failures made %d HTTP requests, want 0", got)
	}
}

func TestLogsCommandAllRetriesTransientFailures(t *testing.T) {
	isolateEnv(t)

	// Mid-pagination transient 429 and 503 recover cleanly without duplicating records.
	var page2Attempts atomic.Int32
	transientServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("cursor") {
		case "":
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"p1"}],"next_cursor":"1"}`)
		case "1":
			n := page2Attempts.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"detail":"rate limited"}`)
				return
			}
			if n == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"detail":"temporarily unavailable"}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"p2"}]}`)
		default:
			_, _ = io.WriteString(w, `{"items":[]}`)
		}
	}))
	defer transientServer.Close()

	out, _, err := runCLI(t, []string{"logs", "att_01", "--all", "--format", "jsonl", "--poll-interval", "10ms", "--endpoint", transientServer.URL}, "")
	if err != nil {
		t.Fatalf("logs --all transient recovery: %v", err)
	}
	if page2Attempts.Load() != 3 {
		t.Fatalf("page2Attempts = %d, want 3", page2Attempts.Load())
	}
	wantStream := "{\"offset\":1,\"message\":\"p1\"}\n{\"offset\":2,\"message\":\"p2\"}\n"
	if out != wantStream {
		t.Fatalf("recovered jsonl output = %q, want %q", out, wantStream)
	}

	// Permanent 404 fails immediately without retry.
	var notFoundHits atomic.Int32
	notFoundServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		notFoundHits.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"detail":"attempt not found"}`)
	}))
	defer notFoundServer.Close()

	if _, _, err := runCLI(t, []string{"logs", "att_01", "--all", "--poll-interval", "10ms", "--endpoint", notFoundServer.URL}, ""); err == nil {
		t.Fatal("expected error on 404")
	}
	if got := notFoundHits.Load(); got != 1 {
		t.Fatalf("404 made %d attempts, want 1", got)
	}

	// Retry exhaustion surfaces final 503 error.
	var exhaustHits atomic.Int32
	exhaustServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		exhaustHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"detail":"still unavailable"}`)
	}))
	defer exhaustServer.Close()

	if _, _, err := runCLI(t, []string{"logs", "att_01", "--all", "--poll-interval", "10ms", "--endpoint", exhaustServer.URL}, ""); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("exhaustion err = %v, want 503 error", err)
	}
	if got := exhaustHits.Load(); got != maxFollowRetries+1 {
		t.Fatalf("exhaustion made %d attempts, want %d", got, maxFollowRetries+1)
	}
}
