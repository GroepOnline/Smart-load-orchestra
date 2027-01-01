package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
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
	if stdout.String() != "recovered-line\n" {
		t.Fatalf("stdout = %q, want %q", stdout.String(), "recovered-line\n")
	}
	if logCalls.Load() < 3 || statusCalls.Load() < 2 {
		t.Fatalf("expected retries on logs (%d) and status (%d)", logCalls.Load(), statusCalls.Load())
	}

	// 2. Permanent 4xx fails immediately without retrying (1 SSE probe -> 404 fallback + 1 polling attempt).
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
	if permCalls.Load() != 2 {
		t.Fatalf("permanent 404 made %d calls; want 2 (SSE probe + polling fallback, no retry)", permCalls.Load())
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

func TestLogsCommandFollowJSON(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "tok-secret-logs-json")

	var (
		mu        sync.Mutex
		attChecks int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/telemetry/attempts/att_01/logs" {
			mu.Lock()
			checks := attChecks
			mu.Unlock()
			cursor := r.URL.Query().Get("cursor")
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

	var stdout, stderr bytes.Buffer
	err := logsCmd(context.Background(), []string{
		"att_01", "--follow", "--json", "--poll-interval", "10ms", "--endpoint", server.URL,
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("logs --follow --json: %v", err)
	}
	if strings.Contains(stdout.String(), "tok-secret-logs-json") || strings.Contains(stderr.String(), "tok-secret-logs-json") {
		t.Fatal("CHEF_AUTH_TOKEN leaked in output")
	}

	rawLines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	want := []attemptLogRecord{
		{Offset: 1, Message: "line-1"},
		{Offset: 2, Message: "line-2"},
		{Offset: 3, Message: "line-3-final\n"},
	}
	if len(rawLines) != len(want) {
		t.Fatalf("got %d JSONL lines (%q), want %d", len(rawLines), stdout.String(), len(want))
	}
	for i, line := range rawLines {
		var got attemptLogRecord
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("line %d is not valid JSON (%q): %v", i, line, err)
		}
		if got != want[i] {
			t.Fatalf("line %d = %+v, want %+v", i, got, want[i])
		}
	}
}

func TestLogsCommandAllPaginationAndCycleDetection(t *testing.T) {
	isolateEnv(t)

	// 1. Multi-page pagination with --all, --all --json, single-page --json, and --cursor --all.
	var (
		mu      sync.Mutex
		cursors []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/attempts/att_01/logs" {
			http.NotFound(w, r)
			return
		}
		c := r.URL.Query().Get("cursor")
		mu.Lock()
		cursors = append(cursors, c)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch c {
		case "":
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"p1"}],"next_cursor":"1"}`)
		case "1":
			_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"p2"}],"next_cursor":"2"}`)
		case "2":
			_, _ = io.WriteString(w, `{"items":[{"offset":3,"message":"p3"}]}`)
		default:
			_, _ = io.WriteString(w, `{"items":[]}`)
		}
	}))
	defer server.Close()

	// Single-page mode accepts --json without error.
	out, _, err := runCLI(t, []string{"logs", "att_01", "--json", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --json: %v", err)
	}
	var singlePage attemptLogsPage
	if err := json.Unmarshal([]byte(out), &singlePage); err != nil {
		t.Fatalf("decode logs --json: %v (%q)", err, out)
	}
	if len(singlePage.Items) != 1 || singlePage.Items[0].Offset != 1 || singlePage.NextCursor != "1" {
		t.Fatalf("unexpected single-page --json: %+v", singlePage)
	}

	// --all and --all --json both consolidate all pages into one JSON object.
	for _, args := range [][]string{
		{"logs", "att_01", "--all", "--endpoint", server.URL},
		{"logs", "att_01", "--all", "--json", "--endpoint", server.URL},
	} {
		mu.Lock()
		cursors = nil
		mu.Unlock()

		out, _, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		var page attemptLogsPage
		if err := json.Unmarshal([]byte(out), &page); err != nil {
			t.Fatalf("decode %v output: %v (%q)", args, err, out)
		}
		if len(page.Items) != 3 || page.Items[0].Offset != 1 || page.Items[1].Offset != 2 || page.Items[2].Offset != 3 {
			t.Fatalf("unexpected %v items: %+v", args, page.Items)
		}
		if page.NextCursor != "" || strings.Contains(out, `"next_cursor"`) {
			t.Fatalf("expected consolidated output without next_cursor, got %q", out)
		}
		mu.Lock()
		gotCursors := append([]string(nil), cursors...)
		mu.Unlock()
		if len(gotCursors) != 3 || gotCursors[0] != "" || gotCursors[1] != "1" || gotCursors[2] != "2" {
			t.Fatalf("cursors = %v, want [\"\" \"1\" \"2\"]", gotCursors)
		}
	}

	// Empty --all output encodes items as [] rather than null.
	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--cursor", "99", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("logs --all empty: %v", err)
	}
	if strings.TrimSpace(out) != `{"items":[]}` {
		t.Fatalf("empty --all output = %q, want %q", strings.TrimSpace(out), `{"items":[]}`)
	}

	// 2. Cursor cycle detection terminates cleanly without spinning forever.
	var cycleHits atomic.Int32
	cycleServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cycleHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("cursor") {
		case "":
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"a"}],"next_cursor":"1"}`)
		case "1":
			_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"b"}],"next_cursor":"2"}`)
		default:
			_, _ = io.WriteString(w, `{"items":[{"offset":3,"message":"c"}],"next_cursor":"1"}`)
		}
	}))
	defer cycleServer.Close()

	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--endpoint", cycleServer.URL}, "")
	if err != nil {
		t.Fatalf("logs --all cycle: %v", err)
	}
	if cycleHits.Load() != 3 {
		t.Fatalf("cycle hits = %d, want 3", cycleHits.Load())
	}
	var cyclePage attemptLogsPage
	if err := json.Unmarshal([]byte(out), &cyclePage); err != nil {
		t.Fatalf("decode cycle output: %v (%q)", err, out)
	}
	if len(cyclePage.Items) != 3 {
		t.Fatalf("cycle items = %+v, want 3 items", cyclePage.Items)
	}

	// Initial --cursor cycle breaks on the first page.
	cycleHits.Store(0)
	out, _, err = runCLI(t, []string{"logs", "att_01", "--all", "--cursor", "1", "--endpoint", cycleServer.URL}, "")
	if err != nil {
		t.Fatalf("logs --all initial cursor cycle: %v", err)
	}
	if cycleHits.Load() != 2 {
		t.Fatalf("initial cursor cycle hits = %d, want 2", cycleHits.Load())
	}
	if err := json.Unmarshal([]byte(out), &cyclePage); err != nil {
		t.Fatalf("decode initial cursor cycle output: %v (%q)", err, out)
	}
	if len(cyclePage.Items) != 2 {
		t.Fatalf("initial cursor cycle items = %+v, want 2 items", cyclePage.Items)
	}

	// 3. Transient 429/503 on a later page recovers and completes the export.
	var page2Calls atomic.Int32
	retryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/attempts/att_01/logs" {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("cursor") {
		case "":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"p1"}],"next_cursor":"1"}`)
		case "1":
			switch page2Calls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"title":"Too Many Requests"}`)
			case 2:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"title":"Service Unavailable"}`)
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[{"offset":2,"message":"p2"}],"next_cursor":"2"}`)
			}
		case "2":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"offset":3,"message":"p3"}]}`)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[]}`)
		}
	}))
	defer retryServer.Close()

	var retryOut bytes.Buffer
	if err := fetchAllAttemptLogs(context.Background(), logsRequest{
		endpoint:     retryServer.URL,
		attemptID:    "att_01",
		all:          true,
		pollInterval: 10 * time.Millisecond,
	}, &retryOut); err != nil {
		t.Fatalf("logs --all transient recovery failed: %v", err)
	}
	if page2Calls.Load() != 3 {
		t.Fatalf("page 2 calls = %d, want 3 (429, 503, then 200)", page2Calls.Load())
	}
	var recoveredPage attemptLogsPage
	if err := json.Unmarshal(retryOut.Bytes(), &recoveredPage); err != nil {
		t.Fatalf("decode recovered output: %v (%q)", err, retryOut.String())
	}
	if len(recoveredPage.Items) != 3 || recoveredPage.Items[0].Offset != 1 || recoveredPage.Items[1].Offset != 2 || recoveredPage.Items[2].Offset != 3 {
		t.Fatalf("recovered items = %+v, want offsets 1, 2, 3", recoveredPage.Items)
	}

	// 4. Permanent 4xx during --all fails immediately without retrying.
	var permCalls atomic.Int32
	permServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		permCalls.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"title":"Not Found"}`)
	}))
	defer permServer.Close()

	if _, _, err := runCLI(t, []string{"logs", "att_missing", "--all", "--endpoint", permServer.URL}, ""); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("logs --all 404 err = %v, want 404 error", err)
	}
	if permCalls.Load() != 1 {
		t.Fatalf("logs --all 404 made %d calls, want 1", permCalls.Load())
	}

	// 5. Persistent 500 during --all fails after bounded retries.
	var errCalls atomic.Int32
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		errCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"title":"Internal Server Error"}`)
	}))
	defer errServer.Close()

	var errOut bytes.Buffer
	if err := fetchAllAttemptLogs(context.Background(), logsRequest{
		endpoint:     errServer.URL,
		attemptID:    "att_01",
		all:          true,
		pollInterval: 10 * time.Millisecond,
	}, &errOut); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("logs --all 500 err = %v, want 500 error", err)
	}
	if got := int(errCalls.Load()); got != maxFollowRetries+1 {
		t.Fatalf("logs --all persistent 500 made %d calls, want %d", got, maxFollowRetries+1)
	}
}

func TestLogsCommandAllFollowRejectionAndHelp(t *testing.T) {
	isolateEnv(t)

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	_, _, err := runCLI(t, []string{"logs", "att_01", "--all", "--follow", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "--all") || !strings.Contains(err.Error(), "--follow") {
		t.Fatalf("logs --all --follow err = %v, want clear validation error mentioning --all and --follow", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("logs --all --follow sent %d HTTP requests, want 0", hits.Load())
	}

	_, stderr, err := runCLI(t, []string{"logs", "--help"}, "")
	if err != nil {
		t.Fatalf("logs --help: %v", err)
	}
	for _, want := range []string{"--follow", "plain text", "--json", "--all"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("logs --help output missing %q:\n%s", want, stderr)
		}
	}
}

func TestIsTransientFollowErrorUnifiedHTTPStatus(t *testing.T) {
	isolateEnv(t)

	for _, status := range []int{
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	} {
		if !isTransientFollowError(&httpStatusError{statusCode: status, msg: http.StatusText(status)}) {
			t.Errorf("isTransientFollowError(%d) = false; want true", status)
		}
	}
	for _, status := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusNotImplemented,
		http.StatusHTTPVersionNotSupported,
	} {
		if isTransientFollowError(&httpStatusError{statusCode: status, msg: http.StatusText(status)}) {
			t.Errorf("isTransientFollowError(%d) = true; want false", status)
		}
	}

	// Verify logs --follow retries 408 and fails fast on 501 and 505.
	var timeoutCalls atomic.Int32
	timeoutServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/telemetry/attempts/att_01/logs" {
			switch timeoutCalls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusRequestTimeout)
				_, _ = io.WriteString(w, `{"title":"Request Timeout"}`)
				return
			case 2:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[{"offset":1,"message":"after-408"}]}`)
				return
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"items":[]}`)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"att_01","state":"succeeded"}`)
	}))
	defer timeoutServer.Close()

	var stdout bytes.Buffer
	if err := followAttemptLogs(context.Background(), logsRequest{
		endpoint:     timeoutServer.URL,
		attemptID:    "att_01",
		follow:       true,
		pollInterval: 10 * time.Millisecond,
	}, &stdout); err != nil {
		t.Fatalf("logs --follow 408 retry failed: %v", err)
	}
	if stdout.String() != "after-408\n" || timeoutCalls.Load() < 2 {
		t.Fatalf("stdout=%q calls=%d; want after-408 after >=2 calls", stdout.String(), timeoutCalls.Load())
	}

	for _, status := range []int{http.StatusNotImplemented, http.StatusHTTPVersionNotSupported} {
		var calls atomic.Int32
		failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(status)
			_, _ = io.WriteString(w, http.StatusText(status))
		}))
		stdout.Reset()
		err := followAttemptLogs(context.Background(), logsRequest{
			endpoint:     failServer.URL,
			attemptID:    "att_01",
			follow:       true,
			pollInterval: 10 * time.Millisecond,
		}, &stdout)
		failServer.Close()
		if err == nil {
			t.Fatalf("logs --follow status %d succeeded; want error", status)
		}
		wantCalls := int32(1)
		if status == http.StatusNotImplemented {
			// 501 triggers SSE-to-polling fallback (1 SSE probe + 1 polling attempt, no retry).
			wantCalls = 2
		}
		if got := calls.Load(); got != wantCalls {
			t.Fatalf("logs --follow status %d made %d calls; want %d", status, got, wantCalls)
		}
	}
}
