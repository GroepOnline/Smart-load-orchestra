package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func makeTestEvent(id, createdAt, evType string, shard int, jobID string) telemetryEvent {
	data := map[string]any{}
	if jobID != "" {
		data["job_id"] = jobID
	}
	return telemetryEvent{
		ID:            id,
		SchemaVersion: "1.0",
		Revision:      1,
		CreatedAt:     createdAt,
		UpdatedAt:     createdAt,
		Type:          evType,
		Shard:         shard,
		Data:          data,
	}
}

func TestUsageIncludesOverviewAndEvents(t *testing.T) {
	isolateEnv(t)
	out, _, err := runCLI(t, []string{"help"}, "")
	if err != nil {
		t.Fatalf("help: %v", err)
	}
	for _, want := range []string{"overview", "events"} {
		if !strings.Contains(out, want) {
			t.Errorf("usage missing %q:\n%s", want, out)
		}
	}
	for _, cmd := range []string{"overview", "events"} {
		if _, _, err := runCLI(t, []string{cmd, "-h"}, ""); err != nil {
			t.Errorf("%s -h returned %v; want nil", cmd, err)
		}
	}
}

func TestOverviewTableAndJSON(t *testing.T) {
	isolateEnv(t)
	const secret = "tok-overview-secret-123"
	t.Setenv(envAuthToken, secret)

	var (
		mu       sync.Mutex
		gotPath  string
		gotAuth  string
		response = `{"snapshot_cursor":"evt_01J00000000000000000000001","systems":4,"queued_jobs":7,"awaiting_approval_jobs":2}`
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		body := response
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	// Default table output.
	out, _, err := runCLI(t, []string{"overview", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("overview table: %v", err)
	}
	for _, want := range []string{"SYSTEMS", "QUEUED_JOBS", "AWAITING_APPROVAL", "SNAPSHOT_CURSOR", "4", "7", "2", "evt_01J00000000000000000000001"} {
		if !strings.Contains(out, want) {
			t.Errorf("overview table missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, secret) {
		t.Fatalf("overview leaked credential: %q", out)
	}
	mu.Lock()
	if gotPath != telemetryOverviewPath || gotAuth != "Bearer "+secret {
		mu.Unlock()
		t.Fatalf("got path=%q auth=%q; want %q and Bearer token", gotPath, gotAuth, telemetryOverviewPath)
	}
	response = `{"snapshot_cursor":"","systems":0,"queued_jobs":0,"awaiting_approval_jobs":0}`
	mu.Unlock()

	// Empty cursor renders as "-".
	outEmpty, _, err := runCLI(t, []string{"overview", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("overview empty cursor: %v", err)
	}
	if !strings.Contains(outEmpty, "-") {
		t.Errorf("overview empty cursor missing '-':\n%s", outEmpty)
	}

	// JSON output.
	mu.Lock()
	response = `{"snapshot_cursor":"evt_01J00000000000000000000002","systems":2,"queued_jobs":3,"awaiting_approval_jobs":5}`
	mu.Unlock()
	outJSON, _, err := runCLI(t, []string{"overview", "--endpoint", server.URL, "--json"}, "")
	if err != nil {
		t.Fatalf("overview --json: %v", err)
	}
	var doc overviewDoc
	if err := json.Unmarshal([]byte(outJSON), &doc); err != nil {
		t.Fatalf("unmarshal overview --json: %v\n%s", err, outJSON)
	}
	if doc.Systems != 2 || doc.QueuedJobs != 3 || doc.AwaitingApprovalJobs != 5 || doc.SnapshotCursor != "evt_01J00000000000000000000002" {
		t.Fatalf("unexpected overviewDoc: %+v", doc)
	}
}

func TestOverviewValidationAndErrors(t *testing.T) {
	isolateEnv(t)
	const secret = "tok-overview-err-secret"
	t.Setenv(envAuthToken, secret)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, "denied for "+secret)
	}))
	defer server.Close()

	for _, badArgs := range [][]string{
		{"overview", "--endpoint", server.URL, "extra"},
		{"overview"},
		{"overview", "--bogus"},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
	}

	_, _, err := runCLI(t, []string{"overview", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 error, got %v", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked secret: %v", err)
	}
}

func TestEventsOneShotPaginationFilteringAndOutput(t *testing.T) {
	isolateEnv(t)
	ev1 := makeTestEvent("evt_01", "2026-12-22T10:00:00Z", "job.queued", 1, "job_A")
	ev2 := makeTestEvent("evt_02", "2026-12-22T10:00:01Z", "attempt.started", 2, "job_B")
	ev3 := makeTestEvent("evt_03", "2026-12-22T10:00:02Z", "job.queued", 3, "job_A")
	ev4 := makeTestEvent("evt_04", "2026-12-22T10:00:03Z", "system.heartbeat", 0, "")

	var (
		mu      sync.Mutex
		cursors []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsPath {
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		c := r.URL.Query().Get("cursor")
		mu.Lock()
		cursors = append(cursors, c)
		mu.Unlock()
		var page telemetryEventsPage
		switch c {
		case "":
			page = telemetryEventsPage{Items: []telemetryEvent{ev1, ev2}, NextCursor: "evt_02"}
		case "evt_02":
			page = telemetryEventsPage{Items: []telemetryEvent{ev3, ev4}}
		default:
			page = telemetryEventsPage{Items: []telemetryEvent{}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	defer server.Close()

	// Default one-shot (no --all, no --limit) fetches exactly one page and writes continuation hint to stderr.
	out, stderrOut, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--type", "job.queued", "--job-id", "job_A",
	}, "")
	if err != nil {
		t.Fatalf("events default single-page table: %v", err)
	}
	for _, want := range []string{"CREATED_AT", "ID", "TYPE", "SHARD", "JOB_ID", "evt_01", "job_A"} {
		if !strings.Contains(out, want) {
			t.Errorf("single-page table missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "evt_02") || strings.Contains(out, "evt_03") || strings.Contains(out, "evt_04") {
		t.Errorf("single-page table contained unexpected events:\n%s", out)
	}
	if strings.Contains(out, "--cursor") {
		t.Errorf("stdout should not contain continuation hint:\n%s", out)
	}
	if !strings.Contains(stderrOut, "evt_02") || !strings.Contains(stderrOut, "--cursor") {
		t.Errorf("stderr missing continuation cursor hint for evt_02:\n%s", stderrOut)
	}
	mu.Lock()
	if len(cursors) != 1 || cursors[0] != "" {
		mu.Unlock()
		t.Fatalf("default single-page cursors = %v; want [\"\"]", cursors)
	}
	cursors = nil
	mu.Unlock()

	// --all traverses all pages (table output) with no continuation hint when exhausted.
	outAll, stderrAll, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--all", "--type", "job.queued", "--job-id", "job_A",
	}, "")
	if err != nil {
		t.Fatalf("events --all filtered table: %v", err)
	}
	for _, want := range []string{"CREATED_AT", "ID", "TYPE", "SHARD", "JOB_ID", "evt_01", "evt_03", "job_A"} {
		if !strings.Contains(outAll, want) {
			t.Errorf("--all table missing %q:\n%s", want, outAll)
		}
	}
	if strings.Contains(outAll, "evt_02") || strings.Contains(outAll, "evt_04") {
		t.Errorf("--all table contained filtered-out events:\n%s", outAll)
	}
	if strings.TrimSpace(stderrAll) != "" {
		t.Errorf("--all exhausted stderr = %q; want empty", stderrAll)
	}

	// Table output with --limit truncating mid-page prints continuation hint to stderr and clean table to stdout.
	outLimitTable, stderrLimitTable, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--limit", "1",
	}, "")
	if err != nil {
		t.Fatalf("events --limit 1 table: %v", err)
	}
	if !strings.Contains(outLimitTable, "evt_01") || strings.Contains(outLimitTable, "evt_02") {
		t.Errorf("limit table output unexpected:\n%s", outLimitTable)
	}
	if strings.Contains(outLimitTable, "--cursor") {
		t.Errorf("limit table stdout should not contain cursor hint:\n%s", outLimitTable)
	}
	if !strings.Contains(stderrLimitTable, "evt_01") || !strings.Contains(stderrLimitTable, "--cursor") {
		t.Errorf("limit table stderr missing cursor hint for evt_01:\n%s", stderrLimitTable)
	}

	// JSON output with --limit truncating mid-page sets next_cursor and keeps stderr clean.
	outJSON, stderrJSON, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--limit", "1", "--json",
	}, "")
	if err != nil {
		t.Fatalf("events --limit 1 --json: %v", err)
	}
	if strings.TrimSpace(stderrJSON) != "" {
		t.Errorf("--json stderr = %q; want empty", stderrJSON)
	}
	var page telemetryEventsPage
	if err := json.Unmarshal([]byte(outJSON), &page); err != nil {
		t.Fatalf("unmarshal events --json: %v\n%s", err, outJSON)
	}
	if len(page.Items) != 1 || page.Items[0].ID != "evt_01" || page.NextCursor != "evt_01" {
		t.Fatalf("unexpected truncated page: %+v", page)
	}

	// Starting from --cursor evt_02 renders ev4 with "-" for missing job_id and empty stderr.
	outCursor, stderrCursor, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--cursor", "evt_02",
	}, "")
	if err != nil {
		t.Fatalf("events --cursor: %v", err)
	}
	if !strings.Contains(outCursor, "evt_04") || !strings.Contains(outCursor, "-") {
		t.Errorf("expected evt_04 with '-' job_id:\n%s", outCursor)
	}
	if strings.TrimSpace(stderrCursor) != "" {
		t.Errorf("last page stderr = %q; want empty", stderrCursor)
	}
}

func TestEventsCursorLoopGuardAndValidation(t *testing.T) {
	isolateEnv(t)
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		// Always returns the same next_cursor to simulate a server loop.
		_ = json.NewEncoder(w).Encode(telemetryEventsPage{
			Items:      []telemetryEvent{makeTestEvent("evt_loop", "2026-12-22T10:00:00Z", "job.queued", 0, "job_1")},
			NextCursor: "evt_loop",
		})
	}))
	defer server.Close()

	// Single-page default fetches exactly one page and returns next_cursor.
	outDefault, _, err := runCLI(t, []string{"events", "--endpoint", server.URL, "--json"}, "")
	if err != nil {
		t.Fatalf("events default single-page: %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("single-page hits = %d; want 1", got)
	}
	var defaultPage telemetryEventsPage
	if err := json.Unmarshal([]byte(outDefault), &defaultPage); err != nil {
		t.Fatalf("unmarshal default page: %v", err)
	}
	if len(defaultPage.Items) != 1 || defaultPage.NextCursor != "evt_loop" {
		t.Fatalf("unexpected default page: %+v", defaultPage)
	}

	// Loop protection under --all and --limit terminates on repeated next_cursor.
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "all", args: []string{"events", "--endpoint", server.URL, "--all", "--json"}},
		{name: "limit", args: []string{"events", "--endpoint", server.URL, "--limit", "5", "--json"}},
	} {
		hits.Store(0)
		out, _, err := runCLI(t, tc.args, "")
		if err != nil {
			t.Fatalf("events loop guard (%s): %v", tc.name, err)
		}
		if got := hits.Load(); got != 2 {
			t.Fatalf("%s hits = %d; want 2 (initial + 1 repeated cursor stop)", tc.name, got)
		}
		var page telemetryEventsPage
		if err := json.Unmarshal([]byte(out), &page); err != nil {
			t.Fatalf("%s unmarshal: %v", tc.name, err)
		}
		if len(page.Items) != 2 {
			t.Fatalf("%s len(items) = %d; want 2", tc.name, len(page.Items))
		}
	}

	hits.Store(0)
	for _, badArgs := range [][]string{
		{"events", "--endpoint", server.URL, "--limit", "0"},
		{"events", "--endpoint", server.URL, "--limit", "-3"},
		{"events", "--endpoint", server.URL, "--all", "--follow"},
		{"events", "--endpoint", server.URL, "--all", "--limit", "5"},
		{"events", "--endpoint", server.URL, "extra"},
		{"events"},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("invalid flag invocations made %d HTTP requests; want 0", got)
	}
}

func TestEventsFollowSSEReconnectAndComments(t *testing.T) {
	isolateEnv(t)
	const secret = "tok-sse-secret-999"
	t.Setenv(envAuthToken, secret)

	ev1 := makeTestEvent("evt_10", "2026-12-22T11:00:00Z", "job.queued", 1, "job_X")
	evSkip := makeTestEvent("evt_11", "2026-12-22T11:00:01Z", "system.heartbeat", 2, "job_Y")
	ev2 := makeTestEvent("evt_12", "2026-12-22T11:00:02Z", "job.queued", 3, "job_X")

	raw1, _ := json.Marshal(ev1)
	rawSkip, _ := json.Marshal(evSkip)

	var (
		mu       sync.Mutex
		requests []string
		attempt  int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsStreamPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("Accept = %q; want text/event-stream", r.Header.Get("Accept"))
		}
		mu.Lock()
		attempt++
		cur := attempt
		requests = append(requests, r.URL.Query().Get("cursor"))
		mu.Unlock()

		switch cur {
		case 1:
			// Transient 503 should trigger reconnect.
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "temporarily unavailable")
		case 2:
			// Deliver retry hint, keepalive comment, ev1, filtered evSkip, error comment, then EOF.
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "retry: 5\n\n: keepalive\n\nid: evt_10\nevent: job.queued\ndata: %s\n\n", raw1)
			_, _ = fmt.Fprintf(w, "id: evt_11\nevent: system.heartbeat\ndata: %s\n\n: event read failed\n\n", rawSkip)
		default:
			// Resume with cursor=evt_11 and deliver multi-line JSON data for ev2.
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			pretty2, _ := json.MarshalIndent(ev2, "", "  ")
			_, _ = fmt.Fprintf(w, "id: evt_12\nevent: job.queued\n")
			for line := range strings.SplitSeq(string(pretty2), "\n") {
				_, _ = fmt.Fprintf(w, "data: %s\n", line)
			}
			_, _ = io.WriteString(w, "\n")
		}
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := eventsCmd(ctx, []string{
		"--endpoint", server.URL,
		"--follow",
		"--json",
		"--type", "job.queued",
		"--job-id", "job_X",
		"--limit", "2",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("events --follow: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d NDJSON lines; want 2:\n%s", len(lines), stdout.String())
	}
	var got1, got2 telemetryEvent
	if err := json.Unmarshal([]byte(lines[0]), &got1); err != nil {
		t.Fatalf("unmarshal line 1: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &got2); err != nil {
		t.Fatalf("unmarshal line 2: %v", err)
	}
	if got1.ID != "evt_10" || got2.ID != "evt_12" {
		t.Fatalf("got IDs %q, %q; want evt_10, evt_12", got1.ID, got2.ID)
	}

	mu.Lock()
	gotReqs := append([]string(nil), requests...)
	mu.Unlock()
	if len(gotReqs) != 3 || gotReqs[0] != "" || gotReqs[1] != "" || gotReqs[2] != "evt_11" {
		t.Fatalf("reconnect cursors = %v; want [\"\" \"\" \"evt_11\"]", gotReqs)
	}
}

type notifyWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	needle  string
	matched chan struct{}
	once    sync.Once
}

func (w *notifyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	if w.needle != "" && strings.Contains(w.buf.String(), w.needle) {
		w.once.Do(func() { close(w.matched) })
	}
	w.mu.Unlock()
	return n, err
}

func (w *notifyWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestEventsFollowSIGINTAndLargeLine(t *testing.T) {
	isolateEnv(t)
	largePayload := strings.Repeat("a", 80*1024)
	ev := makeTestEvent("evt_big", "2026-12-22T12:00:00Z", "job.completed", 4, "job_big")
	ev.Data["blob"] = largePayload
	raw, _ := json.Marshal(ev)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "id: evt_big\nevent: job.completed\ndata: %s\n\n", raw)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stdout := &notifyWriter{
		needle:  "job_big\n",
		matched: make(chan struct{}),
	}
	var stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- eventsCmd(ctx, []string{"--endpoint", server.URL, "--follow"}, strings.NewReader(""), stdout, &stderr)
	}()

	select {
	case <-stdout.matched:
		cancel()
	case err := <-done:
		t.Fatalf("events --follow exited before emitting event: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for SSE event output")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("events --follow on SIGINT returned %v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("events --follow did not exit after context cancel")
	}
	out := stdout.String()
	for _, want := range []string{"CREATED_AT", "evt_big", "job.completed", "job_big"} {
		if !strings.Contains(out, want) {
			t.Errorf("follow table output missing %q:\n%s", want, out)
		}
	}
}

func TestEventsFollowNonTransientErrorAndRedaction(t *testing.T) {
	isolateEnv(t)
	const secret = "tok-sse-401-secret"
	t.Setenv(envAuthToken, secret)

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "forbidden "+secret)
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	err := eventsCmd(context.Background(), []string{
		"--endpoint", server.URL, "--follow",
	}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 error, got %v", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked secret: %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("403 retried %d times; want 1", got)
	}
}

func TestParseSSELineRetryBoundsAndOverflow(t *testing.T) {
	cases := []struct {
		name string
		line string
		want time.Duration
	}{
		{name: "valid_within_cap", line: "retry: 250", want: 250 * time.Millisecond},
		{name: "exact_cap", line: "retry: 5000", want: maxFollowBackoff},
		{name: "above_cap", line: "retry: 60000", want: maxFollowBackoff},
		{name: "int64_max_no_overflow", line: "retry: 9223372036854775807", want: maxFollowBackoff},
		{name: "zero_ignored", line: "retry: 0", want: defaultEventsRetryDelay},
		{name: "negative_ignored", line: "retry: -50", want: defaultEventsRetryDelay},
		{name: "non_numeric_ignored", line: "retry: abc", want: defaultEventsRetryDelay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var frame sseFrame
			state := &eventStreamState{retryDelay: defaultEventsRetryDelay}
			parseSSELine(tc.line, &frame, state)
			if state.retryDelay != tc.want {
				t.Fatalf("retryDelay = %v; want %v", state.retryDelay, tc.want)
			}
		})
	}
}

func TestEventsQueryParametersForwardedInOneShotAndFollow(t *testing.T) {
	isolateEnv(t)
	ev1 := makeTestEvent("evt_21", "2026-12-22T12:00:00Z", "job.queued", 1, "job_Q")
	ev2 := makeTestEvent("evt_22", "2026-12-22T12:00:01Z", "job.queued", 1, "job_Q")
	raw1, _ := json.Marshal(ev1)
	raw2, _ := json.Marshal(ev2)

	type recordedQuery struct {
		path      string
		cursor    string
		eventType string
		jobID     string
		limit     string
	}
	var (
		mu      sync.Mutex
		queries []recordedQuery
		sseHits int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		rec := recordedQuery{
			path:      r.URL.Path,
			cursor:    q.Get("cursor"),
			eventType: q.Get("type"),
			jobID:     q.Get("job_id"),
			limit:     q.Get("limit"),
		}
		mu.Lock()
		queries = append(queries, rec)
		if r.URL.Path == telemetryEventsStreamPath {
			sseHits++
		}
		curSSE := sseHits
		mu.Unlock()

		switch r.URL.Path {
		case telemetryEventsPath:
			w.Header().Set("Content-Type", "application/json")
			if rec.cursor == "" {
				_ = json.NewEncoder(w).Encode(telemetryEventsPage{
					Items:      []telemetryEvent{ev1},
					NextCursor: "evt_21",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(telemetryEventsPage{
				Items: []telemetryEvent{ev2},
			})
		case telemetryEventsStreamPath:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if curSSE == 1 {
				_, _ = fmt.Fprintf(w, "retry: 5\n\nid: evt_21\nevent: job.queued\ndata: %s\n\n", raw1)
				return
			}
			_, _ = fmt.Fprintf(w, "id: evt_22\nevent: job.queued\ndata: %s\n\n", raw2)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	// One-shot mode sends type, job_id, and decremented remaining limit across pages.
	out, _, err := runCLI(t, []string{
		"events", "--endpoint", server.URL,
		"--type", "job.queued", "--job-id", "job_Q", "--limit", "2", "--json",
	}, "")
	if err != nil {
		t.Fatalf("events one-shot: %v", err)
	}
	var page telemetryEventsPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		t.Fatalf("unmarshal one-shot: %v", err)
	}
	if len(page.Items) != 2 {
		t.Fatalf("len(page.Items) = %d; want 2", len(page.Items))
	}

	// Follow mode sends type, job_id, and decremented remaining limit across reconnects.
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := eventsCmd(ctx, []string{
		"--endpoint", server.URL, "--follow", "--json",
		"--type", "job.queued", "--job-id", "job_Q", "--limit", "2",
	}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("events --follow: %v", err)
	}

	mu.Lock()
	got := append([]recordedQuery(nil), queries...)
	mu.Unlock()
	want := []recordedQuery{
		{path: telemetryEventsPath, cursor: "", eventType: "job.queued", jobID: "job_Q", limit: "2"},
		{path: telemetryEventsPath, cursor: "evt_21", eventType: "job.queued", jobID: "job_Q", limit: "1"},
		{path: telemetryEventsStreamPath, cursor: "", eventType: "job.queued", jobID: "job_Q", limit: "2"},
		{path: telemetryEventsStreamPath, cursor: "evt_21", eventType: "job.queued", jobID: "job_Q", limit: "1"},
	}
	if len(got) != len(want) {
		t.Fatalf("recorded queries = %+v; want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("query[%d] = %+v; want %+v", i, got[i], want[i])
		}
	}
}

func TestEventsOneShotRetryAndFailFast(t *testing.T) {
	isolateEnv(t)
	ev1 := makeTestEvent("evt_r1", "2026-12-22T12:00:00Z", "job.queued", 1, "job_R")
	ev2 := makeTestEvent("evt_r2", "2026-12-22T12:00:01Z", "job.completed", 1, "job_R")

	var page1Calls, page2Calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsPath {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("cursor") {
		case "":
			switch page1Calls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusRequestTimeout)
				_, _ = io.WriteString(w, "request timeout")
			case 2:
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, "rate limited")
			default:
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(telemetryEventsPage{
					Items:      []telemetryEvent{ev1},
					NextCursor: "evt_r1",
				})
			}
		case "evt_r1":
			if page2Calls.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "service unavailable")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(telemetryEventsPage{
				Items: []telemetryEvent{ev2},
			})
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(telemetryEventsPage{Items: []telemetryEvent{}})
		}
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	err := listEventsOnce(context.Background(), eventsRequest{
		endpoint:   server.URL,
		all:        true,
		asJSON:     true,
		retryDelay: 5 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("listEventsOnce --all transient recovery failed: %v", err)
	}
	if page1Calls.Load() != 3 || page2Calls.Load() != 2 {
		t.Fatalf("calls = page1:%d page2:%d; want page1:3 page2:2", page1Calls.Load(), page2Calls.Load())
	}
	var page telemetryEventsPage
	if err := json.Unmarshal(stdout.Bytes(), &page); err != nil {
		t.Fatalf("decode recovered JSON: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].ID != "evt_r1" || page.Items[1].ID != "evt_r2" {
		t.Fatalf("unexpected items: %+v", page.Items)
	}
	if strings.TrimSpace(stderr.String()) != "" {
		t.Fatalf("expected empty stderr in --json mode, got %q", stderr.String())
	}

	// Non-retryable 501 and 505 fail immediately without retrying.
	for _, status := range []int{http.StatusNotImplemented, http.StatusHTTPVersionNotSupported} {
		var calls atomic.Int32
		failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(status)
			_, _ = io.WriteString(w, http.StatusText(status))
		}))
		var outBuf, errBuf bytes.Buffer
		err := listEventsOnce(context.Background(), eventsRequest{
			endpoint:   failServer.URL,
			all:        true,
			retryDelay: 5 * time.Millisecond,
		}, &outBuf, &errBuf)
		failServer.Close()
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%d", status)) {
			t.Fatalf("status %d err = %v; want error containing %d", status, err, status)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("status %d made %d calls; want 1 (fail fast)", status, got)
		}
	}
}

func TestEventsFollowReconnectDiagnosticsAndRetryPolicy(t *testing.T) {
	isolateEnv(t)
	const secret = "tok-sse-diag-secret-777"
	t.Setenv(envAuthToken, secret)

	ev1 := makeTestEvent("evt_d1", "2026-12-22T12:00:00Z", "job.queued", 1, "job_D")
	ev2 := makeTestEvent("evt_d2", "2026-12-22T12:00:01Z", "job.completed", 2, "job_D")
	raw1, _ := json.Marshal(ev1)
	raw2, _ := json.Marshal(ev2)

	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsStreamPath {
			http.NotFound(w, r)
			return
		}
		switch attempt.Add(1) {
		case 1:
			w.WriteHeader(http.StatusRequestTimeout)
			_, _ = io.WriteString(w, "timed out for "+secret)
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "unavailable for "+secret)
		case 3:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "id: evt_d1\nevent: job.queued\ndata: %s\n\n", raw1)
		default:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "id: evt_d2\nevent: job.completed\ndata: %s\n\n", raw2)
		}
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	err := followEvents(context.Background(), eventsRequest{
		endpoint:   server.URL,
		follow:     true,
		asJSON:     true,
		hasLimit:   true,
		limit:      2,
		retryDelay: 5 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("followEvents diagnostics test failed: %v", err)
	}
	if strings.Contains(stdout.String(), secret) || strings.Contains(stderr.String(), secret) {
		t.Fatalf("credential leaked in output:\nstdout=%q\nstderr=%q", stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String(), "reconnecting") {
		t.Fatalf("diagnostic text leaked to stdout: %q", stdout.String())
	}
	diag := stderr.String()
	for _, want := range []string{"(1/5)", "(2/5)", "5ms", "10ms", "cursor=-", "cursor=evt_d1", "408", "503", "stream closed"} {
		if !strings.Contains(diag, want) {
			t.Errorf("stderr diagnostics missing %q:\n%s", want, diag)
		}
	}

	// Non-retryable 501 and 505 fail immediately without reconnecting.
	for _, status := range []int{http.StatusNotImplemented, http.StatusHTTPVersionNotSupported} {
		var calls atomic.Int32
		failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(status)
			_, _ = io.WriteString(w, http.StatusText(status))
		}))
		var outBuf, errBuf bytes.Buffer
		err := followEvents(context.Background(), eventsRequest{
			endpoint:   failServer.URL,
			follow:     true,
			retryDelay: 5 * time.Millisecond,
		}, &outBuf, &errBuf)
		failServer.Close()
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%d", status)) {
			t.Fatalf("follow status %d err = %v; want error containing %d", status, err, status)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("follow status %d made %d calls; want 1 (fail fast)", status, got)
		}
		if strings.TrimSpace(errBuf.String()) != "" {
			t.Fatalf("follow fail-fast %d wrote unexpected stderr: %q", status, errBuf.String())
		}
	}
}

func TestEventsFollowStreamColumnAlignment(t *testing.T) {
	isolateEnv(t)
	events := []telemetryEvent{
		makeTestEvent("evt_1", "2026-12-22T12:00:00Z", "job.queued", 1, "job_short"),
		makeTestEvent("evt_01J00000000000000000000001", "2026-12-22T12:00:01.123456Z", "webhook.delivery_failed", 1234, "job_much_longer_id"),
		makeTestEvent("evt_mid", "2026-12-22T12:00:02Z", "system.heartbeat", 0, ""),
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, ev := range events {
			raw, _ := json.Marshal(ev)
			_, _ = fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, raw)
		}
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	err := followEvents(context.Background(), eventsRequest{
		endpoint:   server.URL,
		follow:     true,
		hasLimit:   true,
		limit:      len(events),
		retryDelay: 5 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("followEvents alignment: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if len(lines) != len(events)+1 {
		t.Fatalf("got %d lines; want %d:\n%s", len(lines), len(events)+1, stdout.String())
	}
	header := lines[0]
	idCol := strings.Index(header, "ID")
	typeCol := strings.Index(header, "TYPE")
	shardCol := strings.Index(header, "SHARD")
	jobCol := strings.Index(header, "JOB_ID")
	if idCol <= 0 || typeCol <= idCol || shardCol <= typeCol || jobCol <= shardCol {
		t.Fatalf("unexpected header column offsets (%d, %d, %d, %d): %q", idCol, typeCol, shardCol, jobCol, header)
	}
	wantJobIDs := []string{"job_short", "job_much_longer_id", "-"}
	for i, ev := range events {
		row := lines[i+1]
		if strings.HasSuffix(row, " ") {
			t.Errorf("row %d has trailing space: %q", i, row)
		}
		if !strings.HasPrefix(row[idCol:], ev.ID) {
			t.Errorf("row %d ID misaligned at col %d:\nheader: %s\nrow:    %s", i, idCol, header, row)
		}
		if !strings.HasPrefix(row[typeCol:], ev.Type) {
			t.Errorf("row %d TYPE misaligned at col %d:\nheader: %s\nrow:    %s", i, typeCol, header, row)
		}
		if !strings.HasPrefix(row[shardCol:], fmt.Sprintf("%d", ev.Shard)) {
			t.Errorf("row %d SHARD misaligned at col %d:\nheader: %s\nrow:    %s", i, shardCol, header, row)
		}
		if row[jobCol:] != wantJobIDs[i] {
			t.Errorf("row %d JOB_ID = %q at col %d; want %q:\nheader: %s\nrow:    %s", i, row[jobCol:], jobCol, wantJobIDs[i], header, row)
		}
	}
}
