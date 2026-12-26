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
		response = `{"snapshot_cursor":"evt_01J00000000000000000000001","systems":4,"queued_jobs":7}`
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
	for _, want := range []string{"SYSTEMS", "QUEUED_JOBS", "SNAPSHOT_CURSOR", "4", "7", "evt_01J00000000000000000000001"} {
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
	response = `{"snapshot_cursor":"","systems":0,"queued_jobs":0}`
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
	response = `{"snapshot_cursor":"evt_01J00000000000000000000002","systems":2,"queued_jobs":3}`
	mu.Unlock()
	outJSON, _, err := runCLI(t, []string{"overview", "--endpoint", server.URL, "--json"}, "")
	if err != nil {
		t.Fatalf("overview --json: %v", err)
	}
	var doc overviewDoc
	if err := json.Unmarshal([]byte(outJSON), &doc); err != nil {
		t.Fatalf("unmarshal overview --json: %v\n%s", err, outJSON)
	}
	if doc.Systems != 2 || doc.QueuedJobs != 3 || doc.SnapshotCursor != "evt_01J00000000000000000000002" {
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

	// Filter by type and job-id across multiple pages (table output).
	out, _, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--type", "job.queued", "--job-id", "job_A",
	}, "")
	if err != nil {
		t.Fatalf("events filtered table: %v", err)
	}
	for _, want := range []string{"CREATED_AT", "ID", "TYPE", "SHARD", "JOB_ID", "evt_01", "evt_03", "job_A"} {
		if !strings.Contains(out, want) {
			t.Errorf("table missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "evt_02") || strings.Contains(out, "evt_04") {
		t.Errorf("table contained filtered-out events:\n%s", out)
	}

	// JSON output with --limit truncating mid-page sets next_cursor.
	outJSON, _, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--limit", "1", "--json",
	}, "")
	if err != nil {
		t.Fatalf("events --limit 1 --json: %v", err)
	}
	var page telemetryEventsPage
	if err := json.Unmarshal([]byte(outJSON), &page); err != nil {
		t.Fatalf("unmarshal events --json: %v\n%s", err, outJSON)
	}
	if len(page.Items) != 1 || page.Items[0].ID != "evt_01" || page.NextCursor != "evt_01" {
		t.Fatalf("unexpected truncated page: %+v", page)
	}

	// Starting from --cursor evt_02 renders ev4 with "-" for missing job_id.
	outCursor, _, err := runCLI(t, []string{
		"events", "--endpoint", server.URL, "--cursor", "evt_02",
	}, "")
	if err != nil {
		t.Fatalf("events --cursor: %v", err)
	}
	if !strings.Contains(outCursor, "evt_04") || !strings.Contains(outCursor, "-") {
		t.Errorf("expected evt_04 with '-' job_id:\n%s", outCursor)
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

	out, _, err := runCLI(t, []string{"events", "--endpoint", server.URL, "--json"}, "")
	if err != nil {
		t.Fatalf("events loop guard: %v", err)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("hits = %d; want 2 (initial + 1 repeated cursor stop)", got)
	}
	var page telemetryEventsPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(page.Items) != 2 {
		t.Fatalf("len(items) = %d; want 2", len(page.Items))
	}

	for _, badArgs := range [][]string{
		{"events", "--endpoint", server.URL, "--limit", "0"},
		{"events", "--endpoint", server.URL, "--limit", "-3"},
		{"events", "--endpoint", server.URL, "extra"},
		{"events"},
	} {
		if _, _, err := runCLI(t, badArgs, ""); err == nil {
			t.Errorf("%v unexpectedly succeeded", badArgs)
		}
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
			for _, line := range strings.Split(string(pretty2), "\n") {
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
