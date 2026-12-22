package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestDLQListCommand(t *testing.T) {
	isolateEnv(t)
	var (
		mu      sync.Mutex
		queries []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/telemetry/dlq/sub_1" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("cursor") == "" {
			_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_1","endpoint":"https://hook.example","event_type":"job.failed","status_code":503,"last_error":"503","attempts":2,"first_failed_at":"2026-12-01T10:00:00Z","last_failed_at":"2026-12-01T10:01:00Z","payload_sha256":"aaa","payload_bytes":10}],"next_cursor":"c1","total_depth":2}`)
			return
		}
		_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_2","endpoint":"https://hook.example","event_type":"job.failed","status_code":503,"last_error":"503","attempts":2,"first_failed_at":"2026-12-01T10:02:00Z","last_failed_at":"2026-12-01T10:03:00Z","payload_sha256":"bbb","payload_bytes":12}],"total_depth":2}`)
	}))
	defer server.Close()

	// Single page with --limit and leading --endpoint.
	out, _, err := runCLI(t, []string{"dlq", "--endpoint", server.URL, "list", "sub_1", "--limit", "1"}, "")
	if err != nil {
		t.Fatalf("dlq list: %v", err)
	}
	if !strings.Contains(out, `"event_id":"evt_1"`) || !strings.Contains(out, `"next_cursor":"c1"`) {
		t.Fatalf("unexpected single-page output: %s", out)
	}

	// --all follows next_cursor and aggregates both pages.
	out, _, err = runCLI(t, []string{"dlq", "list", "sub_1", "--all", "--limit", "1", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("dlq list --all: %v", err)
	}
	var page dlqListPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		t.Fatalf("decode --all output: %v (%s)", err, out)
	}
	if len(page.Items) != 2 || page.Items[0].EventID != "evt_1" || page.Items[1].EventID != "evt_2" || page.TotalDepth != 2 {
		t.Fatalf("unexpected --all page: %+v", page)
	}

	// Help succeeds without error.
	if out, _, err := runCLI(t, []string{"dlq", "--help"}, ""); err != nil || !strings.Contains(out, "chef-cli dlq list") {
		t.Fatalf("dlq --help out=%q err=%v", out, err)
	}
	if _, _, err := runCLI(t, []string{"dlq", "list", "--help"}, ""); err != nil {
		t.Fatalf("dlq list --help: %v", err)
	}
}

func TestDLQReplaySingleEvent(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		key    string
		body   string
	}
	var (
		mu   sync.Mutex
		reqs []captured
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqs = append(reqs, captured{
			method: r.Method,
			path:   r.URL.Path,
			key:    r.Header.Get("Idempotency-Key"),
			body:   string(raw),
		})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"evt_42","state":"accepted"}`)
	}))
	defer server.Close()

	// --dry-run sends zero POST requests.
	out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--event-id", "evt_42", "--dry-run", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("single dry-run: %v", err)
	}
	if !strings.Contains(out, `"dry_run":true`) || !strings.Contains(out, `"evt_42"`) {
		t.Fatalf("unexpected dry-run output: %s", out)
	}
	if len(reqs) != 0 {
		t.Fatalf("dry-run sent %d requests, want 0", len(reqs))
	}

	// Explicit --idempotency-key.
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--event-id", "evt_42", "--idempotency-key", "custom-key-1", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("single replay explicit key: %v", err)
	}
	if !strings.Contains(out, `"state":"accepted"`) {
		t.Fatalf("unexpected replay output: %s", out)
	}
	if len(reqs) != 1 || reqs[0].method != http.MethodPost || reqs[0].path != "/v1/telemetry/dlq/sub_1/replay" || reqs[0].key != "custom-key-1" || !strings.Contains(reqs[0].body, `"event_id":"evt_42"`) {
		t.Fatalf("unexpected request: %+v", reqs)
	}

	// Automatic Idempotency-Key.
	if _, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--event-id", "evt_42", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("single replay auto key: %v", err)
	}
	if len(reqs) != 2 || !strings.HasPrefix(reqs[1].key, "cli-dlq-replay-") {
		t.Fatalf("unexpected auto key request: %+v", reqs[1])
	}

	// Transport error includes retry hint with --event-id and --idempotency-key.
	deadServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadServer.URL
	deadServer.Close()
	_, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--event-id", "evt_42", "--endpoint", deadURL}, "")
	if err == nil || !strings.Contains(err.Error(), "retry safely with --event-id evt_42 --idempotency-key cli-dlq-replay-") {
		t.Fatalf("expected transport retry hint, got err=%v", err)
	}
}

func TestDLQReplayOldestBatchAndStopOn4xx(t *testing.T) {
	isolateEnv(t)
	var (
		mu       sync.Mutex
		replayed []string
		keys     = map[string]bool{}
		fail4xx  bool
		fail5xx  bool
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/telemetry/dlq/sub_1" {
			if r.URL.Query().Get("cursor") == "" {
				_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_1","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:00:00Z","last_failed_at":"2026-12-01T10:00:00Z","payload_sha256":"a","payload_bytes":1},{"event_id":"evt_2","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:01:00Z","last_failed_at":"2026-12-01T10:01:00Z","payload_sha256":"b","payload_bytes":1}],"next_cursor":"c1","total_depth":3}`)
				return
			}
			_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_3","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:02:00Z","last_failed_at":"2026-12-01T10:02:00Z","payload_sha256":"c","payload_bytes":1}],"total_depth":3}`)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/telemetry/dlq/sub_1/replay" {
			var body struct {
				EventID string `json:"event_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			key := r.Header.Get("Idempotency-Key")
			mu.Lock()
			replayed = append(replayed, body.EventID)
			keys[key] = true
			do4xx := fail4xx
			do5xx := fail5xx
			mu.Unlock()
			if do4xx && body.EventID == "evt_2" {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"title":"Unprocessable","status":422}`)
				return
			}
			if do5xx && body.EventID == "evt_2" {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"title":"Unavailable","status":503}`)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"`+body.EventID+`","state":"accepted"}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	// --oldest 3 --dry-run lists all 3 oldest IDs and makes 0 POST calls.
	out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--dry-run", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("oldest dry-run: %v", err)
	}
	var dryReport dlqDryRunReport
	if err := json.Unmarshal([]byte(out), &dryReport); err != nil {
		t.Fatalf("decode dry-run: %v (%s)", err, out)
	}
	if !dryReport.DryRun || dryReport.Count != 3 || len(dryReport.EventIDs) != 3 || dryReport.EventIDs[0] != "evt_1" || dryReport.EventIDs[2] != "evt_3" {
		t.Fatalf("unexpected dry-run report: %+v", dryReport)
	}
	if len(replayed) != 0 {
		t.Fatalf("dry-run made POST calls: %v", replayed)
	}

	// --oldest 3 replays all 3 in order with distinct Idempotency-Key headers.
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("oldest replay: %v", err)
	}
	var report dlqBatchReplayReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("decode report: %v (%s)", err, out)
	}
	if report.Accepted != 3 || report.Failed != 0 || len(replayed) != 3 || len(keys) != 3 {
		t.Fatalf("report=%+v replayed=%v keys=%d", report, replayed, len(keys))
	}

	// --stop-on-4xx halts after evt_2 (422) and does not attempt evt_3; returns error.
	mu.Lock()
	replayed = nil
	fail4xx = true
	mu.Unlock()
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected non-zero error when batch replay hits 4xx")
	}
	var report4xx dlqBatchReplayReport
	if err := json.Unmarshal([]byte(out), &report4xx); err != nil {
		t.Fatalf("decode 4xx report: %v (%s)", err, out)
	}
	if report4xx.Accepted != 1 || report4xx.Failed != 1 || !report4xx.StoppedOn4xx || len(replayed) != 2 {
		t.Fatalf("stop-on-4xx report=%+v replayed=%v", report4xx, replayed)
	}

	// 5xx with --stop-on-4xx continues to evt_3 and returns non-zero error.
	mu.Lock()
	replayed = nil
	fail4xx = false
	fail5xx = true
	mu.Unlock()
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected non-zero error on 5xx failure")
	}
	var report5xx dlqBatchReplayReport
	if err := json.Unmarshal([]byte(out), &report5xx); err != nil {
		t.Fatalf("decode 5xx report: %v (%s)", err, out)
	}
	if report5xx.Accepted != 2 || report5xx.Failed != 1 || report5xx.StoppedOn4xx || len(replayed) != 3 {
		t.Fatalf("5xx report=%+v replayed=%v", report5xx, replayed)
	}
}

func TestDLQValidationErrors(t *testing.T) {
	isolateEnv(t)
	noReq := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noReq.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"dlq"}, "dlq requires a subcommand"},
		{[]string{"dlq", "unknown", "sub_1"}, "dlq requires a subcommand"},
		{[]string{"dlq", "list", "--endpoint", noReq.URL}, "dlq list requires exactly one subscription id"},
		{[]string{"dlq", "list", "../bad", "--endpoint", noReq.URL}, "invalid subscription id"},
		{[]string{"dlq", "list", "sub_1", "--limit", "0", "--endpoint", noReq.URL}, "--limit must be at least 1"},
		{[]string{"dlq", "replay", "--endpoint", noReq.URL}, "dlq replay requires exactly one subscription id"},
		{[]string{"dlq", "replay", "sub_1", "--endpoint", noReq.URL}, "requires either --event-id or --oldest"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--oldest", "5", "--endpoint", noReq.URL}, "cannot be used together"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", " ", "--endpoint", noReq.URL}, "--event-id must not be empty"},
		{[]string{"dlq", "replay", "sub_1", "--oldest", "0", "--endpoint", noReq.URL}, "--oldest must be at least 1"},
		{[]string{"dlq", "replay", "sub_1", "--oldest", "5", "--idempotency-key", "k1", "--endpoint", noReq.URL}, "--idempotency-key cannot be used with --oldest"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--idempotency-key", "", "--endpoint", noReq.URL}, "invalid --idempotency-key"},
		{[]string{"dlq", "replay", "sub_1", "--oldest", "5", "--stop-on-4xx", "--on-error", "continue", "--endpoint", noReq.URL}, "--stop-on-4xx and --on-error cannot be used together"},
		{[]string{"dlq", "replay", "sub_1", "--oldest", "5", "--stop-on-4xx=false", "--on-error", "stop-all", "--endpoint", noReq.URL}, "--stop-on-4xx and --on-error cannot be used together"},
		{[]string{"dlq", "replay", "sub_1", "--oldest", "5", "--on-error", "bogus", "--endpoint", noReq.URL}, "invalid --on-error"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--on-error", "continue", "--endpoint", noReq.URL}, "--on-error cannot be used with --event-id"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--stop-on-4xx", "--endpoint", noReq.URL}, "--stop-on-4xx cannot be used with --event-id"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--stop-on-4xx=false", "--endpoint", noReq.URL}, "--stop-on-4xx cannot be used with --event-id"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err=%v, want substring %q", tc.args, err, tc.want)
		}
	}
}

func TestReplayRequiresExplicitNotFoundProblem(t *testing.T) {
	for _, raw := range []string{"", "404 page not found", `{"title":"Not Found"}`, `{"code":"ERR_OTHER","failure_class":"not_found"}`} {
		if !shouldStopOn4xx(http.StatusNotFound, decodeDLQProblem([]byte(raw))) {
			t.Errorf("ambiguous response %q was counted as already drained", raw)
		}
	}
	if shouldStopOn4xx(http.StatusNotFound, &dlqProblem{Code: "ERR_NOT_FOUND"}) {
		t.Error("legacy ERR_NOT_FOUND should continue the batch")
	}
}

func TestDLQReplayRetryHint(t *testing.T) {
	isolateEnv(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"title":"Unavailable","retryable":true}`)
	}))
	defer server.Close()
	_, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--endpoint", server.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "retry safely with --event-id evt_1 --idempotency-key cli-dlq-replay-") {
		t.Fatalf("missing replay hint: %v", err)
	}
}

func newDLQBatchTestServer(t *testing.T, statusByEvent map[string]int, onReplay func(eventID string)) (*httptest.Server, func() []string) {
	t.Helper()
	var (
		mu       sync.Mutex
		replayed []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/telemetry/dlq/sub_1" {
			_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_1","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:00:00Z","last_failed_at":"2026-12-01T10:00:00Z","payload_sha256":"a","payload_bytes":1},{"event_id":"evt_2","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:01:00Z","last_failed_at":"2026-12-01T10:01:00Z","payload_sha256":"b","payload_bytes":1},{"event_id":"evt_3","endpoint":"https://h","event_type":"t","status_code":503,"last_error":"503","attempts":1,"first_failed_at":"2026-12-01T10:02:00Z","last_failed_at":"2026-12-01T10:02:00Z","payload_sha256":"c","payload_bytes":1}],"total_depth":3}`)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/telemetry/dlq/sub_1/replay" {
			var body struct {
				EventID string `json:"event_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			replayed = append(replayed, body.EventID)
			mu.Unlock()
			if onReplay != nil {
				onReplay(body.EventID)
			}
			code := statusByEvent[body.EventID]
			if code == 0 {
				code = http.StatusAccepted
			}
			w.WriteHeader(code)
			_, _ = io.WriteString(w, `{"id":"`+body.EventID+`"}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	return server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), replayed...)
	}
}

func TestDLQReplayErrorPoliciesAndHints(t *testing.T) {
	isolateEnv(t)

	cases := []struct {
		name           string
		extraFlags     []string
		evt2Status     int
		wantPolicy     dlqErrorPolicy
		wantAccepted   int
		wantFailed     int
		wantSkipped    int
		wantStopped4xx bool
		wantRemaining  []string
		wantRetryHint  bool
	}{
		{
			name:           "default halts on permanent 422",
			evt2Status:     http.StatusUnprocessableEntity,
			wantPolicy:     dlqPolicyStopPermanent4xx,
			wantAccepted:   1,
			wantFailed:     1,
			wantSkipped:    1,
			wantStopped4xx: true,
			wantRemaining:  []string{"evt_3"},
			wantRetryHint:  false,
		},
		{
			name:          "default continues on retryable 429 with hint",
			evt2Status:    http.StatusTooManyRequests,
			wantPolicy:    dlqPolicyStopPermanent4xx,
			wantAccepted:  2,
			wantFailed:    1,
			wantRetryHint: true,
		},
		{
			name:          "default continues on retryable 408 with hint",
			evt2Status:    http.StatusRequestTimeout,
			wantPolicy:    dlqPolicyStopPermanent4xx,
			wantAccepted:  2,
			wantFailed:    1,
			wantRetryHint: true,
		},
		{
			name:          "default continues on 503 with hint",
			evt2Status:    http.StatusServiceUnavailable,
			wantPolicy:    dlqPolicyStopPermanent4xx,
			wantAccepted:  2,
			wantFailed:    1,
			wantRetryHint: true,
		},
		{
			name:           "stop-any-4xx halts on 429 with hint",
			extraFlags:     []string{"--on-error", "stop-any-4xx"},
			evt2Status:     http.StatusTooManyRequests,
			wantPolicy:     dlqPolicyStopAny4xx,
			wantAccepted:   1,
			wantFailed:     1,
			wantSkipped:    1,
			wantStopped4xx: true,
			wantRemaining:  []string{"evt_3"},
			wantRetryHint:  true,
		},
		{
			name:           "stop-all halts on 503",
			extraFlags:     []string{"--on-error", "stop-all"},
			evt2Status:     http.StatusServiceUnavailable,
			wantPolicy:     dlqPolicyStopAll,
			wantAccepted:   1,
			wantFailed:     1,
			wantSkipped:    1,
			wantStopped4xx: false,
			wantRemaining:  []string{"evt_3"},
			wantRetryHint:  true,
		},
		{
			name:          "continue proceeds past 422",
			extraFlags:    []string{"--on-error", "continue"},
			evt2Status:    http.StatusUnprocessableEntity,
			wantPolicy:    dlqPolicyContinue,
			wantAccepted:  2,
			wantFailed:    1,
			wantRetryHint: false,
		},
		{
			name:           "compat stop-on-4xx true maps to stop-any-4xx",
			extraFlags:     []string{"--stop-on-4xx"},
			evt2Status:     http.StatusTooManyRequests,
			wantPolicy:     dlqPolicyStopAny4xx,
			wantAccepted:   1,
			wantFailed:     1,
			wantSkipped:    1,
			wantStopped4xx: true,
			wantRemaining:  []string{"evt_3"},
			wantRetryHint:  true,
		},
		{
			name:          "compat stop-on-4xx false maps to continue",
			extraFlags:    []string{"--stop-on-4xx=false"},
			evt2Status:    http.StatusUnprocessableEntity,
			wantPolicy:    dlqPolicyContinue,
			wantAccepted:  2,
			wantFailed:    1,
			wantRetryHint: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, getReplayed := newDLQBatchTestServer(t, map[string]int{"evt_2": tc.evt2Status}, nil)
			args := append([]string{"dlq", "replay", "sub_1", "--oldest", "3", "--endpoint", server.URL}, tc.extraFlags...)
			out, _, err := runCLI(t, args, "")
			if err == nil {
				t.Fatal("expected non-zero error for failed batch entry")
			}
			var report dlqBatchReplayReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("decode report: %v (%s)", err, out)
			}
			if report.Policy != tc.wantPolicy || report.Accepted != tc.wantAccepted || report.Failed != tc.wantFailed ||
				report.Skipped != tc.wantSkipped || report.StoppedOn4xx != tc.wantStopped4xx ||
				!slices.Equal(report.RemainingEventIDs, tc.wantRemaining) {
				t.Fatalf("unexpected report: %+v (replayed=%v)", report, getReplayed())
			}
			if len(tc.wantRemaining) == 0 && strings.Contains(out, "remaining_event_ids") {
				t.Fatalf("expected remaining_event_ids omitted on full completion, got: %s", out)
			}
			evt2Err := report.Results[1].Error
			wantHint := "retry safely with --event-id evt_2 --idempotency-key " + report.Results[1].IdempotencyKey
			if tc.wantRetryHint && !strings.Contains(evt2Err, wantHint) {
				t.Fatalf("expected retry hint %q in %q", wantHint, evt2Err)
			}
			if !tc.wantRetryHint && strings.Contains(evt2Err, "retry safely with") {
				t.Fatalf("unexpected retry hint for permanent 4xx: %q", evt2Err)
			}
		})
	}
}

func TestDLQReplayContextCancellationCheckpoints(t *testing.T) {
	isolateEnv(t)

	t.Run("cancel between entries emits checkpoint without false transport errors", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server, getReplayed := newDLQBatchTestServer(t, nil, nil)
		entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}, {EventID: "evt_3"}}
		var stderr bytes.Buffer
		ctrl := dlqBatchReplayController{
			req:    dlqReplayRequest{endpoint: server.URL, subID: "sub_1", onError: dlqPolicyStopPermanent4xx},
			stderr: &stderr,
			replayFn: func(callCtx context.Context, endpoint, subID, eventID, idemKey string, generatedKey bool) (int, []byte, error) {
				status, body, err := postDLQReplay(callCtx, endpoint, subID, eventID, idemKey, generatedKey)
				if eventID == "evt_1" {
					cancel()
				}
				return status, body, err
			},
		}
		report, err := ctrl.run(ctx, entries)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled error, got %v", err)
		}
		if stderr.Len() != 0 {
			t.Fatalf("expected zero transport errors on stderr, got %q", stderr.String())
		}
		if !report.Canceled || report.Accepted != 1 || report.Failed != 0 || report.Skipped != 2 ||
			!slices.Equal(report.RemainingEventIDs, []string{"evt_2", "evt_3"}) {
			t.Fatalf("unexpected cancel checkpoint report: %+v (replayed=%v)", report, getReplayed())
		}
		if got := getReplayed(); !slices.Equal(got, []string{"evt_1"}) {
			t.Fatalf("expected only evt_1 replayed, got %v", got)
		}
	})

	t.Run("pre-canceled context skips all entries with zero transport errors", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}}
		var stdout, stderr bytes.Buffer
		err := executeDLQBatchReplay(ctx, dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1"}, entries, &stdout, &stderr)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled error, got %v", err)
		}
		if stderr.Len() != 0 {
			t.Fatalf("expected zero transport errors on stderr, got %q", stderr.String())
		}
		var report dlqBatchReplayReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("decode report: %v (%s)", err, stdout.String())
		}
		if !report.Canceled || report.Policy != dlqPolicyStopPermanent4xx || report.Accepted != 0 || report.Failed != 0 ||
			report.Skipped != 2 || !slices.Equal(report.RemainingEventIDs, []string{"evt_1", "evt_2"}) {
			t.Fatalf("unexpected pre-canceled report: %+v", report)
		}
	})

	t.Run("cancel mid-flight preserves in-flight idempotency key and skips remaining", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		inFlight := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		server, getReplayed := newDLQBatchTestServer(t, nil, func(eventID string) {
			if eventID == "evt_2" {
				close(inFlight)
				<-release
			}
		})
		go func() {
			<-inFlight
			cancel()
		}()
		var stdout, stderr bytes.Buffer
		err := dlqCmd(ctx, []string{"replay", "sub_1", "--oldest", "3", "--endpoint", server.URL}, strings.NewReader(""), &stdout, &stderr)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled error, got %v", err)
		}
		if strings.Contains(stderr.String(), "evt_3") {
			t.Fatalf("unexpected transport error logged for unattempted evt_3: %q", stderr.String())
		}
		var report dlqBatchReplayReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("decode report: %v (%s)", err, stdout.String())
		}
		if !report.Canceled || report.Accepted != 1 || report.Failed != 1 || report.Skipped != 1 ||
			!slices.Equal(report.RemainingEventIDs, []string{"evt_3"}) {
			t.Fatalf("unexpected mid-flight cancel report: %+v (replayed=%v)", report, getReplayed())
		}
		if len(report.Results) != 2 || report.Results[1].EventID != "evt_2" ||
			!strings.HasPrefix(report.Results[1].IdempotencyKey, "cli-dlq-replay-") ||
			!strings.Contains(report.Results[1].Error, "--idempotency-key "+report.Results[1].IdempotencyKey) {
			t.Fatalf("expected interrupted evt_2 idempotency key and retry hint, got %+v", report.Results)
		}
	})
}

func TestDLQReplayDeliveryDeadlineDoesNotCancelBatch(t *testing.T) {
	isolateEnv(t)
	entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}, {EventID: "evt_3"}}
	var attempted []string
	var stderr bytes.Buffer
	ctrl := dlqBatchReplayController{
		req:    dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1", onError: dlqPolicyStopPermanent4xx},
		stderr: &stderr,
		replayFn: func(_ context.Context, _, _, eventID, idemKey string, generatedKey bool) (int, []byte, error) {
			attempted = append(attempted, eventID)
			if eventID == "evt_2" {
				err := &transportError{msg: "POST request failed: client timeout", cause: context.DeadlineExceeded}
				return 0, nil, withReplayHint(err, eventID, idemKey, generatedKey)
			}
			return http.StatusAccepted, []byte(`{"state":"accepted"}`), nil
		},
	}
	report, err := ctrl.run(context.Background(), entries)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected non-cancel batch failure error, got %v", err)
	}
	if report.Canceled || report.Accepted != 2 || report.Failed != 1 || report.Skipped != 0 || len(report.RemainingEventIDs) != 0 {
		t.Fatalf("expected batch to continue past per-delivery deadline, got %+v", report)
	}
	if !slices.Equal(attempted, []string{"evt_1", "evt_2", "evt_3"}) {
		t.Fatalf("expected all 3 entries attempted, got %v", attempted)
	}
	if !strings.Contains(stderr.String(), "evt_2") {
		t.Fatalf("expected transport error logged for evt_2, got %q", stderr.String())
	}
}

type failingReadCloser struct{ err error }

func (f failingReadCloser) Read([]byte) (int, error) { return 0, f.err }
func (f failingReadCloser) Close() error             { return nil }

func TestTransportErrorUnwrapAndRedaction(t *testing.T) {
	isolateEnv(t)
	const secret = "super-secret-cli-token"
	t.Setenv(envAuthToken, secret)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := apiDo(ctx, http.MethodGet, "http://127.0.0.1:1/test?tok="+secret, nil, nil, false)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("apiDo canceled error should wrap context.Canceled, got %v", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("apiDo error leaked secret: %q", err.Error())
	}
	if unwrapped := errors.Unwrap(err); unwrapped != context.Canceled {
		t.Fatalf("apiDo Unwrap should expose only sanitized sentinel, got %v", unwrapped)
	}

	errRead := errors.New("stream reset with " + secret)
	res := &http.Response{Body: failingReadCloser{err: errRead}}
	_, err = readBody(res)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("readBody error leaked secret or was nil: %v", err)
	}
	if unwrapped := errors.Unwrap(err); unwrapped != nil {
		t.Fatalf("readBody Unwrap should hide raw error, got %v", unwrapped)
	}

	deadlineRes := &http.Response{Body: failingReadCloser{err: errors.Join(errors.New("timeout with "+secret), context.DeadlineExceeded)}}
	_, err = readBody(deadlineRes)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("readBody deadline error should match context.DeadlineExceeded, got %v", err)
	}
	if unwrapped := errors.Unwrap(err); unwrapped != context.DeadlineExceeded {
		t.Fatalf("readBody deadline Unwrap should expose only context.DeadlineExceeded, got %v", unwrapped)
	}
}

func TestDLQReplayPermanent4xxRacingWithCancelAndListCursorCycle(t *testing.T) {
	isolateEnv(t)

	t.Run("permanent 4xx racing with context cancel preserves StoppedOn4xx and Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}, {EventID: "evt_3"}}
		var stderr bytes.Buffer
		ctrl := dlqBatchReplayController{
			req:    dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1", onError: dlqPolicyStopPermanent4xx},
			stderr: &stderr,
			replayFn: func(_ context.Context, _, _, _, _ string, _ bool) (int, []byte, error) {
				cancel()
				return http.StatusUnprocessableEntity, nil, &httpStatusError{statusCode: http.StatusUnprocessableEntity, msg: "422 Unprocessable Entity"}
			},
		}
		report, err := ctrl.run(ctx, entries)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if !report.Canceled || !report.StoppedOn4xx || report.Failed != 1 || report.Skipped != 2 ||
			!slices.Equal(report.RemainingEventIDs, []string{"evt_2", "evt_3"}) {
			t.Fatalf("unexpected 422+cancel report: %+v", report)
		}
	})

	t.Run("dlq list --all --cursor breaks on self-referencing initial cursor", func(t *testing.T) {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_1"}],"next_cursor":"`+r.URL.Query().Get("cursor")+`","total_depth":1}`)
		}))
		defer srv.Close()

		out, _, err := runCLI(t, []string{"dlq", "list", "sub_1", "--all", "--cursor", "c_init", "--endpoint", srv.URL}, "")
		if err != nil {
			t.Fatalf("dlq list --all --cursor: %v", err)
		}
		if hits != 1 {
			t.Fatalf("hits = %d, want 1", hits)
		}
		var page dlqListPage
		if err := json.Unmarshal([]byte(out), &page); err != nil || len(page.Items) != 1 {
			t.Fatalf("page = %+v err=%v", page, err)
		}
	})
}
