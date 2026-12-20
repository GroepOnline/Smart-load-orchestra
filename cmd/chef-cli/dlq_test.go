package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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

	// Help succeeds without error and documents default 4xx stop behavior.
	if out, _, err := runCLI(t, []string{"dlq", "--help"}, ""); err != nil || !strings.Contains(out, "chef-cli dlq list") || !strings.Contains(out, "--stop-on-4xx=false") {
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

	// Default (without --stop-on-4xx) halts after evt_2 (422), skips evt_3, sets stopped_on_4xx=true, and returns error.
	mu.Lock()
	replayed = nil
	fail4xx = true
	mu.Unlock()
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected non-zero error when batch replay hits 4xx by default")
	}
	var reportDefault4xx dlqBatchReplayReport
	if err := json.Unmarshal([]byte(out), &reportDefault4xx); err != nil {
		t.Fatalf("decode default 4xx report: %v (%s)", err, out)
	}
	if reportDefault4xx.Accepted != 1 || reportDefault4xx.Failed != 1 || reportDefault4xx.Skipped != 1 || !reportDefault4xx.StoppedOn4xx || len(replayed) != 2 {
		t.Fatalf("default stop-on-4xx report=%+v replayed=%v", reportDefault4xx, replayed)
	}

	// Explicit --stop-on-4xx continues to work and halts after evt_2 (422).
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
	if report4xx.Accepted != 1 || report4xx.Failed != 1 || report4xx.Skipped != 1 || !report4xx.StoppedOn4xx || len(replayed) != 2 {
		t.Fatalf("stop-on-4xx report=%+v replayed=%v", report4xx, replayed)
	}

	// Explicit --stop-on-4xx=false continues past evt_2 (422) and attempts evt_3.
	mu.Lock()
	replayed = nil
	fail4xx = true
	mu.Unlock()
	out, _, err = runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx=false", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected non-zero error when --stop-on-4xx=false encounters 422")
	}
	var reportContinue4xx dlqBatchReplayReport
	if err := json.Unmarshal([]byte(out), &reportContinue4xx); err != nil {
		t.Fatalf("decode continue 4xx report: %v (%s)", err, out)
	}
	if reportContinue4xx.Accepted != 2 || reportContinue4xx.Failed != 1 || reportContinue4xx.Skipped != 0 || reportContinue4xx.StoppedOn4xx || len(replayed) != 3 {
		t.Fatalf("stop-on-4xx=false report=%+v replayed=%v", reportContinue4xx, replayed)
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
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--stop-on-4xx=false", "--endpoint", noReq.URL}, "--stop-on-4xx cannot be used with --event-id"},
		{[]string{"dlq", "replay", "sub_1", "--event-id", "evt_1", "--idempotency-key", "", "--endpoint", noReq.URL}, "invalid --idempotency-key"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err=%v, want substring %q", tc.args, err, tc.want)
		}
	}
}

func TestDLQBatchReplayContextCancellation(t *testing.T) {
	isolateEnv(t)
	entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}, {EventID: "evt_3"}}
	newServer := func(onEvent func(eventID string) bool) (*httptest.Server, func() []string) {
		var (
			mu       sync.Mutex
			replayed []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				EventID string `json:"event_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			replayed = append(replayed, body.EventID)
			mu.Unlock()
			if onEvent != nil && onEvent(body.EventID) {
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"`+body.EventID+`","state":"accepted"}`)
		}))
		return srv, func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), replayed...)
		}
	}

	t.Run("canceled after event 1 stops before event 2", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server, getReplayed := newServer(nil)
		defer server.Close()

		orig := postDLQReplayFn
		t.Cleanup(func() { postDLQReplayFn = orig })
		postDLQReplayFn = func(reqCtx context.Context, endpoint, subID, eventID, idemKey string, generatedKey bool) (int, []byte, error) {
			status, body, err := orig(reqCtx, endpoint, subID, eventID, idemKey, generatedKey)
			if eventID == "evt_1" {
				cancel()
			}
			return status, body, err
		}

		var stdout, stderr bytes.Buffer
		req := dlqReplayRequest{endpoint: server.URL, subID: "sub_1", oldest: 3, hasOldest: true, stopOn4xx: true}
		err := executeDLQBatchReplay(ctx, req, entries, &stdout, &stderr)
		if !errors.Is(err, context.Canceled) || stderr.Len() != 0 {
			t.Fatalf("err=%v stderr=%q", err, stderr.String())
		}
		var report dlqBatchReplayReport
		if unmarshalErr := json.Unmarshal(stdout.Bytes(), &report); unmarshalErr != nil {
			t.Fatalf("decode partial report: %v (%s)", unmarshalErr, stdout.String())
		}
		if got := getReplayed(); report.Accepted != 1 || report.Failed != 0 || !report.Canceled || report.Skipped != 2 || len(got) != 1 {
			t.Fatalf("report=%+v replayed=%v", report, got)
		}
	})

	t.Run("canceled mid-flight on event 2 records canceled and skips event 3", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		inFlight, release := make(chan struct{}), make(chan struct{})
		server, getReplayed := newServer(func(eventID string) bool {
			if eventID == "evt_2" {
				close(inFlight)
				<-release
				return true
			}
			return false
		})
		done, waiterDone := make(chan struct{}), make(chan struct{})
		defer func() {
			close(done)
			<-waiterDone
			close(release)
			server.Close()
		}()
		go func() {
			defer close(waiterDone)
			select {
			case <-inFlight:
				cancel()
			case <-done:
			}
		}()

		var stdout, stderr bytes.Buffer
		req := dlqReplayRequest{endpoint: server.URL, subID: "sub_1", oldest: 3, hasOldest: true, stopOn4xx: true}
		err := executeDLQBatchReplay(ctx, req, entries, &stdout, &stderr)
		if !errors.Is(err, context.Canceled) || stderr.Len() != 0 {
			t.Fatalf("err=%v stderr=%q", err, stderr.String())
		}
		var report dlqBatchReplayReport
		if unmarshalErr := json.Unmarshal(stdout.Bytes(), &report); unmarshalErr != nil {
			t.Fatalf("decode in-flight report: %v (%s)", unmarshalErr, stdout.String())
		}
		if got := getReplayed(); report.Accepted != 1 || report.Failed != 0 || !report.Canceled || report.Skipped != 1 || len(got) != 2 {
			t.Fatalf("in-flight report=%+v replayed=%v", report, got)
		}
		if len(report.Results) != 2 || report.Results[1].Status != "canceled" || report.Results[1].EventID != "evt_2" {
			t.Fatalf("unexpected results: %+v", report.Results)
		}
	})

	t.Run("http error racing with cancellation preserves failure and skips rest", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		orig := postDLQReplayFn
		t.Cleanup(func() { postDLQReplayFn = orig })
		var calls int
		postDLQReplayFn = func(_ context.Context, _, _, eventID, _ string, _ bool) (int, []byte, error) {
			calls++
			if eventID == "evt_1" {
				cancel()
				return http.StatusServiceUnavailable, nil, &httpStatusError{statusCode: http.StatusServiceUnavailable, msg: "503 Service Unavailable"}
			}
			return http.StatusAccepted, nil, nil
		}

		var stdout, stderr bytes.Buffer
		req := dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1", oldest: 3, hasOldest: true, stopOn4xx: true}
		if err := executeDLQBatchReplay(ctx, req, entries, &stdout, &stderr); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want errors.Is(context.Canceled)", err)
		}
		var report dlqBatchReplayReport
		if unmarshalErr := json.Unmarshal(stdout.Bytes(), &report); unmarshalErr != nil {
			t.Fatalf("decode race report: %v (%s)", unmarshalErr, stdout.String())
		}
		if calls != 1 || report.Failed != 1 || !report.Canceled || report.Skipped != 2 ||
			len(report.Results) != 1 || report.Results[0].Status != "failed" || report.Results[0].StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("race report=%+v calls=%d", report, calls)
		}
	})
}

func TestTransportErrorUnwrapAndRedaction(t *testing.T) {
	isolateEnv(t)
	secret := "tok-secret-cancel-test"
	t.Setenv(envAuthToken, secret)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := apiDo(ctx, http.MethodGet, "http://127.0.0.1:1/"+secret, nil, nil, false)
	var te *transportError
	var urlErr *url.Error
	if !errors.Is(err, context.Canceled) || !errors.As(err, &te) || errors.As(err, &urlErr) || errors.Unwrap(err) != context.Canceled || strings.Contains(err.Error(), secret) {
		t.Fatalf("apiDo canceled err=%v unwrap=%v urlErr=%v", err, errors.Unwrap(err), urlErr)
	}

	res := &http.Response{Body: io.NopCloser(errReader{err: fmt.Errorf("read failed with %s: %w", secret, context.Canceled)})}
	if _, readErr := readBody(res); !errors.Is(readErr, context.Canceled) || errors.Unwrap(readErr) != context.Canceled || strings.Contains(readErr.Error(), secret) {
		t.Fatalf("readBody canceled err=%v unwrap=%v", readErr, errors.Unwrap(readErr))
	}

	resNonCancel := &http.Response{Body: io.NopCloser(errReader{err: fmt.Errorf("read failed with %s: %w", secret, io.ErrUnexpectedEOF)})}
	if _, eofErr := readBody(resNonCancel); errors.Unwrap(eofErr) != nil || strings.Contains(eofErr.Error(), secret) || !isTransientFollowError(eofErr) {
		t.Fatalf("readBody non-cancel err=%v unwrap=%v transient=%v", eofErr, errors.Unwrap(eofErr), isTransientFollowError(eofErr))
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

func TestDLQBatchReplay4xxAndTransportCancelRacesAndCursorCycle(t *testing.T) {
	isolateEnv(t)
	entries := []dlqSummaryItem{{EventID: "evt_1"}, {EventID: "evt_2"}, {EventID: "evt_3"}}

	t.Run("4xx error racing with cancellation preserves failed status, StoppedOn4xx, and Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		orig := postDLQReplayFn
		t.Cleanup(func() { postDLQReplayFn = orig })
		postDLQReplayFn = func(_ context.Context, _, _, _, _ string, _ bool) (int, []byte, error) {
			cancel()
			return http.StatusConflict, nil, &httpStatusError{statusCode: http.StatusConflict, msg: "409 Conflict"}
		}

		var stdout, stderr bytes.Buffer
		req := dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1", oldest: 3, hasOldest: true, stopOn4xx: true}
		err := executeDLQBatchReplay(ctx, req, entries, &stdout, &stderr)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		var report dlqBatchReplayReport
		if unmarshalErr := json.Unmarshal(stdout.Bytes(), &report); unmarshalErr != nil {
			t.Fatalf("decode report: %v", unmarshalErr)
		}
		if report.Failed != 1 || !report.StoppedOn4xx || !report.Canceled || report.Skipped != 2 ||
			len(report.Results) != 1 || report.Results[0].Status != "failed" || report.Results[0].StatusCode != http.StatusConflict {
			t.Fatalf("unexpected 4xx+cancel report: %+v", report)
		}
	})

	t.Run("non-cancel transport error racing with cancellation records failed instead of canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		orig := postDLQReplayFn
		t.Cleanup(func() { postDLQReplayFn = orig })
		postDLQReplayFn = func(_ context.Context, _, _, _, _ string, _ bool) (int, []byte, error) {
			cancel()
			return 0, nil, &transportError{msg: "POST request failed: connection refused"}
		}

		var stdout, stderr bytes.Buffer
		req := dlqReplayRequest{endpoint: "http://127.0.0.1:1", subID: "sub_1", oldest: 2, hasOldest: true, stopOn4xx: true}
		err := executeDLQBatchReplay(ctx, req, entries[:2], &stdout, &stderr)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		var report dlqBatchReplayReport
		if unmarshalErr := json.Unmarshal(stdout.Bytes(), &report); unmarshalErr != nil {
			t.Fatalf("decode report: %v", unmarshalErr)
		}
		if report.Failed != 1 || !report.Canceled || report.Skipped != 1 ||
			len(report.Results) != 1 || report.Results[0].Status != "failed" || !strings.Contains(report.Results[0].Error, "connection refused") {
			t.Fatalf("unexpected transport+cancel report: %+v", report)
		}
	})

	t.Run("dlq list --all --cursor stops immediately on self-referencing initial cursor", func(t *testing.T) {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"items":[{"event_id":"evt_1"}],"next_cursor":"`+r.URL.Query().Get("cursor")+`","total_depth":1}`)
		}))
		defer srv.Close()

		out, _, err := runCLI(t, []string{"dlq", "list", "sub_1", "--all", "--cursor", "c_start", "--endpoint", srv.URL}, "")
		if err != nil {
			t.Fatalf("dlq list --all --cursor: %v", err)
		}
		if hits != 1 {
			t.Fatalf("hits = %d, want 1 (initial cursor cycle should not re-fetch)", hits)
		}
		var page dlqListPage
		if err := json.Unmarshal([]byte(out), &page); err != nil || len(page.Items) != 1 {
			t.Fatalf("page = %+v err=%v", page, err)
		}
	})
}
