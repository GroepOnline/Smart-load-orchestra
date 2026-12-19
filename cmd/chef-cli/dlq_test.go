package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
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
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err=%v, want substring %q", tc.args, err, tc.want)
		}
	}
}

type integrationEntities struct{}

func (integrationEntities) Load(context.Context, domain.EntityKind, string) (json.RawMessage, int64, error) {
	return nil, 0, errors.New("not found")
}
func (integrationEntities) LoadWithLifecycle(context.Context, domain.EntityKind, string) (json.RawMessage, int64, string, error) {
	return nil, 0, "", errors.New("not found")
}
func (integrationEntities) LoadLifecycle(context.Context, domain.EntityKind, string) (string, error) {
	return "active", nil
}
func (integrationEntities) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return nil
}
func (integrationEntities) Save(context.Context, domain.EntityKind, json.RawMessage, int64) (int64, error) {
	return 1, nil
}
func (integrationEntities) Remove(context.Context, domain.EntityKind, string, int64) error {
	return nil
}
func (integrationEntities) Scan(context.Context, domain.EntityKind, string, int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

type integrationLogs struct{}

func (integrationLogs) AttemptLogs(context.Context, string, string) (map[string]string, error) {
	return nil, nil
}
func (integrationLogs) AttemptLogsPage(context.Context, string, string, int64, int) ([]telemetryhttp.LogRecord, bool, error) {
	return nil, false, nil
}
func (integrationLogs) AttemptRuntime(context.Context, string, string) (map[string]string, error) {
	return nil, nil
}

type integrationLedger struct{}

func (integrationLedger) Settled(context.Context, string) (map[string]string, error) {
	return nil, nil
}

type integrationTickets struct{}

func (integrationTickets) Issue(context.Context, string, time.Duration) (telemetryapi.TicketRecord, error) {
	return telemetryapi.TicketRecord{}, nil
}
func (integrationTickets) Consume(context.Context, string) (telemetryapi.TicketRecord, error) {
	return telemetryapi.TicketRecord{}, nil
}

type integrationIdem struct {
	mu   sync.Mutex
	done map[string]redisstore.IdempotencyRecord
}

func (m *integrationIdem) Begin(_ context.Context, _, scopedKey, _, _, _ string, _ time.Duration) (redisstore.IdempotencyRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.done[scopedKey]; ok {
		return rec, nil
	}
	return redisstore.IdempotencyRecord{Outcome: redisstore.IdemStarted}, nil
}

func (m *integrationIdem) Commit(_ context.Context, _, scopedKey, _ string, status int, _ string, body []byte, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done == nil {
		m.done = map[string]redisstore.IdempotencyRecord{}
	}
	m.done[scopedKey] = redisstore.IdempotencyRecord{Outcome: redisstore.IdemReplay, StatusCode: status, Body: append([]byte(nil), body...)}
	return nil
}

func (m *integrationIdem) Abort(context.Context, string, string, string) error { return nil }

type integrationClock struct{}

func (integrationClock) Now() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) }

type integrationDLQReplayer struct {
	mu       sync.Mutex
	entries  map[string]webhook.DeadLetter
	outcomes map[string]webhook.Result
	replayed []string
}

func (r *integrationDLQReplayer) ListSubscription(_ context.Context, _ string) ([]webhook.DeadLetter, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]webhook.DeadLetter, 0, len(r.entries))
	for _, dl := range r.entries {
		out = append(out, dl)
	}
	return out, nil
}

func (r *integrationDLQReplayer) ReplaySubscription(_ context.Context, _, id string) webhook.Result {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.replayed = append(r.replayed, id)
	if _, ok := r.entries[id]; !ok {
		return webhook.Result{DeliveryID: id, Err: webhook.ErrNotFound}
	}
	res := r.outcomes[id]
	res.DeliveryID = id
	if res.OK && res.Err == nil {
		delete(r.entries, id)
	}
	return res
}

func newRealTelemetryDLQServer(t *testing.T, replayer *integrationDLQReplayer) *httptest.Server {
	t.Helper()
	svc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:              10,
		TicketTTL:              time.Minute,
		TicketTenant:           "telemetry",
		StreamPollInterval:     time.Millisecond,
		MutationIdempotencyTTL: time.Minute,
		MaxBodyBytes:           1 << 20,
	}, telemetryapi.Dependencies{
		Entities:    integrationEntities{},
		Logs:        integrationLogs{},
		Ledger:      integrationLedger{},
		Tickets:     integrationTickets{},
		Idempotency: &integrationIdem{},
		Replayer:    replayer,
		Clock:       integrationClock{},
	})
	if err != nil {
		t.Fatalf("new telemetry service: %v", err)
	}
	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
		if token != "operator-token" {
			return nil, errors.New("invalid token")
		}
		return &auth.Principal{
			Subject: "oncall",
			Scopes:  []string{"control:read", "control:write", "control:approve"},
			Method:  auth.MethodIntrospection,
		}, nil
	})
	handler, err := telemetryapi.NewHandler(svc, authenticator, telemetry.Config{}, controlhttp.ScopePolicy{
		Read:    []string{"control:read"},
		Write:   []string{"control:write"},
		Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatalf("new telemetry handler: %v", err)
	}
	return httptest.NewServer(handler)
}

func TestDLQReplayBatchIntegrationWithRealTelemetryAPI(t *testing.T) {
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	seedEntries := func() map[string]webhook.DeadLetter {
		return map[string]webhook.DeadLetter{
			"evt_1": {ID: "evt_1", Endpoint: "https://hook.example/1", EventType: "job.failed", Payload: []byte(`{"id":1}`), StatusCode: 503, LastError: "503", Attempts: 1, FirstFailedAt: base, LastFailedAt: base},
			"evt_2": {ID: "evt_2", Endpoint: "https://hook.example/2", EventType: "job.failed", Payload: []byte(`{"id":2}`), StatusCode: 503, LastError: "503", Attempts: 1, FirstFailedAt: base.Add(time.Minute), LastFailedAt: base.Add(time.Minute)},
			"evt_3": {ID: "evt_3", Endpoint: "https://hook.example/3", EventType: "job.failed", Payload: []byte(`{"id":3}`), StatusCode: 503, LastError: "503", Attempts: 1, FirstFailedAt: base.Add(2 * time.Minute), LastFailedAt: base.Add(2 * time.Minute)},
		}
	}

	t.Run("continues past downstream 503 and timeout under --stop-on-4xx", func(t *testing.T) {
		isolateEnv(t)
		t.Setenv(envAuthToken, "operator-token")
		replayer := &integrationDLQReplayer{
			entries: seedEntries(),
			outcomes: map[string]webhook.Result{
				"evt_1": {StatusCode: 503, Retryable: true, Err: errors.New("downstream 503")},
				"evt_2": {StatusCode: 0, Retryable: true, Err: context.DeadlineExceeded},
				"evt_3": {StatusCode: 200, OK: true},
			},
		}
		server := newRealTelemetryDLQServer(t, replayer)
		defer server.Close()

		out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx", "--endpoint", server.URL}, "")
		if err == nil {
			t.Fatal("expected non-zero error when batch has transient failures")
		}
		var report dlqBatchReplayReport
		if err := json.Unmarshal([]byte(out), &report); err != nil {
			t.Fatalf("decode batch report: %v (%s)", err, out)
		}
		if report.StoppedOn4xx || report.Accepted != 1 || report.Failed != 2 || len(report.Results) != 3 {
			t.Fatalf("unexpected report: %+v", report)
		}
		if report.Results[0].StatusCode != http.StatusServiceUnavailable || report.Results[1].StatusCode != http.StatusServiceUnavailable || report.Results[2].StatusCode != http.StatusAccepted {
			t.Fatalf("unexpected result statuses: %+v", report.Results)
		}
		if len(replayer.replayed) != 3 {
			t.Fatalf("replayed = %v, want all 3 events attempted", replayer.replayed)
		}
		if _, ok := replayer.entries["evt_1"]; !ok {
			t.Fatal("evt_1 should remain retained in DLQ after 503")
		}
		if _, ok := replayer.entries["evt_2"]; !ok {
			t.Fatal("evt_2 should remain retained in DLQ after timeout")
		}
		if _, ok := replayer.entries["evt_3"]; ok {
			t.Fatal("evt_3 should be removed from DLQ after 202 acceptance")
		}
	})

	t.Run("halts immediately on downstream 400 or 422 rejection under --stop-on-4xx", func(t *testing.T) {
		for _, downstreamCode := range []int{http.StatusBadRequest, http.StatusUnprocessableEntity} {
			isolateEnv(t)
			t.Setenv(envAuthToken, "operator-token")
			replayer := &integrationDLQReplayer{
				entries: seedEntries(),
				outcomes: map[string]webhook.Result{
					"evt_1": {StatusCode: 200, OK: true},
					"evt_2": {StatusCode: downstreamCode, Retryable: false, Err: errors.New("contract rejected")},
					"evt_3": {StatusCode: 200, OK: true},
				},
			}
			server := newRealTelemetryDLQServer(t, replayer)
			defer server.Close()

			out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx", "--endpoint", server.URL}, "")
			if err == nil {
				t.Fatalf("downstream %d: expected non-zero error", downstreamCode)
			}
			var report dlqBatchReplayReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("downstream %d: decode batch report: %v (%s)", downstreamCode, err, out)
			}
			if !report.StoppedOn4xx || report.Accepted != 1 || report.Failed != 1 || len(report.Results) != 2 {
				t.Fatalf("downstream %d: unexpected report: %+v", downstreamCode, report)
			}
			if report.Results[1].StatusCode != http.StatusUnprocessableEntity {
				t.Fatalf("downstream %d: evt_2 status = %d, want 422", downstreamCode, report.Results[1].StatusCode)
			}
			if len(replayer.replayed) != 2 || replayer.replayed[0] != "evt_1" || replayer.replayed[1] != "evt_2" {
				t.Fatalf("downstream %d: replayed = %v, want [evt_1 evt_2]", downstreamCode, replayer.replayed)
			}
		}
	})
}
