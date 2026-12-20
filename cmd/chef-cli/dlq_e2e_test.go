package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type cliTestClock struct{ now time.Time }

func (c cliTestClock) Now() time.Time { return c.now }

type cliTestEntities struct {
	mu    sync.Mutex
	items map[domain.EntityKind]map[string]json.RawMessage
}

func newCLITestEntities() *cliTestEntities {
	return &cliTestEntities{items: map[domain.EntityKind]map[string]json.RawMessage{}}
}

func (m *cliTestEntities) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if raw, ok := m.items[kind][id]; ok {
		return raw, 1, nil
	}
	return nil, 0, errors.New("missing")
}

func (m *cliTestEntities) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	raw, rev, err := m.Load(ctx, kind, id)
	return raw, rev, "active", err
}

func (m *cliTestEntities) LoadLifecycle(_ context.Context, _ domain.EntityKind, _ string) (string, error) {
	return "active", nil
}

func (m *cliTestEntities) Create(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	var env domain.Envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[kind] == nil {
		m.items[kind] = map[string]json.RawMessage{}
	}
	m.items[kind][env.ID] = append(json.RawMessage(nil), payload...)
	return nil
}

func (m *cliTestEntities) Save(_ context.Context, _ domain.EntityKind, _ json.RawMessage, _ int64) (int64, error) {
	return 1, nil
}

func (m *cliTestEntities) Remove(_ context.Context, _ domain.EntityKind, _ string, _ int64) error {
	return nil
}

func (m *cliTestEntities) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

type cliTestLogs struct{}

func (cliTestLogs) AttemptLogs(_ context.Context, _, _ string) (map[string]string, error) {
	return nil, nil
}
func (cliTestLogs) AttemptLogsPage(_ context.Context, _, _ string, _ int64, _ int) ([]telemetryhttp.LogRecord, bool, error) {
	return nil, false, nil
}
func (cliTestLogs) AttemptRuntime(_ context.Context, _, _ string) (map[string]string, error) {
	return nil, nil
}

type cliTestLedger struct{}

func (cliTestLedger) Settled(_ context.Context, _ string) (map[string]string, error) {
	return nil, nil
}

type cliTestTickets struct{}

func (cliTestTickets) Issue(_ context.Context, _ string, _ time.Duration) (wsticket.Record, error) {
	return wsticket.Record{}, nil
}
func (cliTestTickets) Consume(_ context.Context, _ string) (wsticket.Record, error) {
	return wsticket.Record{}, wsticket.ErrNotFound
}

type cliTestIdem struct {
	mu      sync.Mutex
	records map[string]redisstore.IdempotencyRecord
	hashes  map[string]string
}

func newCLITestIdem() *cliTestIdem {
	return &cliTestIdem{hashes: map[string]string{}, records: map[string]redisstore.IdempotencyRecord{}}
}

func (m *cliTestIdem) Begin(_ context.Context, _, scopedKey, hash, _, _ string, _ time.Duration) (redisstore.IdempotencyRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.records[scopedKey]; ok {
		if hash != m.hashes[scopedKey] {
			return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyMismatch
		}
		return rec, nil
	}
	return redisstore.IdempotencyRecord{Outcome: redisstore.IdemStarted}, nil
}

func (m *cliTestIdem) Commit(_ context.Context, _, scopedKey, hash string, status int, _ string, body []byte, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hashes[scopedKey] = hash
	m.records[scopedKey] = redisstore.IdempotencyRecord{
		Outcome:    redisstore.IdemReplay,
		StatusCode: status,
		Body:       append([]byte(nil), body...),
	}
	return nil
}

func (m *cliTestIdem) Abort(_ context.Context, _, scopedKey, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records, scopedKey)
	delete(m.hashes, scopedKey)
	return nil
}

type cliTestReplayer struct {
	mu       sync.Mutex
	entries  map[string][]webhook.DeadLetter
	outcomes map[string]webhook.Result
	replayed []string
}

func (r *cliTestReplayer) ListSubscription(_ context.Context, subID string) ([]webhook.DeadLetter, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]webhook.DeadLetter(nil), r.entries[subID]...), nil
}

func (r *cliTestReplayer) ReplaySubscription(_ context.Context, _, id string) webhook.Result {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.replayed = append(r.replayed, id)
	if res, ok := r.outcomes[id]; ok {
		return res
	}
	return webhook.Result{DeliveryID: id, StatusCode: http.StatusOK, OK: true}
}

func newTelemetryReplayTestServer(t *testing.T, replayer *cliTestReplayer) *httptest.Server {
	t.Helper()
	svc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:              10,
		TicketTTL:              time.Minute,
		TicketTenant:           "telemetry",
		StreamPollInterval:     time.Millisecond,
		MutationIdempotencyTTL: time.Minute,
		MaxBodyBytes:           1 << 20,
	}, telemetryapi.Dependencies{
		Entities:    newCLITestEntities(),
		Logs:        cliTestLogs{},
		Ledger:      cliTestLedger{},
		Tickets:     cliTestTickets{},
		Idempotency: newCLITestIdem(),
		Replayer:    replayer,
		Clock:       cliTestClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	a := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
		return &auth.Principal{
			Subject: "operator",
			Scopes:  []string{"control:read", "control:write", "control:approve"},
			Method:  auth.MethodIntrospection,
		}, nil
	})
	h, err := telemetryapi.NewHandler(svc, a, telemetry.Config{}, controlhttp.ScopePolicy{
		Read:    []string{"control:read"},
		Write:   []string{"control:write"},
		Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	return httptest.NewServer(h)
}

func TestDLQBatchReplayEndToEndTelemetryAPI(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "ok")
	base := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	makeEntry := func(id string, offset time.Duration) webhook.DeadLetter {
		return webhook.DeadLetter{
			ID:            id,
			Endpoint:      "https://receiver.example/hook",
			EventType:     "job.failed",
			Payload:       []byte(`{"event":"payload"}`),
			StatusCode:    http.StatusServiceUnavailable,
			LastError:     "503",
			Attempts:      2,
			FirstFailedAt: base.Add(offset),
			LastFailedAt:  base.Add(offset + time.Second),
		}
	}

	t.Run("continues past concurrent-drain 404 and 503 retryable under --stop-on-4xx", func(t *testing.T) {
		replayer := &cliTestReplayer{
			entries: map[string][]webhook.DeadLetter{
				"sub_1": {
					makeEntry("evt_1", 0),
					makeEntry("evt_2", time.Minute),
					makeEntry("evt_3", 2*time.Minute),
					makeEntry("evt_4", 3*time.Minute),
				},
			},
			outcomes: map[string]webhook.Result{
				"evt_1": {DeliveryID: "evt_1", OK: true, StatusCode: http.StatusOK},
				"evt_2": {DeliveryID: "evt_2", Err: fmt.Errorf("already drained: %w", webhook.ErrNotFound)},
				"evt_3": {DeliveryID: "evt_3", StatusCode: http.StatusServiceUnavailable, Retryable: true, DeadLettered: true, Err: errors.New("downstream 503")},
				"evt_4": {DeliveryID: "evt_4", OK: true, StatusCode: http.StatusOK},
			},
		}
		server := newTelemetryReplayTestServer(t, replayer)
		defer server.Close()

		out, stderr, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "4", "--stop-on-4xx", "--endpoint", server.URL}, "")
		if err == nil {
			t.Fatal("expected error because evt_3 failed with 503")
		}
		if !strings.Contains(stderr, "evt_2 not found (already drained)") {
			t.Fatalf("expected already-drained warning on stderr, got %q", stderr)
		}

		var report dlqBatchReplayReport
		if decErr := json.Unmarshal([]byte(out), &report); decErr != nil {
			t.Fatalf("decode report: %v (%s)", decErr, out)
		}
		if report.Accepted != 2 || report.NotFound != 1 || report.Failed != 1 || report.StoppedOn4xx {
			t.Fatalf("unexpected report summary: %+v", report)
		}
		if len(report.Results) != 4 {
			t.Fatalf("results len=%d, want 4: %+v", len(report.Results), report.Results)
		}
		r2 := report.Results[1]
		if r2.Status != "not_found" || r2.StatusCode != http.StatusNotFound || r2.Code != "ERR_NOT_FOUND" || r2.FailureClass != "not_found" || r2.Retryable == nil || *r2.Retryable {
			t.Fatalf("unexpected 404 outcome: %+v", r2)
		}
		r3 := report.Results[2]
		if r3.Status != "failed" || r3.StatusCode != http.StatusServiceUnavailable || r3.Code != "ERR_SERVICE_UNAVAILABLE" || r3.FailureClass != "downstream_retryable" || r3.DownstreamStatus != http.StatusServiceUnavailable || r3.Retryable == nil || !*r3.Retryable {
			t.Fatalf("unexpected 503 outcome: %+v", r3)
		}
	})

	t.Run("exits 0 when concurrent-drain 404 is only non-202 outcome", func(t *testing.T) {
		replayer := &cliTestReplayer{
			entries: map[string][]webhook.DeadLetter{
				"sub_1": {
					makeEntry("evt_1", 0),
					makeEntry("evt_2", time.Minute),
				},
			},
			outcomes: map[string]webhook.Result{
				"evt_1": {DeliveryID: "evt_1", Err: fmt.Errorf("already drained: %w", webhook.ErrNotFound)},
				"evt_2": {DeliveryID: "evt_2", OK: true, StatusCode: http.StatusOK},
			},
		}
		server := newTelemetryReplayTestServer(t, replayer)
		defer server.Close()

		out, stderr, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "2", "--stop-on-4xx", "--endpoint", server.URL}, "")
		if err != nil {
			t.Fatalf("expected nil error on accepted + already-drained 404, got %v (stderr=%q)", err, stderr)
		}
		var report dlqBatchReplayReport
		if decErr := json.Unmarshal([]byte(out), &report); decErr != nil {
			t.Fatalf("decode report: %v (%s)", decErr, out)
		}
		if report.Accepted != 1 || report.NotFound != 1 || report.Failed != 0 || report.StoppedOn4xx {
			t.Fatalf("unexpected report: %+v", report)
		}
	})

	t.Run("halts immediately on 422 downstream_rejected with downstream_status", func(t *testing.T) {
		replayer := &cliTestReplayer{
			entries: map[string][]webhook.DeadLetter{
				"sub_1": {
					makeEntry("evt_1", 0),
					makeEntry("evt_2", time.Minute),
					makeEntry("evt_3", 2*time.Minute),
				},
			},
			outcomes: map[string]webhook.Result{
				"evt_1": {DeliveryID: "evt_1", OK: true, StatusCode: http.StatusOK},
				"evt_2": {DeliveryID: "evt_2", StatusCode: http.StatusUnauthorized, Retryable: false, Err: errors.New("signature mismatch")},
				"evt_3": {DeliveryID: "evt_3", OK: true, StatusCode: http.StatusOK},
			},
		}
		server := newTelemetryReplayTestServer(t, replayer)
		defer server.Close()

		out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "3", "--stop-on-4xx", "--endpoint", server.URL}, "")
		if err == nil {
			t.Fatal("expected error when batch stops on 422")
		}
		var report dlqBatchReplayReport
		if decErr := json.Unmarshal([]byte(out), &report); decErr != nil {
			t.Fatalf("decode report: %v (%s)", decErr, out)
		}
		if report.Accepted != 1 || report.Failed != 1 || !report.StoppedOn4xx || len(report.Results) != 2 {
			t.Fatalf("unexpected 422 report: %+v", report)
		}
		r2 := report.Results[1]
		if r2.Status != "failed" || r2.StatusCode != http.StatusUnprocessableEntity || r2.Code != "ERR_UNPROCESSABLE" || r2.FailureClass != "downstream_rejected" || r2.DownstreamStatus != http.StatusUnauthorized || r2.Retryable == nil || *r2.Retryable {
			t.Fatalf("unexpected 422 outcome: %+v", r2)
		}
	})

	t.Run("halts immediately on 400 invalid_endpoint", func(t *testing.T) {
		replayer := &cliTestReplayer{
			entries: map[string][]webhook.DeadLetter{
				"sub_1": {
					makeEntry("evt_1", 0),
					makeEntry("evt_2", time.Minute),
				},
			},
			outcomes: map[string]webhook.Result{
				"evt_1": {DeliveryID: "evt_1", Err: fmt.Errorf("%w: http://insecure", webhook.ErrInvalidEndpoint)},
				"evt_2": {DeliveryID: "evt_2", OK: true, StatusCode: http.StatusOK},
			},
		}
		server := newTelemetryReplayTestServer(t, replayer)
		defer server.Close()

		out, _, err := runCLI(t, []string{"dlq", "replay", "sub_1", "--oldest", "2", "--stop-on-4xx", "--endpoint", server.URL}, "")
		if err == nil {
			t.Fatal("expected error when batch stops on 400 invalid_endpoint")
		}
		var report dlqBatchReplayReport
		if decErr := json.Unmarshal([]byte(out), &report); decErr != nil {
			t.Fatalf("decode report: %v (%s)", decErr, out)
		}
		if !report.StoppedOn4xx || report.Failed != 1 || len(report.Results) != 1 {
			t.Fatalf("unexpected 400 report: %+v", report)
		}
		r1 := report.Results[0]
		if r1.StatusCode != http.StatusBadRequest || r1.FailureClass != "invalid_endpoint" || r1.DownstreamStatus != 0 || r1.Retryable == nil || *r1.Retryable {
			t.Fatalf("unexpected 400 outcome: %+v", r1)
		}
	})
}

func TestDLQReplayKeyIsBoundToSubscription(t *testing.T) {
	isolateEnv(t)
	t.Setenv(envAuthToken, "operator-token")
	replayer := &cliTestReplayer{}
	server := newTelemetryReplayTestServer(t, replayer)
	defer server.Close()
	replay := func(sub string) error {
		_, _, err := runCLI(t, []string{"dlq", "replay", sub, "--event-id", "evt_1", "--idempotency-key", "shared-key", "--endpoint", server.URL}, "")
		return err
	}
	for i := 0; i < 2; i++ {
		if err := replay("sub_1"); err != nil {
			t.Fatal(err)
		}
	}
	if err := replay("sub_2"); err == nil || !strings.Contains(err.Error(), "ERR_IDEMPOTENCY_MISMATCH") {
		t.Fatalf("reused key for a different subscription: %v", err)
	}
	replayer.mu.Lock()
	defer replayer.mu.Unlock()
	if len(replayer.replayed) != 1 {
		t.Fatalf("expected one delivery, got %v", replayer.replayed)
	}
}
