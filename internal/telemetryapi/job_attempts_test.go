package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type jobAttemptIndexedEntities struct {
	*memEntities
	byJob map[string][]string
}

func (m *jobAttemptIndexedEntities) ListJobAttempts(_ context.Context, jobID, cursor string, limit int) ([]json.RawMessage, string, error) {
	if _, err := redisstore.AttemptJobIndexKey(jobID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	ids := m.byJob[jobID]
	var out []json.RawMessage
	var last string
	for _, id := range ids {
		if cursor != "" && id <= cursor {
			continue
		}
		if len(out) == limit {
			return out, last, nil
		}
		if raw, ok := m.items[domain.KindAttempt][id]; ok {
			out = append(out, raw)
			last = id
		}
	}
	return out, "", nil
}

func TestListJobAttemptsHTTPAndPagination(t *testing.T) {
	entities := newMemEntities()
	now := time.UnixMilli(1700000000000).UTC()
	entities.put(t, domain.KindSystem, domain.System{Envelope: envelope("sys_1"), PoolID: "pool_moved", Status: domain.SystemOnline})
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_1"), PoolID: "pool_1", State: domain.JobRunning})
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_queued"), State: domain.JobQueued})
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_other"), State: domain.JobRunning})

	att1 := domain.Attempt{
		Envelope:         envelope("att_1"),
		JobID:            "job_1",
		SystemID:         "sys_1",
		FenceToken:       1,
		LeaseExpiresAtMs: now.UnixMilli() + 60_000,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptFailed,
	}
	att2 := domain.Attempt{
		Envelope:         envelope("att_2"),
		JobID:            "job_1",
		SystemID:         "sys_1",
		FenceToken:       2,
		LeaseExpiresAtMs: now.UnixMilli() + 60_000,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptRunning,
	}
	att3 := domain.Attempt{
		Envelope:         envelope("att_3"),
		JobID:            "job_1",
		SystemID:         "sys_1",
		FenceToken:       3,
		LeaseExpiresAtMs: now.UnixMilli() + 60_000,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptSucceeded,
	}
	attOther := domain.Attempt{
		Envelope:         envelope("att_9"),
		JobID:            "job_other",
		SystemID:         "sys_1",
		FenceToken:       1,
		LeaseExpiresAtMs: now.UnixMilli() + 60_000,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptSucceeded,
	}
	for _, a := range []domain.Attempt{att1, att2, att3, attOther} {
		entities.put(t, domain.KindAttempt, a)
	}

	logs := memLogs{
		"pool_1/runtime/att_2": {
			"job": "job_1", "sys": "sys_1", "fence": "2",
			"kind": "jit_ephemeral", "isolation": "moby-rootless",
			"estimated_units": "1", "state": "running", "revision": "2",
			"created_ms": "1700000000000", "updated_ms": "1700000005000",
		},
	}

	indexed := &jobAttemptIndexedEntities{
		memEntities: entities,
		byJob: map[string][]string{
			"job_1":     {"att_1", "att_2", "att_3"},
			"job_other": {"att_9"},
		},
	}

	svc, err := NewService(
		Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20},
		Dependencies{Entities: indexed, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	h := authedHandler(t, svc)

	// Page 1 returns att_1 (persisted fallback) and att_2 (live runtime revision=2) with next_cursor=att_2.
	rec := get(t, h, "/v1/telemetry/jobs/job_1/attempts")
	if rec.Code != http.StatusOK {
		t.Fatalf("page1 status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p1 telemetryhttp.ListJobAttempts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &p1); err != nil {
		t.Fatalf("decode page1: %v", err)
	}
	if len(p1.Items) != 2 || p1.Items[0].Id != "att_1" || p1.Items[1].Id != "att_2" {
		t.Fatalf("unexpected page1 items: %+v", p1.Items)
	}
	if p1.Items[1].Revision != 2 {
		t.Fatalf("att_2 should reflect live runtime revision=2, got %d", p1.Items[1].Revision)
	}
	if p1.NextCursor == nil || *p1.NextCursor != "att_2" {
		t.Fatalf("page1 next_cursor=%v, want att_2", p1.NextCursor)
	}

	// Page 2 returns att_3 and no next_cursor.
	rec = get(t, h, "/v1/telemetry/jobs/job_1/attempts?cursor=att_2")
	if rec.Code != http.StatusOK {
		t.Fatalf("page2 status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p2 telemetryhttp.ListJobAttempts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &p2); err != nil {
		t.Fatalf("decode page2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "att_3" || p2.NextCursor != nil {
		t.Fatalf("unexpected page2: %+v", p2)
	}

	// Queued job with no attempts returns 200 with empty items array.
	rec = get(t, h, "/v1/telemetry/jobs/job_queued/attempts")
	if rec.Code != http.StatusOK {
		t.Fatalf("queued job status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != `{"items":[]}`+"\n" && rec.Body.String() != `{"items":[]}` {
		var empty telemetryhttp.ListJobAttempts200JSONResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &empty); err != nil || empty.Items == nil || len(empty.Items) != 0 {
			t.Fatalf("queued job expected empty items array, got %s", rec.Body.String())
		}
	}

	// Unknown job ID returns 404 problem-JSON.
	rec = get(t, h, "/v1/telemetry/jobs/job_missing/attempts")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing job status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Invalid job ID or invalid cursor returns 400 problem-JSON.
	rec = get(t, h, "/v1/telemetry/jobs/bad%7Bjob/attempts")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid job status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = get(t, h, "/v1/telemetry/jobs/job_1/attempts?cursor=bad%7Bcursor")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Missing auth returns 401 and missing read scope returns 403.
	unauthReq := httptest.NewRequest(http.MethodGet, "/v1/telemetry/jobs/job_1/attempts", nil)
	unauthRec := httptest.NewRecorder()
	h.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d, want 401", unauthRec.Code)
	}

	noScopeAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "limited", Scopes: []string{"control:write"}, Method: auth.MethodIntrospection}, nil
	})
	scopedH, err := NewHandler(svc, noScopeAuth, telemetry.Config{}, controlhttp.ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	forbidRec := get(t, scopedH, "/v1/telemetry/jobs/job_1/attempts")
	if forbidRec.Code != http.StatusForbidden {
		t.Fatalf("missing read scope status=%d, want 403", forbidRec.Code)
	}
}

func TestListJobAttemptsScanFallback(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope:       envelope("att_2"),
		JobID:          "job_1",
		SystemID:       "sys_1",
		FenceToken:     1,
		HandoffMode:    domain.HandoffJITEphemeral,
		IsolationClass: "moby-rootless",
		EstimatedUnits: 1,
		State:          domain.AttemptSucceeded,
	})
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope:       envelope("att_3"),
		JobID:          "job_1",
		SystemID:       "sys_1",
		FenceToken:     1,
		HandoffMode:    domain.HandoffJITEphemeral,
		IsolationClass: "moby-rootless",
		EstimatedUnits: 1,
		State:          domain.AttemptSucceeded,
	})

	p1, err := svc.ListJobAttempts(context.Background(), "job_1", nil)
	if err != nil {
		t.Fatalf("fallback page1: %v", err)
	}
	if len(p1.Items) != 2 || p1.Items[0].Id != "att_1" || p1.Items[1].Id != "att_2" || p1.Next == nil || *p1.Next != "att_2" {
		t.Fatalf("unexpected fallback page1: %+v", p1)
	}
	p2, err := svc.ListJobAttempts(context.Background(), "job_1", p1.Next)
	if err != nil {
		t.Fatalf("fallback page2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "att_3" || p2.Next != nil {
		t.Fatalf("unexpected fallback page2: %+v", p2)
	}
	if _, err := svc.ListJobAttempts(context.Background(), "job_none", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing job err=%v, want ErrNotFound", err)
	}
}

type failingJobLoadEntities struct {
	*memEntities
	loadErr error
}

func (f *failingJobLoadEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if kind == domain.KindJob && f.loadErr != nil {
		return nil, 0, f.loadErr
	}
	return f.memEntities.Load(ctx, kind, id)
}

func TestListJobAttemptsJobLoadStorageErrorReturnsInternalError(t *testing.T) {
	entities := newMemEntities()
	errStore := errors.New("valkey connection refused")
	svc, err := NewService(
		Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20},
		Dependencies{Entities: &failingJobLoadEntities{memEntities: entities, loadErr: errStore}, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.ListJobAttempts(context.Background(), "job_1", nil)
	if !errors.Is(err, errStore) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrBadRequest) {
		t.Fatalf("storage error should propagate as internal error, got %v", err)
	}
	h := authedHandler(t, svc)
	rec := get(t, h, "/v1/telemetry/jobs/job_1/attempts")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("storage error HTTP status=%d, want 500 body=%s", rec.Code, rec.Body.String())
	}
}

type recordingScanEntities struct {
	*memEntities
	scanCursors []string
}

func (r *recordingScanEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindAttempt {
		r.scanCursors = append(r.scanCursors, cursor)
	}
	return r.memEntities.Scan(ctx, kind, cursor, limit)
}

func TestListJobAttemptsScanFallbackResumesFromCursor(t *testing.T) {
	base := newMemEntities()
	seed(t, base)
	for _, id := range []string{"att_2", "att_3"} {
		base.put(t, domain.KindAttempt, domain.Attempt{
			Envelope:       envelope(id),
			JobID:          "job_1",
			SystemID:       "sys_1",
			FenceToken:     1,
			HandoffMode:    domain.HandoffJITEphemeral,
			IsolationClass: "moby-rootless",
			EstimatedUnits: 1,
			State:          domain.AttemptSucceeded,
		})
	}
	rec := &recordingScanEntities{memEntities: base}
	svc, err := NewService(
		Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20},
		Dependencies{Entities: rec, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := svc.ListJobAttempts(context.Background(), "job_1", nil)
	if err != nil || p1.Next == nil || *p1.Next != "att_2" {
		t.Fatalf("page1=(%+v, %v)", p1, err)
	}
	rec.scanCursors = nil
	p2, err := svc.ListJobAttempts(context.Background(), "job_1", p1.Next)
	if err != nil || len(p2.Items) != 1 || p2.Items[0].Id != "att_3" {
		t.Fatalf("page2=(%+v, %v)", p2, err)
	}
	if len(rec.scanCursors) != 1 || rec.scanCursors[0] != "att_2" {
		t.Fatalf("expected fallback scan to resume from cursor att_2, got cursors=%v", rec.scanCursors)
	}
}
