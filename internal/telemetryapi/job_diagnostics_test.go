package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi/diagnostics"
)

func TestGetJobDiagnosticsCompositeAndBounds(t *testing.T) {
	entities := newMemEntities()
	now := time.UnixMilli(1700000000000).UTC()
	cacheStoreID := "csh_01H00000000000000000000001"
	latestAttID := "att_2"
	outcome := domain.OutcomeClassFailed
	durMs := int64(4200)
	usage := int64(2)
	logComplete := true

	entities.put(t, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:     envelope("prf_1"),
		CacheStoreID: &cacheStoreID,
	})
	entities.put(t, domain.KindJob, domain.Job{
		Envelope:        envelope("job_1"),
		PoolID:          "pool_1",
		ProfileID:       "prf_1",
		Priority:        50,
		State:           domain.JobFailed,
		LatestAttemptID: &latestAttID,
		ServiceRefs:     []string{"postgres"},
		Services: []domain.ServiceContainer{{
			Name:  "postgres",
			Image: "postgres@sha256:" + strings.Repeat("a", 64),
			Ports: []int32{5432},
			Readiness: &domain.ServiceReadinessCheck{
				TCPPort:    5432,
				TimeoutSec: 30,
				IntervalMs: 500,
			},
			Resources: &domain.ServiceResources{
				CPUMillis:   1000,
				MemoryBytes: 512 << 20,
			},
		}},
		DependsOn: []domain.JobDependency{{
			JobID:        "job_upstream",
			AllowFailure: true,
			OutputInputs: []domain.OutputInput{{
				Key:        "artifact_sha",
				Env:        "UPSTREAM_SHA",
				NeedsJobID: "build",
				Required:   true,
			}},
		}},
		Outputs: map[string]string{
			"result": "ok",
		},
		ResolvedOutputs: &domain.ResolvedJobOutputs{
			Env:   map[string]string{"UPSTREAM_SHA": "deadbeef"},
			Needs: map[string]string{"build.artifact_sha": "deadbeef"},
		},
	})

	att1 := domain.Attempt{
		Envelope:           envelope("att_1"),
		JobID:              "job_1",
		SystemID:           "sys_1",
		FenceToken:         1,
		LeaseExpiresAtMs:   now.UnixMilli() + 60_000,
		HandoffMode:        domain.HandoffJITEphemeral,
		IsolationClass:     "moby-rootless",
		EstimatedUnits:     1,
		State:              domain.AttemptFailed,
		MeasuredUsage:      &usage,
		MeasuredDurationMS: &durMs,
		LogComplete:        &logComplete,
		OutcomeClass:       &outcome,
		CacheTelemetry: &domain.AttemptCacheTelemetry{
			Hits:                8,
			Misses:              2,
			RemoteHits:          5,
			RemoteMisses:        1,
			RemoteDownloadBytes: 1024,
			RemoteUploadBytes:   512,
			RemoteLatencyMS:     45,
		},
		Outputs: map[string]string{"step": "one"},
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
		CacheTelemetry: &domain.AttemptCacheTelemetry{
			Hits:   3,
			Misses: 1,
		},
		Outputs: map[string]string{"oversized": strings.Repeat("x", diagnostics.MaxOutputValueBytes+128)},
	}
	entities.put(t, domain.KindAttempt, att1)
	entities.put(t, domain.KindAttempt, att2)

	logHash := map[string]string{}
	for i := range 12 {
		logHash[fmt.Sprintf("%d", i)] = fmt.Sprintf("line-%02d", i)
	}
	logs := memLogs{
		"pool_1/runtime/att_2": {
			"job": "job_1", "sys": "sys_1", "fence": "2",
			"kind": "jit_ephemeral", "isolation": "moby-rootless",
			"estimated_units": "1", "state": "running", "revision": "3",
			"created_ms": "1700000000000", "updated_ms": "1700000005000",
		},
		"pool_1/att_2": logHash,
	}

	indexed := &jobAttemptIndexedEntities{
		memEntities: entities,
		byJob:       map[string][]string{"job_1": {"att_1", "att_2"}},
	}
	svc, err := NewService(
		Config{PageLimit: 10, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20},
		Dependencies{Entities: indexed, Logs: logs, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	h := authedHandler(t, svc)

	rec := get(t, h, "/v1/telemetry/jobs/job_1/diagnostics?log_tail_lines=5")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var diag telemetryhttp.JobDiagnostics
	if err := json.Unmarshal(rec.Body.Bytes(), &diag); err != nil {
		t.Fatalf("decode diagnostics: %v", err)
	}
	assertCompositeDiagnostics(t, diag, cacheStoreID)
}

func assertCompositeDiagnostics(t *testing.T, diag telemetryhttp.JobDiagnostics, cacheStoreID string) {
	t.Helper()
	if diag.JobId != "job_1" || diag.CacheStoreId == nil || *diag.CacheStoreId != cacheStoreID {
		t.Fatalf("unexpected header: job=%q cache_store=%v", diag.JobId, diag.CacheStoreId)
	}
	if diag.ServiceRefs == nil || len(*diag.ServiceRefs) != 1 || (*diag.ServiceRefs)[0] != "postgres" {
		t.Fatalf("unexpected service_refs: %v", diag.ServiceRefs)
	}
	if diag.Services == nil || len(*diag.Services) != 1 || (*diag.Services)[0].Name != "postgres" {
		t.Fatalf("unexpected services: %v", diag.Services)
	}
	if diag.DependsOn == nil || len(*diag.DependsOn) != 1 || (*diag.DependsOn)[0].OutputInputs == nil || len(*(*diag.DependsOn)[0].OutputInputs) != 1 {
		t.Fatalf("unexpected depends_on: %+v", diag.DependsOn)
	}
	if diag.ResolvedOutputs == nil || diag.ResolvedOutputs.Env == nil || (*diag.ResolvedOutputs.Env)["UPSTREAM_SHA"] != "deadbeef" {
		t.Fatalf("unexpected resolved_outputs: %+v", diag.ResolvedOutputs)
	}
	if len(diag.Attempts) != 2 || diag.Attempts[1].Revision != 3 {
		t.Fatalf("unexpected attempts: %+v", diag.Attempts)
	}
	if diag.Attempts[0].CacheTelemetry == nil || *diag.Attempts[0].CacheTelemetry.Hits != 8 || *diag.Attempts[0].CacheTelemetry.RemoteHits != 5 {
		t.Fatalf("unexpected cache telemetry: %+v", diag.Attempts[0].CacheTelemetry)
	}
	if !diag.OutputsTruncated {
		t.Fatalf("expected outputs_truncated=true for oversized attempt output")
	}
	if len(diag.LatestAttemptLogs) != 5 || diag.LatestAttemptLogs[0].Offset != 7 || diag.LatestAttemptLogs[4].Offset != 11 {
		t.Fatalf("unexpected tail logs: %+v", diag.LatestAttemptLogs)
	}
	if !diag.LogTailTruncated {
		t.Fatalf("expected log_tail_truncated=true when total lines > tail limit")
	}
}

func TestGetJobDiagnosticsAuthScopesAndErrors(t *testing.T) {
	entities := newMemEntities()
	entities.put(t, domain.KindJob, domain.Job{Envelope: envelope("job_ok"), PoolID: "pool_1", ProfileID: "prf_missing", State: domain.JobQueued})
	svc, err := NewService(
		Config{PageLimit: 10, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20},
		Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(
		svc,
		auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
			return &auth.Principal{Subject: "op", Scopes: []string{"control:read"}}, nil
		}),
		telemetry.Config{},
		authz.ScopePolicy{Read: []string{"telemetry:read"}, Write: []string{"telemetry:write"}, Approve: []string{"telemetry:approve"}},
	)
	if err != nil {
		t.Fatal(err)
	}

	// Unauthenticated -> 401.
	req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/jobs/job_ok/diagnostics", http.NoBody)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d, want 401", rec.Code)
	}

	// Wrong scope -> 403.
	req = httptest.NewRequest(http.MethodGet, "/v1/telemetry/jobs/job_ok/diagnostics", http.NoBody)
	req.Header.Set("Authorization", "Bearer tok")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("wrong-scope status=%d, want 403", rec.Code)
	}

	// Authorized handler for error cases and missing profile fallback.
	ah := authedHandler(t, svc)
	if rec := get(t, ah, "/v1/telemetry/jobs/job_ok/diagnostics"); rec.Code != http.StatusOK {
		t.Fatalf("missing profile should succeed with 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := get(t, ah, "/v1/telemetry/jobs/job_missing/diagnostics"); rec.Code != http.StatusNotFound {
		t.Fatalf("missing job status=%d, want 404", rec.Code)
	}
	if rec := get(t, ah, "/v1/telemetry/jobs/job_ok/diagnostics?log_tail_lines=999"); rec.Code != http.StatusBadRequest {
		t.Fatalf("excessive log_tail_lines status=%d, want 400", rec.Code)
	}
	if _, err := svc.GetJobDiagnostics(context.Background(), " ", nil); err == nil {
		t.Fatal("expected bad request for empty job_id")
	}
}

func TestGetJobDiagnosticsEnforcesMaxBodyBytesBudget(t *testing.T) {
	entities := newMemEntities()
	latestAttID := "att_1"
	entities.put(t, domain.KindJob, domain.Job{
		Envelope:        envelope("job_big"),
		PoolID:          "pool_1",
		State:           domain.JobRunning,
		LatestAttemptID: &latestAttID,
		Outputs: map[string]string{
			"a": strings.Repeat("a", 400),
			"b": strings.Repeat("b", 400),
		},
	})
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope:       envelope("att_1"),
		JobID:          "job_big",
		SystemID:       "sys_1",
		FenceToken:     1,
		HandoffMode:    domain.HandoffJITEphemeral,
		IsolationClass: "moby-rootless",
		EstimatedUnits: 1,
		State:          domain.AttemptRunning,
	})
	logHash := map[string]string{}
	for i := range 30 {
		logHash[fmt.Sprintf("%d", i)] = fmt.Sprintf("log-%02d-%s", i, strings.Repeat("z", 120))
	}
	const tightBudget = 1200
	svc, err := NewService(
		Config{PageLimit: 20, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: tightBudget},
		Dependencies{Entities: entities, Logs: memLogs{"pool_1/att_1": logHash}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}},
	)
	if err != nil {
		t.Fatal(err)
	}
	diag, err := svc.GetJobDiagnostics(context.Background(), "job_big", nil)
	if err != nil {
		t.Fatalf("GetJobDiagnostics: %v", err)
	}
	raw, err := json.Marshal(diag)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > tightBudget {
		t.Fatalf("response size %d exceeds MaxBodyBytes budget %d", len(raw), tightBudget)
	}
	if !diag.LogTailTruncated {
		t.Fatalf("expected log_tail_truncated=true under tight budget")
	}
}

func TestRedisReadModelAttemptLogsTailUsesMaxOffset(t *testing.T) {
	hash := map[string]string{}
	for i := range 10 {
		hash[fmt.Sprintf("%d", i)] = fmt.Sprintf("msg-%d", i)
	}
	svc, counts := newRedisBackedLogServiceWithMeta(t, 2, map[string]string{"log_max_offset": "9"}, hash)
	tailReader, ok := svc.deps.Logs.(diagnostics.LogTailReader)
	if !ok {
		t.Fatal("redisReadModel should implement attemptLogTailReader")
	}
	items, truncated, err := tailReader.AttemptLogsTail(context.Background(), "pool_1", "att_1", 3)
	if err != nil {
		t.Fatalf("AttemptLogsTail: %v", err)
	}
	if !truncated || len(items) != 3 || items[0].Offset != 7 || items[2].Offset != 9 {
		t.Fatalf("unexpected tail result: truncated=%v items=%+v", truncated, items)
	}
	if counts.hGetAll != 0 {
		t.Fatalf("expected zero HGETALL calls when log_max_offset is present, got %d", counts.hGetAll)
	}
}
