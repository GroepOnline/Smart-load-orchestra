package telemetryapi

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestExportReplayBundleRoundTripAndAnonymization(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	ents := newMemEntities()
	poolID := "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	sysID := "sys_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	attID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAY"
	secretBudget := "bud_secret_tenant_prod_billing"

	ents.put(t, domain.KindPool, domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "prod-pool-secret-name",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	ents.put(t, domain.KindSystem, domain.System{
		Envelope:           domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PoolID:             poolID,
		Tier:               1,
		Status:             domain.SystemOnline,
		Resources:          domain.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30},
		MaxConcurrency:     4,
		SupportedIsolation: []string{"container"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		BudgetRef:          &secretBudget,
	})
	ents.put(t, domain.KindJob, domain.Job{
		Envelope:          domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second)},
		PoolID:            poolID,
		HandoffMode:       domain.HandoffJITEphemeral,
		EstimatedUnits:    50,
		BudgetID:          &secretBudget,
		ResourcesOverride: &domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
	})
	ents.put(t, domain.KindAttempt, domain.Attempt{
		Envelope:       domain.Envelope{ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(1100 * time.Millisecond)},
		JobID:          jobID,
		SystemID:       sysID,
		State:          domain.AttemptSucceeded,
		EstimatedUnits: 50,
	})
	ents.put(t, domain.KindEvent, telemetryhttp.Event{
		Id:        "evt_01ARZ3NDEKTSV4RRFFQ69G5FAZ",
		Type:      "system.psi",
		CreatedAt: now.Add(500 * time.Millisecond),
		UpdatedAt: now.Add(500 * time.Millisecond),
		Data: map[string]any{
			"system_id":    sysID,
			"cpu_avg10":    float64(22_000_000),
			"memory_avg10": float64(31_000_000),
			"io_avg10":     float64(5_000_000),
			"secret_token": "super-secret-do-not-leak",
		},
	})

	svc, err := NewService(Config{
		PageLimit:                   50,
		MaxPageLimit:                200,
		TicketTTL:                   time.Minute,
		TicketTenant:                "t1",
		StreamPollInterval:          time.Second,
		MaxFilteredEventScanBatches: 4,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    ents,
		Logs:        &memLogs{},
		Ledger:      &memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	var buf1, buf2 bytes.Buffer
	sum1, err := svc.ExportReplayBundle(context.Background(), &buf1, ReplayExportFilter{})
	if err != nil {
		t.Fatalf("ExportReplayBundle 1: %v", err)
	}
	if _, err := svc.ExportReplayBundle(context.Background(), &buf2, ReplayExportFilter{}); err != nil {
		t.Fatalf("ExportReplayBundle 2: %v", err)
	}
	if buf1.String() != buf2.String() {
		t.Fatalf("expected deterministic JSONL export")
	}
	if sum1.Snapshots != 1 || sum1.JobArrivals != 1 || sum1.Outcomes != 1 || sum1.PSIRecords != 1 {
		t.Fatalf("unexpected summary: %+v", sum1)
	}
	exported := buf1.String()
	for _, sensitive := range []string{poolID, sysID, jobID, secretBudget, "prod-pool-secret-name", "super-secret-do-not-leak"} {
		if strings.Contains(exported, sensitive) {
			t.Fatalf("exported replay bundle leaked sensitive string %q", sensitive)
		}
	}

	bundle, err := ilbsim.LoadReplayBundle(strings.NewReader(exported))
	if err != nil {
		t.Fatalf("LoadReplayBundle: %v", err)
	}
	res, err := ilbsim.RunReplay(ilbsim.DefaultPolicy(), bundle)
	if err != nil {
		t.Fatalf("RunReplay: %v", err)
	}
	if res.Decisions != 1 || res.SafetyViolations() != 0 || res.Outcomes.Count != 1 {
		t.Fatalf("unexpected replay result: %+v", res)
	}

	handler := authedHandler(t, svc)
	rec := get(t, handler, "/v1/telemetry/replay-bundle?max_events=10")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/telemetry/replay-bundle status=%d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/x-ndjson") {
		t.Fatalf("unexpected content-type %q", ct)
	}
	if rec.Body.String() != exported {
		t.Fatalf("HTTP export body differed from direct service export")
	}

	badRec := get(t, handler, "/v1/telemetry/replay-bundle?since_ms=bad")
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad since_ms, got %d", badRec.Code)
	}
}
