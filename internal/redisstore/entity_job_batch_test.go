package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCreateJobBatchAdmissionAtomicAndQuotaEnforced(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)
	es := env.entities
	now := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

	makePayload := func(id, tenantID string, deps []domain.JobDependency) json.RawMessage {
		t.Helper()
		raw, err := json.Marshal(domain.Job{
			Envelope: domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			TenantID:       tenantID,
			PoolID:         "polp_01J00000000000000000000001",
			SourceID:       "src_01J00000000000000000000001",
			ProfileID:      "prf_01J00000000000000000000001",
			TrustTier:      "standard",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: "idem-" + id,
			State:          domain.JobQueued,
			DependsOn:      deps,
		})
		if err != nil {
			t.Fatalf("marshal job %s: %v", id, err)
		}
		return raw
	}

	rootID := "job_01J00000000000000000000001"
	childID := "job_01J00000000000000000000002"
	entries := []JobBatchAdmissionEntry{
		{Payload: makePayload(rootID, "tenant-a", nil)},
		{
			Payload:        makePayload(childID, "tenant-a", []domain.JobDependency{{JobID: rootID}}),
			UpstreamJobIDs: []string{rootID},
		},
	}

	// Exceeding maxQueued must fail atomically with zero partial writes.
	if err := es.CreateJobBatchAdmission(ctx, "tenant-a", 1, 0, entries); !errors.Is(err, ErrTenantQuotaExceeded) {
		t.Fatalf("expected ErrTenantQuotaExceeded, got %v", err)
	}
	if _, _, err := es.Load(ctx, domain.KindJob, rootID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("root job should not exist after failed batch admission, got %v", err)
	}

	// Sufficient quota admits both jobs and registers waiting/downstream edges.
	if err := es.CreateJobBatchAdmission(ctx, "tenant-a", 5, 0, entries); err != nil {
		t.Fatalf("CreateJobBatchAdmission: %v", err)
	}
	queued, active, err := es.LoadTenantJobCounts(ctx, "tenant-a")
	if err != nil || queued != 2 || active != 0 {
		t.Fatalf("LoadTenantJobCounts=(%d,%d,%v), want (2,0,nil)", queued, active, err)
	}
	down, _, err := es.ListDependentJobIDs(ctx, rootID, "", 16)
	if err != nil || len(down) != 1 || down[0] != childID {
		t.Fatalf("ListDependentJobIDs=%v err=%v, want [%s]", down, err, childID)
	}
	lineage, _, err := es.ListJobDependencyLineage(ctx, rootID, "", 16)
	if err != nil || len(lineage) != 1 || lineage[0] != childID {
		t.Fatalf("ListJobDependencyLineage=%v err=%v, want [%s]", lineage, err, childID)
	}
	waiting, _, err := es.ScanWaitingDependentJobIDs(ctx, "", 16)
	if err != nil || len(waiting) != 1 || waiting[0] != childID {
		t.Fatalf("ScanWaitingDependentJobIDs=%v err=%v, want [%s]", waiting, err, childID)
	}

	// Duplicate/existing job ID in a later batch must fail atomically without writing new siblings.
	newID := "job_01J00000000000000000000003"
	dupEntries := []JobBatchAdmissionEntry{
		{Payload: makePayload(newID, "tenant-a", nil)},
		{Payload: makePayload(rootID, "tenant-a", nil)},
	}
	if err := es.CreateJobBatchAdmission(ctx, "tenant-a", 10, 0, dupEntries); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists, got %v", err)
	}
	if _, _, err := es.Load(ctx, domain.KindJob, newID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("sibling job should not exist after failed batch, got %v", err)
	}
}
