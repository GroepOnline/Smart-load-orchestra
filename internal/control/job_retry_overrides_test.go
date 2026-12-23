package control

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestRetryJobOverridesFullAndPartialMergeAndAudit(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID1, sourceID, profileID1 := newJobFixtureDeps(t, h)
	pool2, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "retry-ovr-pool-2"}, domain.Pool{
		Name:  "fallback-pool",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	poolID2 := pool2.ID
	prof2, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "retry-ovr-prof-2"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"container"},
		SpecsByIsolation:        map[string]map[string]any{"container": {"image": "alpine:3.20"}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "none",
		AllowedSecretRefs:       []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	profileID2 := prof2.ID

	bud1, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-1"}, domain.Budget{
		Unit:     domain.UnitUSDMicro,
		Window:   domain.WindowRolling24h,
		Limit:    100,
		Spent:    0,
		Reserved: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud2, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-2"}, domain.Budget{
		Unit:     domain.UnitUSDMicro,
		Window:   domain.WindowRolling24h,
		Limit:    500,
		Spent:    0,
		Reserved: 0,
	})
	if err != nil {
		t.Fatal(err)
	}

	origDisk := int64(1024)
	srcID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	source := domain.Job{
		Envelope:       domain.Envelope{ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "t-ovr",
		PoolID:         poolID1,
		SourceID:       sourceID,
		ProfileID:      profileID1,
		Priority:       5,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffExternalCI,
		EstimatedUnits: 10,
		ResourcesOverride: &domain.Resources{
			CPUMillis:   1000,
			MemoryBytes: 2048,
			DiskBytes:   &origDisk,
		},
		IdempotencyKey: "orig-ovr-1",
		BudgetID:       &bud1.ID,
		State:          domain.JobFailed,
	}
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}

	newPrio := int64(25)
	newMem := int64(8192)
	overrides := RetryJobOverrides{
		PoolID:    &poolID2,
		ProfileID: &profileID2,
		Priority:  &newPrio,
		BudgetID:  &bud2.ID,
		ResourcesOverride: &RetryJobResourcesOverride{
			MemoryBytes: &newMem, // partial merge keeps CPUMillis=1000 and DiskBytes=1024
		},
	}

	retried, rev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-ovr-1"}, source.ID, overrides)
	if err != nil {
		t.Fatalf("RetryJob with overrides: %v", err)
	}
	if rev != 1 || retried.State != domain.JobQueued {
		t.Fatalf("rev=%d state=%s; want 1 queued", rev, retried.State)
	}
	if retried.PoolID != poolID2 || retried.ProfileID != profileID2 || retried.Priority != newPrio {
		t.Fatalf("overrides not applied: got pool=%s profile=%s prio=%d", retried.PoolID, retried.ProfileID, retried.Priority)
	}
	if retried.BudgetID == nil || *retried.BudgetID != bud2.ID {
		t.Fatalf("budget_id=%v; want %s", retried.BudgetID, bud2.ID)
	}
	if retried.ResourcesOverride == nil || retried.ResourcesOverride.CPUMillis != 1000 || retried.ResourcesOverride.MemoryBytes != newMem || retried.ResourcesOverride.DiskBytes == nil || *retried.ResourcesOverride.DiskBytes != origDisk {
		t.Fatalf("resources_override=%+v; want cpu=1000 mem=%d disk=%d", retried.ResourcesOverride, newMem, origDisk)
	}
	// Immutable fields preserved.
	if retried.TenantID != source.TenantID || retried.SourceID != source.SourceID || retried.TrustTier != source.TrustTier || retried.HandoffMode != source.HandoffMode || retried.EstimatedUnits != source.EstimatedUnits {
		t.Fatalf("immutable fields mutated: got=%+v source=%+v", retried, source)
	}
	if retried.RetryOfJobID == nil || *retried.RetryOfJobID != source.ID {
		t.Fatalf("retry_of_job_id=%v; want %s", retried.RetryOfJobID, source.ID)
	}

	// Verify job.queued audit event includes retry_of_job_id and sorted changed override_fields.
	var queuedEv *domain.Event
	for i := range h.store.outbox {
		ev := h.store.outbox[i]
		if ev.Type == "job.queued" && ev.Data["job_id"] == retried.ID {
			queuedEv = &ev
			break
		}
	}
	if queuedEv == nil {
		t.Fatalf("missing job.queued audit event for %s", retried.ID)
	}
	if queuedEv.Data["retry_of_job_id"] != source.ID {
		t.Fatalf("audit retry_of_job_id=%v; want %s", queuedEv.Data["retry_of_job_id"], source.ID)
	}
	wantFields := []string{"budget_id", "pool_id", "priority", "profile_id", "resources_override"}
	if !reflect.DeepEqual(queuedEv.Data["override_fields"], wantFields) {
		t.Fatalf("audit override_fields=%#v; want %#v", queuedEv.Data["override_fields"], wantFields)
	}

	// Idempotent replay with identical overrides returns the same job.
	replayed, replayRev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-ovr-1"}, source.ID, overrides)
	if err != nil {
		t.Fatalf("replay RetryJob with identical overrides: %v", err)
	}
	if replayRev != 1 || replayed.ID != retried.ID {
		t.Fatalf("replay got id=%s rev=%d; want id=%s rev=1", replayed.ID, replayRev, retried.ID)
	}

	// Reusing Idempotency-Key with different overrides fails with an idempotency conflict error.
	differentPrio := int64(99)
	conflictOverrides := overrides
	conflictOverrides.Priority = &differentPrio
	if _, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-ovr-1"}, source.ID, conflictOverrides); err == nil {
		t.Fatal("expected idempotency conflict for differing overrides")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeIdempotencyMismatch {
		t.Fatalf("differing overrides err=%v; want %s", err, ErrCodeIdempotencyMismatch)
	}

	// No-op override (same values as source) omits override_fields from audit metadata.
	samePrio := source.Priority
	noopRetried, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-ovr-noop"}, source.ID, RetryJobOverrides{
		Priority: &samePrio,
	})
	if err != nil {
		t.Fatalf("noop override retry: %v", err)
	}
	for _, ev := range h.store.outbox {
		if ev.Type == "job.queued" && ev.Data["job_id"] == noopRetried.ID {
			if _, has := ev.Data["override_fields"]; has {
				t.Fatalf("expected no override_fields for unchanged override, got %#v", ev.Data["override_fields"])
			}
		}
	}
}

func TestRetryJobOverridesValidationBudgetAndDryRun(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	// Source job without ResourcesOverride.
	source := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "src-val", "t-val", domain.JobFailed)

	badPool := "not_a_pool"
	badProfile := "not_a_profile"
	badBudget := "not_a_budget"
	zero := int64(0)
	neg := int64(-1)
	pos := int64(2048)

	for _, tc := range []struct {
		name      string
		overrides RetryJobOverrides
		wantCode  int
	}{
		{"invalid_pool_id", RetryJobOverrides{PoolID: &badPool}, 422},
		{"invalid_profile_id", RetryJobOverrides{ProfileID: &badProfile}, 422},
		{"invalid_budget_id", RetryJobOverrides{BudgetID: &badBudget}, 422},
		{"zero_cpu_millis", RetryJobOverrides{ResourcesOverride: &RetryJobResourcesOverride{CPUMillis: &zero, MemoryBytes: &pos}}, 422},
		{"zero_memory_bytes", RetryJobOverrides{ResourcesOverride: &RetryJobResourcesOverride{CPUMillis: &pos, MemoryBytes: &zero}}, 422},
		{"negative_disk_bytes", RetryJobOverrides{ResourcesOverride: &RetryJobResourcesOverride{CPUMillis: &pos, MemoryBytes: &pos, DiskBytes: &neg}}, 422},
		{"partial_resources_without_source_base", RetryJobOverrides{ResourcesOverride: &RetryJobResourcesOverride{MemoryBytes: &pos}}, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-val-" + tc.name}, source.ID, tc.overrides)
			if ce, ok := AsControlError(err); !ok || ce.StatusHint != tc.wantCode {
				t.Fatalf("RetryJob(%s) err=%v; want HTTP %d", tc.name, err, tc.wantCode)
			}
		})
	}

	// Exhausted fallback budget fails closed with 429 ERR_BUDGET_EXCEEDED during admission.
	exhausted, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-exhausted"}, domain.Budget{
		Unit:     domain.UnitUSDMicro,
		Window:   domain.WindowRolling24h,
		Limit:    1,
		Spent:    1,
		Reserved: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-exhausted-bud"}, source.ID, RetryJobOverrides{
		BudgetID: &exhausted.ID,
	})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeBudgetExceeded {
		t.Fatalf("exhausted budget err=%v; want 429 %s", err, ErrCodeBudgetExceeded)
	}

	// Dry-run with full valid overrides returns preview with overrides and persists nothing.
	cpu := int64(4000)
	mem := int64(8192)
	disk := int64(0)
	prio := int64(42)
	preview, rev, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-dry-ovr", DryRun: true}, source.ID, RetryJobOverrides{
		Priority: &prio,
		ResourcesOverride: &RetryJobResourcesOverride{
			CPUMillis:   &cpu,
			MemoryBytes: &mem,
			DiskBytes:   &disk,
		},
	})
	if err != nil {
		t.Fatalf("dry-run retry with overrides: %v", err)
	}
	if rev != 1 || preview.Priority != prio || preview.ResourcesOverride == nil || preview.ResourcesOverride.CPUMillis != cpu || preview.ResourcesOverride.MemoryBytes != mem || preview.ResourcesOverride.DiskBytes == nil || *preview.ResourcesOverride.DiskBytes != 0 {
		t.Fatalf("dry-run preview=%+v rev=%d", preview, rev)
	}
	if _, _, err := h.svc.GetJob(ctx, preview.ID); err == nil {
		t.Fatalf("dry-run persisted job %q", preview.ID)
	}
}
