package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestDryRunEvaluateEventTriggersSkipReasonsAndZeroWrites(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	makeJobTpl := func(tenant string, priority int64) domain.ScheduleJobTemplate {
		return domain.ScheduleJobTemplate{
			TenantID:       tenant,
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       priority,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		}
	}

	// 1. Matched webhook trigger (workflow)
	matchedTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-1"}, domain.EventTrigger{
		Name:        "matched-wf",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		Filter:      &domain.EventTriggerFilter{Subject: "prod-api", Labels: map[string]string{"env": "prod"}},
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{
				{StepID: "triage", TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID, Priority: 20, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1},
			},
		},
	})
	if err != nil {
		t.Fatalf("create matched trigger: %v", err)
	}

	// 2. Disabled trigger
	disabledTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-2"}, domain.EventTrigger{
		Name:        "disabled-trg",
		TenantID:    "tenant-a",
		Enabled:     false,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		JobTemplate: makeJobTpl("tenant-a", 10),
	})
	if err != nil {
		t.Fatalf("create disabled trigger: %v", err)
	}

	// 3. Provenance mismatch (expects internal_event)
	provTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-3"}, domain.EventTrigger{
		Name:        "internal-only",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.failed"},
		JobTemplate: makeJobTpl("tenant-a", 10),
	})
	if err != nil {
		t.Fatalf("create internal trigger: %v", err)
	}

	// 4. Event type mismatch
	typeTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-4"}, domain.EventTrigger{
		Name:        "other-type",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"github.push"},
		JobTemplate: makeJobTpl("tenant-a", 10),
	})
	if err != nil {
		t.Fatalf("create type trigger: %v", err)
	}

	// 5. Filter mismatch
	filterTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-5"}, domain.EventTrigger{
		Name:        "wrong-filter",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		Filter:      &domain.EventTriggerFilter{Subject: "staging-api"},
		JobTemplate: makeJobTpl("tenant-a", 10),
	})
	if err != nil {
		t.Fatalf("create filter trigger: %v", err)
	}

	// 6. Other tenant trigger — must NEVER be exposed to tenant-a
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-6"}, domain.EventTrigger{
		Name:        "tenant-b-secret",
		TenantID:    "tenant-b",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		JobTemplate: makeJobTpl("tenant-b", 10),
	}); err != nil {
		t.Fatalf("create tenant-b trigger: %v", err)
	}

	res := mustDryRunEval(t, h.svc, TriggerDryRunRequest{
		EventID:    "evt_sample_1",
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
		EventType:  "spoor.alert.fired",
		Subject:    "prod-api",
		Labels:     map[string]string{"env": "prod"},
	})
	if res.EvaluatedCount != 5 || res.MatchedCount != 1 || res.SkippedCount != 4 {
		t.Fatalf("counts = (eval=%d, match=%d, skip=%d); want (5, 1, 4)", res.EvaluatedCount, res.MatchedCount, res.SkippedCount)
	}
	assertDryRunDecisions(t, res, matchedTrg.ID, map[string]TriggerSkipReason{
		disabledTrg.ID: TriggerSkipDisabled,
		provTrg.ID:     TriggerSkipProvenance,
		typeTrg.ID:     TriggerSkipEventType,
		filterTrg.ID:   TriggerSkipFilter,
	})

	// Verify hop_depth skip reason
	hopRes := mustDryRunEval(t, h.svc, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
		EventType:  "spoor.alert.fired",
		Subject:    "prod-api",
		Labels:     map[string]string{"env": "prod"},
		HopDepth:   1,
		TriggerIDs: []string{matchedTrg.ID},
	})
	assertSingleSkipReason(t, hopRes, TriggerSkipHopDepth)

	// Verify internal provenance evaluation & non-triggerable internal event type
	intRes := mustDryRunEval(t, h.svc, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceInternal,
		TenantID:   "tenant-a",
		EventType:  "job.failed",
		TriggerIDs: []string{provTrg.ID},
	})
	if len(intRes.Decisions) != 1 || !intRes.Decisions[0].Matched || intRes.Decisions[0].Candidate.Kind != "job" {
		t.Fatalf("expected matched internal job trigger, got %+v", intRes.Decisions)
	}

	nonTrigRes := mustDryRunEval(t, h.svc, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceInternal,
		TenantID:   "tenant-a",
		EventType:  "job.created",
		TriggerIDs: []string{provTrg.ID},
	})
	assertSingleSkipReason(t, nonTrigRes, TriggerSkipEventType)

	// Verify ZERO jobs were admitted during all dry-run evaluations.
	jobs, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 100)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("expected 0 jobs admitted during dry-run, got %d", len(jobs.Items))
	}
}

func mustDryRunEval(t *testing.T, svc *Service, req TriggerDryRunRequest) TriggerDryRunResult {
	t.Helper()
	res, err := svc.DryRunEvaluateEventTriggers(context.Background(), req)
	if err != nil {
		t.Fatalf("DryRunEvaluateEventTriggers: %v", err)
	}
	return res
}

func assertDryRunDecisions(t *testing.T, res TriggerDryRunResult, matchedID string, wantSkips map[string]TriggerSkipReason) {
	t.Helper()
	byID := make(map[string]TriggerDryRunDecision, len(res.Decisions))
	for _, d := range res.Decisions {
		byID[d.TriggerID] = d
	}
	if d := byID[matchedID]; !d.Matched || d.Candidate == nil || d.Candidate.Kind != "workflow" || *d.Candidate.StepCount != 1 {
		t.Fatalf("unexpected matched decision: %+v", d)
	}
	for id, wantReason := range wantSkips {
		if d := byID[id]; d.Matched || d.SkipReason != wantReason {
			t.Fatalf("trigger %s: got (matched=%v, skip=%q); want skip=%q", id, d.Matched, d.SkipReason, wantReason)
		}
	}
}

func assertSingleSkipReason(t *testing.T, res TriggerDryRunResult, want TriggerSkipReason) {
	t.Helper()
	if len(res.Decisions) != 1 || res.Decisions[0].SkipReason != want {
		t.Fatalf("expected single %q skip, got %+v", want, res.Decisions)
	}
}

func TestDryRunEvaluateEventTriggersValidationAndTenantClassifier(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t)
	ctx := context.Background()

	if _, err := h.svc.DryRunEvaluateEventTriggers(ctx, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		EventType:  "spoor.alert",
	}); err == nil {
		t.Fatal("expected error when tenant_id is empty")
	}
	if _, err := h.svc.DryRunEvaluateEventTriggers(ctx, TriggerDryRunRequest{
		Provenance: "invalid",
		TenantID:   "tenant-a",
		EventType:  "spoor.alert",
	}); err == nil {
		t.Fatal("expected error when provenance is invalid")
	}
	if _, err := h.svc.DryRunEvaluateEventTriggers(ctx, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
	}); err == nil {
		t.Fatal("expected error when event_type is empty")
	}
	if _, err := h.svc.DryRunEvaluateEventTriggers(ctx, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
		EventType:  "spoor.alert",
		HopDepth:   -1,
	}); err == nil {
		t.Fatal("expected error when hop_depth is negative")
	}
	if _, err := h.svc.DryRunEvaluateEventTriggers(ctx, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
		EventType:  "spoor.alert",
		TriggerIDs: []string{"   "},
	}); err == nil {
		t.Fatal("expected error when trigger_ids contains blank entries")
	}

	// Verify constraint skip vs non-constraint error propagation.
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	cappedTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "dr-constraint-1"}, domain.EventTrigger{
		Name:        "capped-trigger",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       20,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("create capped trigger: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := h.svc.evaluateTriggerDryRun(canceledCtx, cappedTrg, domain.EventProvenanceWebhook, TriggerEventInput{
		EventID:   "evt_cancel",
		Source:    domain.EventTriggerSourceWebhook,
		TenantID:  "tenant-a",
		EventType: "spoor.alert",
	}); err == nil {
		t.Fatal("expected cancelled context error in evaluateTriggerDryRun to propagate instead of returning constraint skip")
	}

	// Lower source cron_priority_cap below trigger job priority (20) to exercise real constraint skip.
	src, srcRev, err := h.svc.GetSource(ctx, sourceID)
	if err != nil {
		t.Fatalf("GetSource: %v", err)
	}
	src.CronPriorityCap = 10
	srcETag := domain.ETag(srcRev)
	if _, _, err := h.svc.PutSource(ctx, sourceID, MutateOptions{
		IdempotencyKey: "dr-src-cap",
		Precondition:   Precondition{IfMatch: &srcETag},
	}, src); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	capRes := mustDryRunEval(t, h.svc, TriggerDryRunRequest{
		Provenance: domain.EventProvenanceWebhook,
		TenantID:   "tenant-a",
		EventType:  "spoor.alert",
		TriggerIDs: []string{cappedTrg.ID},
	})
	assertSingleSkipReason(t, capRes, TriggerSkipConstraint)

	// Direct classifier test for tenant skip reason.
	trg := domain.EventTrigger{
		TenantID:    "tenant-b",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"*"},

		ID: "trg_1"}
	d := classifyTriggerDryRun(
		trg,
		domain.EventProvenanceWebhook,
		TriggerEventInput{
			EventID:   "evt_1",
			Source:    domain.EventTriggerSourceWebhook,
			TenantID:  "tenant-a",
			EventType: "spoor.alert",
		},
	)
	if d.Matched || d.SkipReason != TriggerSkipTenant {
		t.Fatalf("expected tenant skip reason, got %+v", d)
	}
}
