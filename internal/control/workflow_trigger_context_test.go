package control

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestScheduleWorkflowArtifactInputsAndTriggerContext(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	// Start from current harness clock and advance past the next scheduled fire.

	wantInputs := []domain.ArtifactInput{
		{Path: "dist/*.tar.gz", Dest: "upstream/dist", Required: true},
	}
	sched := domain.Schedule{
		Name:           "nightly-release",
		CronExpression: "*/5 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  domain.OverlapAllow,
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{
				{
					StepID:         "build",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       20,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
					TriggerContextBindings: &domain.TriggerContextBindings{
						ExposeCoreFields: true,
						AllowedLabels:    []string{"scheduled_at"},
					},
				},
				{
					StepID:         "package",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       20,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
					DependsOn: []domain.WorkflowStepDependency{
						{StepID: "build", ArtifactInputs: wantInputs},
					},
				},
			},
		},
	}
	created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "sched-art-1"}, sched)
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}

	if created.NextRunAt == nil {
		t.Fatal("expected NextRunAt to be computed")
	}
	h.clock.Advance(created.NextRunAt.UTC().Sub(h.clock.Now()) + time.Second)
	rep, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil || rep.Admitted != 1 {
		t.Fatalf("RunScheduleTick = (%+v, %v), want Admitted=1", rep, err)
	}
	after, _, err := h.svc.GetSchedule(ctx, created.ID)
	if err != nil || len(after.LastRunJobIDs) != 2 {
		t.Fatalf("GetSchedule: ids=%v err=%v", after.LastRunJobIDs, err)
	}

	buildJob, _, err := h.svc.GetJob(ctx, after.LastRunJobIDs[0])
	if err != nil {
		t.Fatalf("GetJob(build): %v", err)
	}
	pkgJob, _, err := h.svc.GetJob(ctx, after.LastRunJobIDs[1])
	if err != nil {
		t.Fatalf("GetJob(package): %v", err)
	}

	if len(pkgJob.DependsOn) != 1 || !reflect.DeepEqual(pkgJob.DependsOn[0].ArtifactInputs, wantInputs) {
		t.Fatalf("package depends_on = %+v, want artifact_inputs %+v", pkgJob.DependsOn, wantInputs)
	}
	if buildJob.TriggerContext == nil || buildJob.TriggerContext.Source != domain.TriggerContextSourceSchedule || buildJob.TriggerContext.ScheduleID != created.ID {
		t.Fatalf("build trigger_context = %+v", buildJob.TriggerContext)
	}
	if buildJob.TriggerContext.Bindings == nil || !buildJob.TriggerContext.Bindings.ExposeCoreFields {
		t.Fatalf("build trigger_context.bindings = %+v", buildJob.TriggerContext.Bindings)
	}
	if pkgJob.TriggerContext == nil || pkgJob.TriggerContext.Bindings != nil {
		t.Fatalf("package trigger_context = %+v, want non-nil context with nil bindings", pkgJob.TriggerContext)
	}
}

func TestEventTriggerPropagatesTriggerContextAndPreservesOnRetry(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	wantInputs := []domain.ArtifactInput{{Path: "diag/*.json", Dest: "diag", Required: true}}
	trg := domain.EventTrigger{
		Name:        "spoor-remediate",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		TriggerContextBindings: &domain.TriggerContextBindings{
			ExposeCoreFields: true,
			AllowedLabels:    []string{"severity"},
		},
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{
				{
					StepID:         "diagnose",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       15,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
				},
				{
					StepID:         "remediate",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       15,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
					DependsOn: []domain.WorkflowStepDependency{
						{StepID: "diagnose", ArtifactInputs: wantInputs},
					},
					TriggerContextBindings: &domain.TriggerContextBindings{
						ExposeCoreFields: false,
						AllowedLabels:    []string{"service"},
					},
				},
			},
		},
	}
	createdTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-ctx-1"}, trg)
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	// Include >32 noisy labels and control chars to verify bounding & prioritization.
	detail := map[string]any{"severity": "p1\nignored", "service": "checkout"}
	for i := range 40 {
		detail[fmt.Sprintf("noise_%02d", i)] = "v"
	}
	eval := NewWebhookEventTriggerEvaluator(h.svc)
	admitted, err := eval.EvaluateWebhookEvent(ctx, "evt_01J00000000000000000000099", "spoor.alert.fired", webhook.IngestEvent{
		Source:  "spoor",
		Type:    "alert.fired",
		Subject: "prod-api\r\n",
		Label:   "crit",
		Detail:  detail,
	}, "tenant-a")
	if err != nil || admitted != 2 {
		t.Fatalf("EvaluateWebhookEvent = (%d, %v), want (2, nil)", admitted, err)
	}

	tenantA := "tenant-a"
	page, err := h.svc.ListJobs(ctx, JobListFilter{TenantID: &tenantA}, "", 20)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("ListJobs: len=%d err=%v", len(page.Items), err)
	}
	var diagJob, remJob domain.Job
	for _, j := range page.Items {
		if len(j.DependsOn) == 0 {
			diagJob = j
		} else {
			remJob = j
		}
	}
	if diagJob.TriggerContext == nil || diagJob.TriggerContext.TriggerID != createdTrg.ID || diagJob.TriggerContext.Subject != "prod-api" {
		t.Fatalf("diagJob trigger_context = %+v", diagJob.TriggerContext)
	}
	if len(diagJob.TriggerContext.Labels) > domain.MaxTriggerContextLabels {
		t.Fatalf("labels exceeded max: %d", len(diagJob.TriggerContext.Labels))
	}
	if diagJob.TriggerContext.Labels["severity"] != "p1ignored" || diagJob.TriggerContext.Labels["service"] != "checkout" {
		t.Fatalf("prioritized labels missing or unsanitized: %+v", diagJob.TriggerContext.Labels)
	}
	if diagJob.TriggerContext.Bindings == nil || !diagJob.TriggerContext.Bindings.ExposeCoreFields {
		t.Fatalf("diagJob should inherit trigger-level bindings: %+v", diagJob.TriggerContext.Bindings)
	}
	if remJob.TriggerContext == nil || remJob.TriggerContext.Bindings == nil || remJob.TriggerContext.Bindings.ExposeCoreFields || !reflect.DeepEqual(remJob.TriggerContext.Bindings.AllowedLabels, []string{"service"}) {
		t.Fatalf("remJob should use step-level bindings override: %+v", remJob.TriggerContext)
	}

	// Mark diagnose failed and remediate cancelled, then verify RetryJob and RetryJobSubgraph preserve TriggerContext + ArtifactInputs.
	transitionJobState(t, h, diagJob.ID, domain.JobFailed)
	transitionJobState(t, h, remJob.ID, domain.JobCancelled)

	retriedSingle, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-single-ctx", TenantID: "tenant-a"}, diagJob.ID)
	if err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	if !reflect.DeepEqual(retriedSingle.TriggerContext, diagJob.TriggerContext) {
		t.Fatalf("RetryJob trigger_context mismatch:\ngot:  %+v\nwant: %+v", retriedSingle.TriggerContext, diagJob.TriggerContext)
	}

	subRes, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-sub-ctx", TenantID: "tenant-a"}, diagJob.ID)
	if err != nil || len(subRes.Items) != 2 {
		t.Fatalf("RetryJobSubgraph = (%+v, %v), want 2 items", subRes, err)
	}
	if !reflect.DeepEqual(subRes.Items[0].Job.TriggerContext, diagJob.TriggerContext) {
		t.Fatalf("subgraph root trigger_context mismatch: %+v", subRes.Items[0].Job.TriggerContext)
	}
	if !reflect.DeepEqual(subRes.Items[1].Job.TriggerContext, remJob.TriggerContext) {
		t.Fatalf("subgraph child trigger_context mismatch: %+v", subRes.Items[1].Job.TriggerContext)
	}
	if len(subRes.Items[1].Job.DependsOn) != 1 || !reflect.DeepEqual(subRes.Items[1].Job.DependsOn[0].ArtifactInputs, wantInputs) {
		t.Fatalf("subgraph child artifact_inputs mismatch: %+v", subRes.Items[1].Job.DependsOn)
	}
}

func TestInternalEventTriggerPopulatesTriggerContext(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Admit a seed job and fail it so EvaluateInternalEvent has a real job context.
	seedJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "seed-int-ev-1", TenantID: "tenant-a"}, domain.Job{
		IdempotencyKey: "seed-int-ev-1",
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	transitionJobState(t, h, seedJob.ID, domain.JobFailed)

	trg := domain.EventTrigger{
		Name:        "internal-job-failed",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.failed"},
		TriggerContextBindings: &domain.TriggerContextBindings{
			ExposeCoreFields: true,
			AllowedLabels:    []string{"job_id"},
		},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       15,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	}
	createdTrg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-int-1"}, trg)
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	res, err := h.svc.EvaluateInternalEvent(ctx, domain.Event{
		ID:         "evt_01J00000000000000000000101",
		Type:       "job.failed",
		Provenance: domain.EventProvenanceInternal,
		Shard:      0,
		Data:       map[string]any{"job_id": seedJob.ID, "tenant_id": "tenant-a"},
	})
	if err != nil || len(res.AdmittedJobIDs) != 1 {
		t.Fatalf("EvaluateInternalEvent = (%+v, %v), want 1 admitted job", res, err)
	}
	admitted, _, err := h.svc.GetJob(ctx, res.AdmittedJobIDs[0])
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if admitted.TriggerContext == nil ||
		admitted.TriggerContext.Source != domain.TriggerContextSourceInternalEvent ||
		admitted.TriggerContext.TriggerID != createdTrg.ID ||
		admitted.TriggerContext.EventID != "evt_01J00000000000000000000101" ||
		admitted.TriggerContext.EventType != "job.failed" ||
		admitted.TriggerContext.Subject != seedJob.ID ||
		admitted.TriggerContext.Labels["job_id"] != seedJob.ID {
		t.Fatalf("unexpected internal event trigger_context: %+v", admitted.TriggerContext)
	}
	if admitted.TriggerContext.Bindings == nil || !admitted.TriggerContext.Bindings.ExposeCoreFields {
		t.Fatalf("unexpected internal event bindings: %+v", admitted.TriggerContext.Bindings)
	}
}

func TestTriggerContextBudgetTrimmingAndResolution(t *testing.T) {
	// Verify 8 KiB serialized budget enforcement trims excess labels deterministically.
	rawVal := make([]byte, domain.MaxTriggerContextLabelValueBytes)
	for i := range rawVal {
		rawVal[i] = 'a'
	}
	bigVal := string(rawVal)
	labels := make(map[string]string, 25)
	for i := range 25 {
		labels[fmt.Sprintf("k_%02d", i)] = bigVal
	}
	trg := domain.EventTrigger{
		ID: "trg_01J00000000000000000000077",
		TriggerContextBindings: &domain.TriggerContextBindings{
			AllowedLabels: []string{"k_24"},
		},
	}
	tc := buildEventTriggerContext(trg, TriggerEventInput{
		EventID:   "evt_01J00000000000000000000077",
		Source:    domain.EventTriggerSourceWebhook,
		EventType: "ci.push",
		Labels:    labels,
		HopDepth:  99,
	})
	if err := tc.Validate(domain.KindJob, "trigger_context"); err != nil {
		t.Fatalf("trimmed trigger context failed Validate: %v", err)
	}
	if tc.HopDepth != domain.MaxEventTriggerDepth {
		t.Fatalf("HopDepth = %d, want clamped %d", tc.HopDepth, domain.MaxEventTriggerDepth)
	}
	if tc.Labels["k_24"] != bigVal {
		t.Fatalf("prioritized label k_24 should be preserved after trimming")
	}

	// Approval gates never receive bindings even when fallback bindings exist.
	resolvedGate := resolveJobTriggerContext(tc, nil, trg.TriggerContextBindings, true)
	if resolvedGate == nil || resolvedGate.Bindings != nil {
		t.Fatalf("approval gate should have nil bindings, got %+v", resolvedGate)
	}
	if resolveJobTriggerContext(nil, nil, trg.TriggerContextBindings, false) != nil {
		t.Fatal("nil base context should resolve to nil")
	}
}

func TestResolveJobTriggerContextPreservesAllowedLabelsWhenOverBudget(t *testing.T) {
	rawVal := make([]byte, domain.MaxTriggerContextLabelValueBytes)
	for i := range rawVal {
		rawVal[i] = 'a'
	}
	bigVal := string(rawVal)

	// Build a base TriggerContext that fits within the 8 KiB budget on its own,
	// with an allowed label ("z_allowed") that sorts last alphabetically so
	// unprioritized trimming would evict it first.
	labels := make(map[string]string, 15)
	for i := range 14 {
		labels[fmt.Sprintf("a_noise_%02d", i)] = bigVal
	}
	labels["z_allowed"] = bigVal

	base := &domain.TriggerContext{
		Source:    domain.TriggerContextSourceWebhook,
		TriggerID: "trg_01J00000000000000000000088",
		EventID:   "evt_01J00000000000000000000088",
		EventType: "ci.push",
		Labels:    labels,
	}
	if err := base.Validate(domain.KindJob, "trigger_context"); err != nil {
		t.Fatalf("base TriggerContext should fit budget before bindings: %v", err)
	}

	// Attaching bindings with enough allowed labels pushes the serialized payload
	// over MaxTriggerContextPayloadBytes, triggering trimTriggerContextToBudget.
	allowed := []string{"z_allowed"}
	for i := range 25 {
		allowed = append(allowed, fmt.Sprintf("extra_allowed_label_name_%02d_padding_for_budget", i))
	}
	bindings := &domain.TriggerContextBindings{
		ExposeCoreFields: true,
		AllowedLabels:    allowed,
	}

	resolved := resolveJobTriggerContext(base, bindings, nil, false)
	if err := resolved.Validate(domain.KindJob, "trigger_context"); err != nil {
		t.Fatalf("resolved TriggerContext failed Validate: %v", err)
	}
	if resolved.Labels["z_allowed"] != bigVal {
		t.Fatalf("allowed label z_allowed was dropped during over-budget trim; remaining labels: %d", len(resolved.Labels))
	}
	if len(resolved.Labels) >= len(base.Labels) {
		t.Fatalf("expected over-budget trim to drop at least one unrelated label; got %d, base had %d", len(resolved.Labels), len(base.Labels))
	}
	// Ensure base context labels were not mutated by trimming the resolved clone.
	if len(base.Labels) != 15 {
		t.Fatalf("base.Labels mutated: len=%d, want 15", len(base.Labels))
	}
}
