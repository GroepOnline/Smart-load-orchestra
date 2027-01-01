package domain

import (
	"encoding/json"
	"testing"
	"time"
)

func TestJobApprovalGateFSMTransitions(t *testing.T) {
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	gate := Job{
		ID:             "job_01J00000000000000000000010",
		SchemaVersion:  SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "t-1",
		Kind:           JobKindApprovalGate,
		Priority:       50,
		TrustTier:      "trusted",
		IdempotencyKey: "gate-1",
		State:          JobQueued,
	}
	if !gate.IsApprovalGate() {
		t.Fatal("expected IsApprovalGate() == true")
	}
	if err := gate.Validate(); err != nil {
		t.Fatalf("valid approval_gate failed validation: %v", err)
	}

	if err := gate.Apply(JobAwaitApproval); err != nil {
		t.Fatalf("queued -> awaiting_approval: %v", err)
	}
	if gate.State != JobAwaitingApproval {
		t.Fatalf("state = %q, want %q", gate.State, JobAwaitingApproval)
	}
	if err := gate.Apply(JobDispatch); err == nil {
		t.Fatal("expected awaiting_approval -> dispatch to fail")
	}
	if err := gate.Apply(JobFail); err == nil {
		t.Fatal("expected awaiting_approval -> fail to fail")
	}

	approved := gate
	if err := approved.Apply(JobSucceed); err != nil {
		t.Fatalf("awaiting_approval -> succeeded: %v", err)
	}
	if approved.State != JobSucceeded {
		t.Fatalf("approved state = %q, want %q", approved.State, JobSucceeded)
	}

	cancelled := gate
	if err := cancelled.Apply(JobCancel); err != nil {
		t.Fatalf("awaiting_approval -> cancelled: %v", err)
	}
	if cancelled.State != JobCancelled {
		t.Fatalf("cancelled state = %q, want %q", cancelled.State, JobCancelled)
	}
}

func TestJobApprovalGateValidationRejectsRunnerFields(t *testing.T) {
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	base := func() Job {
		return Job{
			ID:             "job_01J00000000000000000000011",
			SchemaVersion:  SchemaV1,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
			TenantID:       "t-1",
			Kind:           JobKindApprovalGate,
			Priority:       10,
			TrustTier:      "trusted",
			IdempotencyKey: "gate-2",
			State:          JobQueued,
		}
	}
	bud := "bud_01J00000000000000000000001"
	att := "att_01J00000000000000000000001"
	selfRetry := "job_01J00000000000000000000011"
	badRetry := "not-a-job-id"
	badApproval := "not-an-approval-id"
	validApproval := "apr_01J00000000000000000000011"
	withApproval := base()
	withApproval.State = JobAwaitingApproval
	withApproval.ApprovalID = &validApproval
	if err := withApproval.Validate(); err != nil {
		t.Fatalf("valid approval_gate with approval_id failed validation: %v", err)
	}
	workloadWithApproval := Job{
		ID:             "job_01J00000000000000000000012",
		SchemaVersion:  SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "t-1",
		PoolID:         "polp_01J00000000000000000000001",
		SourceID:       "src_01J00000000000000000000001",
		ProfileID:      "prf_01J00000000000000000000001",
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "wl-approval-id",
		State:          JobQueued,
		ApprovalID:     &validApproval,
	}
	if err := workloadWithApproval.Validate(); err == nil {
		t.Fatal("expected workload job with approval_id to fail validation")
	}
	cases := []struct {
		name   string
		mutate func(*Job)
	}{
		{"empty_tenant", func(j *Job) { j.TenantID = "" }},
		{"empty_trust_tier", func(j *Job) { j.TrustTier = "" }},
		{"empty_idempotency_key", func(j *Job) { j.IdempotencyKey = "" }},
		{"pool_id", func(j *Job) { j.PoolID = "polp_01J00000000000000000000001" }},
		{"bad_source_id", func(j *Job) { j.SourceID = "not-a-source-id" }},
		{"profile_id", func(j *Job) { j.ProfileID = "prf_01J00000000000000000000001" }},
		{"handoff_mode", func(j *Job) { j.HandoffMode = HandoffJITEphemeral }},
		{"estimated_units", func(j *Job) { j.EstimatedUnits = 1 }},
		{"budget_id", func(j *Job) { j.BudgetID = &bud }},
		{"resources_override", func(j *Job) { j.ResourcesOverride = &Resources{CPUMillis: 100, MemoryBytes: 1024} }},
		{"latest_attempt_id", func(j *Job) { j.LatestAttemptID = &att }},
		{"impact", func(j *Job) { j.Impact = &JobImpact{} }},
		{"bad_retry_ref", func(j *Job) { j.RetryOfJobID = &badRetry }},
		{"self_retry_ref", func(j *Job) { j.RetryOfJobID = &selfRetry }},
		{"bad_approval_id", func(j *Job) { j.ApprovalID = &badApproval }},
		{"bad_depends_on", func(j *Job) { j.DependsOn = []JobDependency{{JobID: "bad"}} }},
		{"invalid_state", func(j *Job) { j.State = JobRunning }},
		{"invalid_kind", func(j *Job) { j.Kind = JobKind("mystery") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := base()
			tc.mutate(&j)
			if err := j.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestApprovalJobGateActionValidation(t *testing.T) {
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	valid := Approval{
		ID:            "apr_01J00000000000000000000010",
		SchemaVersion: SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Action:        ApprovalJobGate,
		ResourceID:    "job_01J00000000000000000000010",
		Status:        ApprovalPending,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid job:approval_gate approval failed: %v", err)
	}

	invalid := valid
	invalid.ResourceID = "polp_01J00000000000000000000001"
	if err := invalid.Validate(); err == nil {
		t.Fatal("expected non-job resource_id to fail validation for job:approval_gate")
	}
}

func TestWorkflowTemplateApprovalGateStepValidation(t *testing.T) {
	tpl := WorkflowTemplate{
		Steps: []WorkflowStepTemplate{
			{
				StepID:         "build",
				TenantID:       "t-1",
				PoolID:         "polp_01J00000000000000000000001",
				SourceID:       "src_01J00000000000000000000001",
				ProfileID:      "prf_01J00000000000000000000001",
				Priority:       50,
				TrustTier:      "trusted",
				HandoffMode:    HandoffJITEphemeral,
				EstimatedUnits: 1,
			},
			{
				StepID:    "prod-gate",
				Kind:      JobKindApprovalGate,
				TenantID:  "t-1",
				Priority:  50,
				TrustTier: "trusted",
				DependsOn: []WorkflowStepDependency{{StepID: "build"}},
			},
		},
	}
	if err := tpl.Validate(KindSchedule); err != nil {
		t.Fatalf("valid workflow template with approval_gate failed: %v", err)
	}

	bud := "bud_01J00000000000000000000001"
	cases := []struct {
		name   string
		mutate func(*WorkflowStepTemplate)
	}{
		{"empty_tenant", func(s *WorkflowStepTemplate) { s.TenantID = "" }},
		{"empty_trust_tier", func(s *WorkflowStepTemplate) { s.TrustTier = "" }},
		{"priority_too_high", func(s *WorkflowStepTemplate) { s.Priority = 101 }},
		{"bad_source_id", func(s *WorkflowStepTemplate) { s.SourceID = "bad" }},
		{"pool_id", func(s *WorkflowStepTemplate) { s.PoolID = "polp_01J00000000000000000000001" }},
		{"profile_id", func(s *WorkflowStepTemplate) { s.ProfileID = "prf_01J00000000000000000000001" }},
		{"handoff_mode", func(s *WorkflowStepTemplate) { s.HandoffMode = HandoffJITEphemeral }},
		{"estimated_units", func(s *WorkflowStepTemplate) { s.EstimatedUnits = 1 }},
		{"budget_id", func(s *WorkflowStepTemplate) { s.BudgetID = &bud }},
		{"resources_override", func(s *WorkflowStepTemplate) { s.ResourcesOverride = &Resources{CPUMillis: 100, MemoryBytes: 1024} }},
		{"impact", func(s *WorkflowStepTemplate) { s.Impact = &JobImpact{} }},
		{"invalid_kind", func(s *WorkflowStepTemplate) { s.Kind = JobKind("bad") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := tpl
			bad.Steps = append([]WorkflowStepTemplate(nil), tpl.Steps...)
			tc.mutate(&bad.Steps[1])
			if err := bad.Validate(KindSchedule); err == nil {
				t.Fatalf("expected approval_gate workflow step %s to fail validation", tc.name)
			}
		})
	}
}

func TestJobCompositeLiteralSupportsPromotedRetryFields(t *testing.T) {
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	nextRetry := now.Add(5 * time.Second)
	retryOf := "job_01J00000000000000000000001"
	aprID := "apr_01J00000000000000000000002"
	job := Job{
		ID:             "job_01J00000000000000000000002",
		SchemaVersion:  SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "t-1",
		Priority:       10,
		TrustTier:      "trusted",
		IdempotencyKey: "retry-literal-1",
		State:          JobRetryWait,
		RetryPolicy:    &RetryPolicy{MaxAttempts: 3},
		AttemptCount:   2,
		NextRetryAt:    &nextRetry,
		RetryOfJobID:   &retryOf,
		ApprovalID:     &aprID,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	var flat map[string]any
	if err := json.Unmarshal(raw, &flat); err != nil {
		t.Fatalf("unmarshal flat map: %v", err)
	}
	for _, key := range []string{"retry_policy", "attempt_count", "next_retry_at", "retry_of_job_id", "approval_id"} {
		if _, ok := flat[key]; !ok {
			t.Fatalf("expected top-level JSON key %q in %s", key, string(raw))
		}
	}
	var decoded Job
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if decoded.RetryPolicy == nil || decoded.RetryPolicy.MaxAttempts != 3 || decoded.AttemptCount != 2 || decoded.NextRetryAt == nil || !decoded.NextRetryAt.Equal(nextRetry) || decoded.RetryOfJobID == nil || *decoded.RetryOfJobID != retryOf || decoded.ApprovalID == nil || *decoded.ApprovalID != aprID {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
}
