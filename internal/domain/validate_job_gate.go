package domain

import "fmt"

// JobDependency declares one upstream job dependency edge.
type JobDependency struct {
	JobID          string          `json:"job_id"`
	AllowFailure   bool            `json:"allow_failure,omitempty"`
	ArtifactInputs []ArtifactInput `json:"artifact_inputs,omitempty"`
}

// IsApprovalGate reports whether j is a runner-less manual approval gate node.
func (j Job) IsApprovalGate() bool {
	return j.Kind == JobKindApprovalGate
}

func (j *Job) validateApprovalGate() error {
	const kind = KindJob
	if err := checkNonEmpty(kind, "tenant_id", j.TenantID); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "trust_tier", j.TrustTier); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "idempotency_key", j.IdempotencyKey); err != nil {
		return err
	}
	if j.SourceID != "" {
		if err := checkRef(kind, "source_id", j.SourceID, KindSource); err != nil {
			return err
		}
	}
	if err := j.validateApprovalGateRunnerless(); err != nil {
		return err
	}
	if err := checkOptRef(kind, "retry_of_job_id", j.RetryOfJobID, KindJob); err != nil {
		return err
	}
	if j.RetryOfJobID != nil && *j.RetryOfJobID == j.ID {
		return invalid(kind, "retry_of_job_id", "must not reference the job itself")
	}
	if err := checkOptRef(kind, "approval_id", j.ApprovalID, KindApproval); err != nil {
		return err
	}
	if err := j.validateDependsOn(); err != nil {
		return err
	}
	if err := j.TriggerContext.Validate(kind, "trigger_context"); err != nil {
		return err
	}
	switch j.State {
	case JobQueued, JobAwaitingApproval, JobSucceeded, JobCancelled:
		return nil
	default:
		return invalid(kind, "state", fmt.Sprintf("invalid approval_gate state %q", j.State))
	}
}

func (j *Job) validateApprovalGateRunnerless() error {
	const kind = KindJob
	if j.PoolID != "" {
		return invalid(kind, "pool_id", "must be omitted for approval_gate jobs")
	}
	if j.ProfileID != "" {
		return invalid(kind, "profile_id", "must be omitted for approval_gate jobs")
	}
	if j.HandoffMode != "" {
		return invalid(kind, "handoff_mode", "must be omitted for approval_gate jobs")
	}
	if j.EstimatedUnits != 0 {
		return invalid(kind, "estimated_units", "must be 0 or omitted for approval_gate jobs")
	}
	if j.BudgetID != nil {
		return invalid(kind, "budget_id", "must be omitted for approval_gate jobs")
	}
	if j.ResourcesOverride != nil {
		return invalid(kind, "resources_override", "must be omitted for approval_gate jobs")
	}
	if j.LatestAttemptID != nil {
		return invalid(kind, "latest_attempt_id", "must be omitted for approval_gate jobs")
	}
	if j.Impact != nil {
		return invalid(kind, "impact", "must be omitted for approval_gate jobs")
	}
	return nil
}
