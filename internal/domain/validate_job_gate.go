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
	for _, req := range [][2]string{{"tenant_id", j.TenantID}, {"trust_tier", j.TrustTier}, {"idempotency_key", j.IdempotencyKey}} {
		if err := checkNonEmpty(kind, req[0], req[1]); err != nil {
			return err
		}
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
	for _, check := range []struct {
		bad        bool
		field, msg string
	}{
		{j.PoolID != "", "pool_id", "must be omitted for approval_gate jobs"},
		{j.ProfileID != "", "profile_id", "must be omitted for approval_gate jobs"},
		{j.HandoffMode != "", "handoff_mode", "must be omitted for approval_gate jobs"},
		{j.EstimatedUnits != 0, "estimated_units", "must be 0 or omitted for approval_gate jobs"},
		{j.BudgetID != nil, "budget_id", "must be omitted for approval_gate jobs"},
		{j.ResourcesOverride != nil, "resources_override", "must be omitted for approval_gate jobs"},
		{len(j.ServiceRefs) > 0, "service_refs", "must be omitted for approval_gate jobs"},
		{j.LatestAttemptID != nil, "latest_attempt_id", "must be omitted for approval_gate jobs"},
		{j.Impact != nil, "impact", "must be omitted for approval_gate jobs"},
	} {
		if check.bad {
			return invalid(KindJob, check.field, check.msg)
		}
	}
	return nil
}
