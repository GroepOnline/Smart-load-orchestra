package domain

import (
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain/sidecar"
)

func (j *Job) Validate() error {
	const kind = KindJob
	if err := j.validateKind(kind); err != nil {
		return err
	}
	if j.Kind != "" && !j.Kind.Valid() {
		return invalid(kind, "kind", fmt.Sprintf("invalid value %q", j.Kind))
	}
	if j.IsApprovalGate() {
		return j.validateApprovalGate()
	}
	if err := j.validateRefs(); err != nil {
		return err
	}
	return j.validateExecutionFields()
}

func (j *Job) validateExecutionFields() error {
	const kind = KindJob
	if err := checkNonEmpty(kind, "trust_tier", j.TrustTier); err != nil {
		return err
	}
	if !j.HandoffMode.Valid() {
		return invalid(kind, "handoff_mode", fmt.Sprintf("invalid value %q", j.HandoffMode))
	}
	if err := checkPos(kind, "estimated_units", j.EstimatedUnits); err != nil {
		return err
	}
	var primaryCPU, primaryMem int64
	if j.ResourcesOverride != nil {
		if err := checkResources(kind, "resources_override", *j.ResourcesOverride); err != nil {
			return err
		}
		primaryCPU, primaryMem = j.ResourcesOverride.CPUMillis, j.ResourcesOverride.MemoryBytes
	}
	if err := checkNonEmpty(kind, "idempotency_key", j.IdempotencyKey); err != nil {
		return err
	}
	if err := validateJobImpactWithDependencies(kind, "impact", j.Impact, j.DependsOn, IsTrustedTier(j.TrustTier)); err != nil {
		return err
	}
	if err := j.TriggerContext.Validate(kind, "trigger_context"); err != nil {
		return err
	}
	if err := sidecar.ValidateServiceContainers(j.Services, primaryCPU, primaryMem); err != nil {
		return invalid(kind, "services", err.Error())
	}
	if !j.State.Valid() || j.State == JobAwaitingApproval {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", j.State))
	}
	return j.validateRetryFields(kind)
}

func (j *Job) validateRetryFields(kind EntityKind) error {
	if err := j.RetryPolicy.Validate(kind, "retry_policy"); err != nil {
		return err
	}
	if j.AttemptCount < 0 || j.AttemptCount > MaxRetryAttempts {
		return invalid(kind, "attempt_count", fmt.Sprintf("must be between 0 and %d", MaxRetryAttempts))
	}
	if j.NextRetryAt != nil {
		if err := checkUTC(*j.NextRetryAt); err != nil {
			return invalid(kind, "next_retry_at", err.Error())
		}
		if j.State != JobRetryWait {
			return invalid(kind, "next_retry_at", "must only be set when state is retry_wait")
		}
	} else if j.State == JobRetryWait {
		return invalid(kind, "next_retry_at", "must be set when state is retry_wait")
	}
	return nil
}

func (j *Job) validateRefs() error {
	const kind = KindJob
	if err := checkNonEmpty(kind, "tenant_id", j.TenantID); err != nil {
		return err
	}
	if err := checkRef(kind, "pool_id", j.PoolID, KindPool); err != nil {
		return err
	}
	if err := checkRef(kind, "source_id", j.SourceID, KindSource); err != nil {
		return err
	}
	if err := checkRef(kind, "profile_id", j.ProfileID, KindExecutionProfile); err != nil {
		return err
	}
	if err := checkOptRef(kind, "budget_id", j.BudgetID, KindBudget); err != nil {
		return err
	}
	if err := checkOptRef(kind, "retry_of_job_id", j.RetryOfJobID, KindJob); err != nil {
		return err
	}
	if j.RetryOfJobID != nil && *j.RetryOfJobID == j.ID {
		return invalid(kind, "retry_of_job_id", "must not reference the job itself")
	}
	if err := checkOptRef(kind, "latest_attempt_id", j.LatestAttemptID, KindAttempt); err != nil {
		return err
	}
	if j.ApprovalID != nil {
		return invalid(kind, "approval_id", "must be omitted for workload jobs")
	}
	return j.validateDependsOn()
}

func (j *Job) validateDependsOn() error {
	const kind = KindJob
	if len(j.DependsOn) > MaxJobDependencies {
		return invalid(kind, "depends_on", fmt.Sprintf("must have at most %d dependencies", MaxJobDependencies))
	}
	seen := make(map[string]struct{}, len(j.DependsOn))
	for i, dep := range j.DependsOn {
		field := fmt.Sprintf("depends_on[%d].job_id", i)
		if err := checkRef(kind, field, dep.JobID, KindJob); err != nil {
			return err
		}
		if dep.JobID == j.ID {
			return invalid(kind, field, "must not reference the job itself")
		}
		if _, dup := seen[dep.JobID]; dup {
			return invalid(kind, field, fmt.Sprintf("duplicate dependency %q", dep.JobID))
		}
		seen[dep.JobID] = struct{}{}
		if err := validateJobDependencyArtifactInputs(kind, fmt.Sprintf("depends_on[%d].artifact_inputs", i), dep.ArtifactInputs); err != nil {
			return err
		}
	}
	return nil
}

func validateJobDependencyArtifactInputs(kind EntityKind, field string, inputs []ArtifactInput) error {
	if len(inputs) > MaxJobDependencyArtifactInputs {
		return invalid(kind, field, fmt.Sprintf("must have at most %d artifact inputs", MaxJobDependencyArtifactInputs))
	}
	for i, input := range inputs {
		itemField := fmt.Sprintf("%s[%d]", field, i)
		if err := validateArtifactPathPattern(input.Path); err != nil {
			return invalid(kind, itemField+".path", err.Error())
		}
		if input.Dest != "" {
			if err := ValidateArtifactDestPath(input.Dest); err != nil {
				return invalid(kind, itemField+".dest", err.Error())
			}
		}
	}
	return nil
}

func (a *Attempt) Validate() error {
	const kind = KindAttempt
	if err := a.validateKind(kind); err != nil {
		return err
	}
	if err := checkRef(kind, "job_id", a.JobID, KindJob); err != nil {
		return err
	}
	if err := checkRef(kind, "system_id", a.SystemID, KindSystem); err != nil {
		return err
	}
	if err := checkPos(kind, "fence_token", a.FenceToken); err != nil {
		return err
	}
	if err := checkPos(kind, "lease_expires_at_ms", a.LeaseExpiresAtMs); err != nil {
		return err
	}
	if !a.HandoffMode.Valid() {
		return invalid(kind, "handoff_mode", fmt.Sprintf("invalid value %q", a.HandoffMode))
	}
	if err := checkNonEmpty(kind, "isolation_class", a.IsolationClass); err != nil {
		return err
	}
	if err := checkPos(kind, "estimated_units", a.EstimatedUnits); err != nil {
		return err
	}
	if err := validateAttemptTerminalEvidence(kind, a); err != nil {
		return err
	}
	if !a.State.Valid() {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", a.State))
	}
	return validateAttemptOutcome(kind, a)
}

func validateOptionalMeasuredEvidence(kind EntityKind, field string, value *int64, terminalRequired bool, terminal bool) error {
	if value == nil {
		return nil
	}
	if err := checkNonNeg(kind, field, *value); err != nil {
		return err
	}
	if terminalRequired && !terminal {
		return invalid(kind, field, "must be absent before a terminal outcome")
	}
	return nil
}

func validateAttemptTerminalEvidence(kind EntityKind, a *Attempt) error {
	terminal := terminalAttemptState(a.State)
	if err := validateOptionalMeasuredEvidence(kind, "measured_usage", a.MeasuredUsage, false, terminal); err != nil {
		return err
	}
	if err := validateOptionalMeasuredEvidence(kind, "measured_duration_ms", a.MeasuredDurationMS, true, terminal); err != nil {
		return err
	}
	if a.LogComplete != nil && !terminal {
		return invalid(kind, "log_complete", "must be absent before a terminal outcome")
	}
	if a.ExecutorDigest == nil {
		return nil
	}
	if !validSHA256Digest(*a.ExecutorDigest) {
		return invalid(kind, "executor_digest", "must use sha256:<64 lowercase hex>")
	}
	if !terminal {
		return invalid(kind, "executor_digest", "must be absent before a terminal outcome")
	}
	return nil
}

func validateAttemptOutcome(kind EntityKind, a *Attempt) error {
	if a.OutcomeClass != nil && !a.OutcomeClass.Valid() {
		return invalid(kind, "outcome_class", fmt.Sprintf("invalid value %q", *a.OutcomeClass))
	}
	if a.OutcomeClass == nil {
		return nil
	}
	if !terminalAttemptState(a.State) {
		return invalid(kind, "outcome_class", "must be absent before a terminal outcome")
	}
	if a.OutcomeClass.TerminalAttemptState() != a.State {
		return invalid(kind, "outcome_class", "does not match terminal state")
	}
	return nil
}

func terminalAttemptState(state AttemptState) bool {
	return state == AttemptSucceeded || state == AttemptFailed || state == AttemptCancelled
}

func (t *DecisionTrace) Validate() error {
	const kind = KindDecisionTrace
	if err := t.validateKind(kind); err != nil {
		return err
	}
	if err := checkRef(kind, "job_id", t.JobID, KindJob); err != nil {
		return err
	}
	if err := checkOptRef(kind, "from_system_id", t.FromSystemID, KindSystem); err != nil {
		return err
	}
	if err := checkOptRef(kind, "to_system_id", t.ToSystemID, KindSystem); err != nil {
		return err
	}
	if t.Candidates == nil {
		return invalid(kind, "candidates", "must be present")
	}
	for i, c := range t.Candidates {
		field := fmt.Sprintf("candidates[%d]", i)
		if err := checkRef(kind, field+".system_id", c.SystemID, KindSystem); err != nil {
			return err
		}
		if c.Subscores == nil {
			return invalid(kind, field+".subscores", "must be present")
		}
		if err := checkStrings(kind, field+".rejection_reasons", c.RejectionReasons); err != nil {
			return err
		}
	}
	if err := validateTracePolicyMeta(kind, t.PolicyRole, t.PolicyDigest); err != nil {
		return err
	}
	if err := validateTraceImpact(kind, "impact", t.Impact); err != nil {
		return err
	}
	return validateTraceScheduling(kind, "scheduling", t.Scheduling)
}

func validateTracePolicyMeta(kind EntityKind, role, digest string) error {
	if role != "" && role != "active" && role != "canary" {
		return invalid(kind, "policy_role", fmt.Sprintf("invalid value %q", role))
	}
	if digest != "" && !validSHA256Digest("sha256:"+digest) {
		return invalid(kind, "policy_digest", "must be a 64-character lowercase hex SHA-256 digest")
	}
	return nil
}

func (b *Budget) Validate() error {
	const kind = KindBudget
	if err := b.validateKind(kind); err != nil {
		return err
	}
	if !b.Unit.Valid() {
		return invalid(kind, "unit", fmt.Sprintf("invalid value %q", b.Unit))
	}
	if !b.Window.Valid() {
		return invalid(kind, "window", fmt.Sprintf("invalid value %q", b.Window))
	}
	if err := checkPos(kind, "limit", b.Limit); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "reserved", b.Reserved); err != nil {
		return err
	}
	return checkNonNeg(kind, "spent", b.Spent)
}

func (r *RateCard) Validate() error {
	const kind = KindRateCard
	if err := r.validateKind(kind); err != nil {
		return err
	}
	if !r.Unit.Valid() {
		return invalid(kind, "unit", fmt.Sprintf("invalid value %q", r.Unit))
	}
	if err := checkNonNegFloat(kind, "unit_multiplier", r.UnitMultiplier); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "free_allowance", r.FreeAllowance); err != nil {
		return err
	}
	if !r.Source.Valid() {
		return invalid(kind, "source", fmt.Sprintf("invalid value %q", r.Source))
	}
	if err := checkUTC(r.EffectiveAt); err != nil {
		return invalid(kind, "effective_at", err.Error())
	}
	return nil
}

func (q *TenantQuota) Validate() error {
	const kind = KindTenantQuota
	if err := q.validateKind(kind); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "tenant_id", q.TenantID); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "max_concurrent_jobs", q.MaxConcurrentJobs); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "max_queued_jobs", q.MaxQueuedJobs); err != nil {
		return err
	}
	if err := checkNonNegFloat(kind, "max_burst_spend_usd_24h", q.MaxBurstSpendUSD24h); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "max_api_rps", q.MaxAPIRPS); err != nil {
		return err
	}
	return checkNonNeg(kind, "max_active_ws_streams", q.MaxActiveWSStreams)
}

func (a *Approval) Validate() error {
	const kind = KindApproval
	if err := a.validateKind(kind); err != nil {
		return err
	}
	if !a.Action.Valid() {
		return invalid(kind, "action", fmt.Sprintf("invalid value %q", a.Action))
	}
	if err := checkNonEmpty(kind, "resource_id", a.ResourceID); err != nil {
		return err
	}
	if a.Action == ApprovalJobGate {
		if err := checkRef(kind, "resource_id", a.ResourceID, KindJob); err != nil {
			return err
		}
	}
	if !a.Status.Valid() {
		return invalid(kind, "status", fmt.Sprintf("invalid value %q", a.Status))
	}
	if a.Reviewer != nil && *a.Reviewer == "" {
		return invalid(kind, "reviewer", "must not be empty when present")
	}
	if a.Consumption != nil {
		if err := checkNonEmpty(kind, "consumption.token", a.Consumption.Token); err != nil {
			return err
		}
		if err := checkUTC(a.Consumption.ConsumedAt); err != nil {
			return invalid(kind, "consumption.consumed_at", err.Error())
		}
		if a.Status != ApprovalApproved {
			return invalid(kind, "consumption", "only an approved approval can be consumed")
		}
	}
	return nil
}

func (l *ExclusiveLease) Validate() error {
	const kind = KindExclusiveLease
	if err := l.validateKind(kind); err != nil {
		return err
	}
	if !validExclusiveLeaseKey(l.Key) {
		return invalid(kind, "key", "must match deploy:<env>:<service> or worker:<component>:<duty>")
	}
	if err := checkNonEmpty(kind, "holder_id", l.HolderID); err != nil {
		return err
	}
	if err := checkPos(kind, "fence_token", l.FenceToken); err != nil {
		return err
	}
	if err := checkUTC(l.ExpiresAt); err != nil {
		return invalid(kind, "expires_at", err.Error())
	}
	return nil
}

func validExclusiveLeaseKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	if !ok || (prefix != "deploy" && prefix != "worker") {
		return false
	}
	first, second, found := strings.Cut(rest, ":")
	return found && first != "" && second != "" && !strings.Contains(second, ":")
}

func (w *WebhookDestination) Validate() error {
	const kind = KindWebhookDestination
	if err := w.validateKind(kind); err != nil {
		return err
	}
	if err := checkURI(kind, "endpoint", w.Endpoint); err != nil {
		return err
	}
	if err := checkIDSlice(kind, "secret_refs", w.SecretRefs, KindSecretRef); err != nil {
		return err
	}
	if err := checkStrings(kind, "event_types", w.EventTypes); err != nil {
		return err
	}
	if err := validateWebhookAuth(kind, w.Auth); err != nil {
		return err
	}
	if err := validateWebhookHeaders(kind, w.Headers, w.SecretHeaders); err != nil {
		return err
	}
	return validateWebhookConnector(kind, w.Connector)
}

func (e *Event) Validate() error {
	const kind = KindEvent
	if err := e.validateKind(kind); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "type", e.Type); err != nil {
		return err
	}
	if e.Provenance != "" && !e.Provenance.Valid() {
		return invalid(kind, "provenance", fmt.Sprintf("invalid value %q", e.Provenance))
	}
	if e.Shard < int64(EventShardMin) || e.Shard > int64(EventShardMax) {
		return invalid(kind, "shard", fmt.Sprintf("must be in [%d, %d]", EventShardMin, EventShardMax))
	}
	if err := checkOptRef(kind, "from_system_id", e.FromSystemID, KindSystem); err != nil {
		return err
	}
	if err := checkOptRef(kind, "to_system_id", e.ToSystemID, KindSystem); err != nil {
		return err
	}
	return checkMap(kind, "data", e.Data)
}

func (p *SyncProposal) Validate() error {
	const kind = KindPlatformPolicy
	if err := checkNonEmpty(kind, "id", p.ID); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "current_limit", p.CurrentLimit); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "proposed_limit", p.ProposedLimit); err != nil {
		return err
	}
	if err := checkURI(kind, "source", p.Source); err != nil {
		return err
	}
	if err := checkUTC(p.ObservedAt); err != nil {
		return invalid(kind, "observed_at", err.Error())
	}
	if !p.State.Valid() {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", p.State))
	}
	return nil
}
