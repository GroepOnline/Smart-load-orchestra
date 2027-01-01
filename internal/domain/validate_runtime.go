package domain

import (
	"fmt"
	"strings"
)

// ValidateJobServiceRefs cross-validates service_refs against profile templates.
func ValidateJobServiceRefs(serviceRefs []string, templates map[string]ServiceTemplate) error {
	if err := validateServiceRefs(KindJob, serviceRefs); err != nil {
		return err
	}
	portOwner := make(map[int]string)
	for i, ref := range serviceRefs {
		tpl, ok := templates[ref]
		if !ok {
			return invalid(KindJob, fmt.Sprintf("service_refs[%d]", i), fmt.Sprintf("unknown service template %q", ref))
		}
		for _, port := range tpl.Ports {
			if prev, exists := portOwner[port]; exists {
				return invalid(KindJob, fmt.Sprintf("service_refs[%d]", i), fmt.Sprintf("loopback port %d collides with service %q", port, prev))
			}
			portOwner[port] = ref
		}
	}
	return nil
}

func validateServiceRefs(kind EntityKind, refs []string) error {
	if len(refs) > 16 {
		return invalid(kind, "service_refs", "must select at most 16 services")
	}
	seen := make(map[string]struct{}, len(refs))
	for i, ref := range refs {
		if !validServiceTemplateName(ref) {
			return invalid(kind, fmt.Sprintf("service_refs[%d]", i), "must match ^[a-z0-9][a-z0-9._-]{0,62}$")
		}
		if _, dup := seen[ref]; dup {
			return invalid(kind, fmt.Sprintf("service_refs[%d]", i), fmt.Sprintf("duplicate service reference %q", ref))
		}
		seen[ref] = struct{}{}
	}
	return nil
}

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
	return firstErr(j.validateRefs(), j.validateExecutionFields())
}

func (j *Job) validateExecutionFields() error {
	const kind = KindJob
	if err := firstErr(
		checkNonEmpty(kind, "trust_tier", j.TrustTier), checkPos(kind, "estimated_units", j.EstimatedUnits),
		checkNonEmpty(kind, "idempotency_key", j.IdempotencyKey), validateServiceRefs(kind, j.ServiceRefs),
		validateJobImpactWithDependencies(kind, "impact", j.Impact, j.DependsOn, IsTrustedTier(j.TrustTier)),
		j.TriggerContext.Validate(kind, "trigger_context"), j.validateJobOutputs(),
	); err != nil {
		return err
	}
	if !j.HandoffMode.Valid() {
		return invalid(kind, "handoff_mode", fmt.Sprintf("invalid value %q", j.HandoffMode))
	}
	if j.ResourcesOverride != nil {
		if err := firstErr(checkPos(kind, "estimated_units", j.EstimatedUnits), checkResources(kind, "resources_override", *j.ResourcesOverride)); err != nil {
			return err
		}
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
	if j.NextRetryAt == nil {
		if j.State == JobRetryWait {
			return invalid(kind, "next_retry_at", "must be set when state is retry_wait")
		}
		return nil
	}
	if err := checkUTC(*j.NextRetryAt); err != nil {
		return invalid(kind, "next_retry_at", err.Error())
	}
	if j.State != JobRetryWait {
		return invalid(kind, "next_retry_at", "must only be set when state is retry_wait")
	}
	return nil
}

func (j *Job) validateRefs() error {
	const kind = KindJob
	if err := firstErr(
		checkNonEmpty(kind, "tenant_id", j.TenantID), checkRef(kind, "pool_id", j.PoolID, KindPool),
		checkRef(kind, "source_id", j.SourceID, KindSource), checkRef(kind, "profile_id", j.ProfileID, KindExecutionProfile),
		checkOptRef(kind, "budget_id", j.BudgetID, KindBudget), checkOptRef(kind, "retry_of_job_id", j.RetryOfJobID, KindJob),
		checkOptRef(kind, "latest_attempt_id", j.LatestAttemptID, KindAttempt),
	); err != nil {
		return err
	}
	if j.RetryOfJobID != nil && *j.RetryOfJobID == j.ID {
		return invalid(kind, "retry_of_job_id", "must not reference the job itself")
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
		if err := validateOutputInputs(kind, fmt.Sprintf("depends_on[%d].output_inputs", i), dep.OutputInputs); err != nil {
			return err
		}
	}
	return nil
}

func (a *Attempt) Validate() error {
	const kind = KindAttempt
	if err := firstErr(
		a.validateKind(kind), checkRef(kind, "job_id", a.JobID, KindJob), checkRef(kind, "system_id", a.SystemID, KindSystem),
		checkPos(kind, "fence_token", a.FenceToken), checkPos(kind, "lease_expires_at_ms", a.LeaseExpiresAtMs),
		checkNonEmpty(kind, "isolation_class", a.IsolationClass), checkPos(kind, "estimated_units", a.EstimatedUnits),
	); err != nil {
		return err
	}
	if !a.HandoffMode.Valid() {
		return invalid(kind, "handoff_mode", fmt.Sprintf("invalid value %q", a.HandoffMode))
	}
	if err := validateAttemptTerminalEvidence(kind, a); err != nil {
		return err
	}
	if !a.State.Valid() {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", a.State))
	}
	return validateAttemptOutcome(kind, a)
}

func validateOptionalMeasuredEvidence(kind EntityKind, field string, value *int64, terminalRequired, terminal bool) error {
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
	if err := firstErr(validateOptionalMeasuredEvidence(kind, "measured_usage", a.MeasuredUsage, false, terminal), validateOptionalMeasuredEvidence(kind, "measured_duration_ms", a.MeasuredDurationMS, true, terminal), validateAttemptOutputs(kind, a, terminal)); err != nil {
		return err
	}
	if a.LogComplete != nil && !terminal {
		return invalid(kind, "log_complete", "must be absent before a terminal outcome")
	}
	if a.CacheTelemetry != nil {
		if err := a.CacheTelemetry.Validate(kind); err != nil {
			return err
		}
		if !terminal {
			return invalid(kind, "cache_telemetry", "must be absent before a terminal outcome")
		}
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
	if a.OutcomeClass == nil {
		return nil
	}
	if !a.OutcomeClass.Valid() {
		return invalid(kind, "outcome_class", fmt.Sprintf("invalid value %q", *a.OutcomeClass))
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
	if err := firstErr(t.validateKind(kind), checkRef(kind, "job_id", t.JobID, KindJob), checkOptRef(kind, "from_system_id", t.FromSystemID, KindSystem), checkOptRef(kind, "to_system_id", t.ToSystemID, KindSystem)); err != nil {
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
	return firstErr(validateTracePolicyMeta(kind, t.PolicyRole, t.PolicyDigest), validateTraceImpact(kind, "impact", t.Impact), validateTraceScheduling(kind, "scheduling", t.Scheduling))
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
	if err := firstErr(b.validateKind(kind), checkPos(kind, "limit", b.Limit), checkNonNeg(kind, "reserved", b.Reserved)); err != nil {
		return err
	}
	if !b.Unit.Valid() {
		return invalid(kind, "unit", fmt.Sprintf("invalid value %q", b.Unit))
	}
	if !b.Window.Valid() {
		return invalid(kind, "window", fmt.Sprintf("invalid value %q", b.Window))
	}
	return checkNonNeg(kind, "spent", b.Spent)
}

func (r *RateCard) Validate() error {
	const kind = KindRateCard
	if err := firstErr(r.validateKind(kind), checkNonNegFloat(kind, "unit_multiplier", r.UnitMultiplier), checkNonNeg(kind, "free_allowance", r.FreeAllowance)); err != nil {
		return err
	}
	if !r.Unit.Valid() {
		return invalid(kind, "unit", fmt.Sprintf("invalid value %q", r.Unit))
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
	return firstErr(
		q.validateKind(kind), checkNonEmpty(kind, "tenant_id", q.TenantID),
		checkNonNeg(kind, "max_concurrent_jobs", q.MaxConcurrentJobs), checkNonNeg(kind, "max_queued_jobs", q.MaxQueuedJobs),
		checkNonNegFloat(kind, "max_burst_spend_usd_24h", q.MaxBurstSpendUSD24h), checkNonNeg(kind, "max_api_rps", q.MaxAPIRPS),
		checkNonNeg(kind, "max_active_ws_streams", q.MaxActiveWSStreams),
	)
}

func (a *Approval) Validate() error {
	const kind = KindApproval
	if err := firstErr(a.validateKind(kind), checkNonEmpty(kind, "resource_id", a.ResourceID)); err != nil {
		return err
	}
	if !a.Action.Valid() {
		return invalid(kind, "action", fmt.Sprintf("invalid value %q", a.Action))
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
	if err := firstErr(l.validateKind(kind), checkNonEmpty(kind, "holder_id", l.HolderID), checkPos(kind, "fence_token", l.FenceToken)); err != nil {
		return err
	}
	if !validExclusiveLeaseKey(l.Key) {
		return invalid(kind, "key", "must match deploy:<env>:<service> or worker:<component>:<duty>")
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
	return firstErr(
		w.validateKind(kind), checkURI(kind, "endpoint", w.Endpoint),
		checkIDSlice(kind, "secret_refs", w.SecretRefs, KindSecretRef), checkStrings(kind, "event_types", w.EventTypes),
		validateWebhookAuth(kind, w.Auth), validateWebhookHeaders(kind, w.Headers, w.SecretHeaders), validateWebhookConnector(kind, w.Connector),
	)
}

func (e *Event) Validate() error {
	const kind = KindEvent
	if err := firstErr(e.validateKind(kind), checkNonEmpty(kind, "type", e.Type)); err != nil {
		return err
	}
	if e.Provenance != "" && !e.Provenance.Valid() {
		return invalid(kind, "provenance", fmt.Sprintf("invalid value %q", e.Provenance))
	}
	if e.Shard < int64(EventShardMin) || e.Shard > int64(EventShardMax) {
		return invalid(kind, "shard", fmt.Sprintf("must be in [%d, %d]", EventShardMin, EventShardMax))
	}
	return firstErr(checkOptRef(kind, "from_system_id", e.FromSystemID, KindSystem), checkOptRef(kind, "to_system_id", e.ToSystemID, KindSystem), checkMap(kind, "data", e.Data))
}

// AttemptCacheTelemetry records per-attempt local and remote build cache outcomes.
type AttemptCacheTelemetry struct {
	Hits                int64 `json:"hits"`
	Misses              int64 `json:"misses"`
	RemoteHits          int64 `json:"remote_hits"`
	RemoteMisses        int64 `json:"remote_misses"`
	RemoteDownloadBytes int64 `json:"remote_download_bytes"`
	RemoteUploadBytes   int64 `json:"remote_upload_bytes"`
	RemoteLatencyMS     int64 `json:"remote_latency_ms"`
}

// Validate enforces non-negative bounds on every counter in AttemptCacheTelemetry.
func (t *AttemptCacheTelemetry) Validate(kind EntityKind) error {
	if t == nil {
		return nil
	}
	return firstErr(
		checkNonNeg(kind, "cache_telemetry.hits", t.Hits), checkNonNeg(kind, "cache_telemetry.misses", t.Misses),
		checkNonNeg(kind, "cache_telemetry.remote_hits", t.RemoteHits), checkNonNeg(kind, "cache_telemetry.remote_misses", t.RemoteMisses),
		checkNonNeg(kind, "cache_telemetry.remote_download_bytes", t.RemoteDownloadBytes), checkNonNeg(kind, "cache_telemetry.remote_upload_bytes", t.RemoteUploadBytes),
		checkNonNeg(kind, "cache_telemetry.remote_latency_ms", t.RemoteLatencyMS),
	)
}
