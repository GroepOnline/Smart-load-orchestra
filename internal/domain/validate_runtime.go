package domain

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

type AnnotationLevel string

const (
	MaxAttemptSummaryBytes, MaxAttemptAnnotations                              = 1024 * 1024, 50
	MaxAnnotationPathBytes, MaxAnnotationTitleBytes, MaxAnnotationMessageBytes = 512, 256, 4096
	AnnotationLevelNotice, AnnotationLevelWarning, AnnotationLevelError        = AnnotationLevel("notice"), AnnotationLevel("warning"), AnnotationLevel("error")
)

type AttemptAnnotation struct {
	Level     AnnotationLevel `json:"level"`
	Message   string          `json:"message"`
	File      string          `json:"file,omitempty"`
	Line      *int            `json:"line,omitempty"`
	EndLine   *int            `json:"end_line,omitempty"`
	Col       *int            `json:"col,omitempty"`
	EndColumn *int            `json:"end_column,omitempty"`
	Title     string          `json:"title,omitempty"`
}

func (l AnnotationLevel) Valid() bool {
	return l == AnnotationLevelNotice || l == AnnotationLevelWarning || l == AnnotationLevelError
}

func ValidateAttemptSummary(summary string) error {
	return validateAnnText("summary", summary, MaxAttemptSummaryBytes, false)
}

func ValidateAttemptAnnotations(items []AttemptAnnotation) error {
	if len(items) > MaxAttemptAnnotations {
		return fmt.Errorf("must contain at most %d annotations", MaxAttemptAnnotations)
	}
	for i, a := range items {
		if !a.Level.Valid() {
			return fmt.Errorf("annotations[%d].level: invalid value %q", i, a.Level)
		}
		if err := firstErr(
			validateAnnText(fmt.Sprintf("annotations[%d].message", i), a.Message, MaxAnnotationMessageBytes, true),
			validateAnnText(fmt.Sprintf("annotations[%d].file", i), a.File, MaxAnnotationPathBytes, false),
			validateAnnText(fmt.Sprintf("annotations[%d].title", i), a.Title, MaxAnnotationTitleBytes, false),
			validateAnnPos(i, a),
		); err != nil {
			return err
		}
	}
	return nil
}

func validateAnnText(field, v string, maxBytes int, required bool) error {
	if required && strings.TrimSpace(v) == "" {
		return fmt.Errorf("%s: must be non-empty", field)
	}
	if len(v) > maxBytes {
		return fmt.Errorf("%s: exceeds %d bytes", field, maxBytes)
	}
	if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
		return fmt.Errorf("%s: must be valid UTF-8 without NUL bytes", field)
	}
	return nil
}

func validateAnnPos(i int, a AttemptAnnotation) error {
	for idx, v := range []*int{a.Line, a.EndLine, a.Col, a.EndColumn} {
		if v != nil && *v < 1 {
			return fmt.Errorf("annotations[%d].%s: must be >= 1", i, [4]string{"line", "end_line", "col", "end_column"}[idx])
		}
	}
	if a.EndLine != nil && a.Line != nil && *a.EndLine < *a.Line {
		return fmt.Errorf("annotations[%d].end_line: must be >= line", i)
	}
	if a.EndColumn != nil && a.Col != nil && (a.EndLine == nil || a.Line == nil || *a.EndLine == *a.Line) && *a.EndColumn < *a.Col {
		return fmt.Errorf("annotations[%d].end_column: must be >= col", i)
	}
	return nil
}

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
	var primaryCPU, primaryMem int64
	if j.ResourcesOverride != nil {
		if err := firstErr(checkPos(kind, "estimated_units", j.EstimatedUnits), checkResources(kind, "resources_override", *j.ResourcesOverride)); err != nil {
			return err
		}
		primaryCPU, primaryMem = j.ResourcesOverride.CPUMillis, j.ResourcesOverride.MemoryBytes
	}
	if err := j.validateJobServices(primaryCPU, primaryMem); err != nil {
		return err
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
		if err := firstErr(
			checkRef(kind, field, dep.JobID, KindJob),
			validateJobDependencyArtifactInputs(kind, fmt.Sprintf("depends_on[%d].artifact_inputs", i), dep.ArtifactInputs),
			validateOutputInputs(kind, fmt.Sprintf("depends_on[%d].output_inputs", i), dep.OutputInputs),
		); err != nil {
			return err
		}
		if dep.JobID == j.ID {
			return invalid(kind, field, "must not reference the job itself")
		}
		if _, dup := seen[dep.JobID]; dup {
			return invalid(kind, field, fmt.Sprintf("duplicate dependency %q", dep.JobID))
		}
		seen[dep.JobID] = struct{}{}
	}
	return nil
}

func (a *Attempt) Validate() error {
	const kind = KindAttempt
	if err := firstErr(
		a.validateKind(kind), checkRef(kind, "job_id", a.JobID, KindJob), checkRef(kind, "system_id", a.SystemID, KindSystem),
		checkPos(kind, "fence_token", a.FenceToken), checkPos(kind, "lease_expires_at_ms", a.LeaseExpiresAtMs),
		checkNonEmpty(kind, "isolation_class", a.IsolationClass), checkPos(kind, "estimated_units", a.EstimatedUnits),
		checkEnum(kind, "handoff_mode", a.HandoffMode, a.HandoffMode.Valid()),
		validateAttemptTerminalEvidence(kind, a), checkEnum(kind, "state", a.State, a.State.Valid()),
	); err != nil {
		return err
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

func validateAttemptSummaryAndAnnotations(kind EntityKind, a *Attempt, terminal bool) error {
	if a.Summary != "" {
		if !terminal {
			return invalid(kind, "summary", "must be absent before a terminal outcome")
		}
		if err := ValidateAttemptSummary(a.Summary); err != nil {
			return invalid(kind, "summary", err.Error())
		}
	}
	if len(a.Annotations) > 0 {
		if !terminal {
			return invalid(kind, "annotations", "must be absent before a terminal outcome")
		}
		if err := ValidateAttemptAnnotations(a.Annotations); err != nil {
			return invalid(kind, "annotations", err.Error())
		}
	}
	return nil
}

func validateAttemptTerminalEvidence(kind EntityKind, a *Attempt) error {
	terminal := terminalAttemptState(a.State)
	if err := firstErr(
		validateAttemptSummaryAndAnnotations(kind, a, terminal),
		validateOptionalMeasuredEvidence(kind, "measured_usage", a.MeasuredUsage, false, terminal),
		validateOptionalMeasuredEvidence(kind, "measured_duration_ms", a.MeasuredDurationMS, true, terminal),
		validateAttemptOutputs(kind, a, terminal),
	); err != nil {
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
	if a.ExecutorDigest != nil {
		if !validSHA256Digest(*a.ExecutorDigest) {
			return invalid(kind, "executor_digest", "must use sha256:<64 lowercase hex>")
		}
		if !terminal {
			return invalid(kind, "executor_digest", "must be absent before a terminal outcome")
		}
	}
	return nil
}

func validateAttemptOutcome(kind EntityKind, a *Attempt) error {
	if a.OutcomeClass == nil {
		return nil
	}
	switch {
	case !a.OutcomeClass.Valid():
		return invalid(kind, "outcome_class", fmt.Sprintf("invalid value %q", *a.OutcomeClass))
	case !terminalAttemptState(a.State):
		return invalid(kind, "outcome_class", "must be absent before a terminal outcome")
	case a.OutcomeClass.TerminalAttemptState() != a.State:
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
		if c.Subscores == nil {
			return invalid(kind, field+".subscores", "must be present")
		}
		if err := firstErr(checkRef(kind, field+".system_id", c.SystemID, KindSystem), checkStrings(kind, field+".rejection_reasons", c.RejectionReasons)); err != nil {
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
	return firstErr(b.validateKind(kind), checkPos(kind, "limit", b.Limit), checkNonNeg(kind, "reserved", b.Reserved), checkEnum(kind, "unit", b.Unit, b.Unit.Valid()), checkEnum(kind, "window", b.Window, b.Window.Valid()), checkNonNeg(kind, "spent", b.Spent))
}
func (r *RateCard) Validate() error {
	const kind = KindRateCard
	return firstErr(r.validateKind(kind), checkNonNegFloat(kind, "unit_multiplier", r.UnitMultiplier), checkNonNeg(kind, "free_allowance", r.FreeAllowance), checkEnum(kind, "unit", r.Unit, r.Unit.Valid()), checkEnum(kind, "source", r.Source, r.Source.Valid()), checkUTCField(kind, "effective_at", r.EffectiveAt))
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
	if err := firstErr(a.validateKind(kind), checkNonEmpty(kind, "resource_id", a.ResourceID), checkEnum(kind, "action", a.Action, a.Action.Valid())); err != nil {
		return err
	}
	if a.Action == ApprovalJobGate {
		if err := checkRef(kind, "resource_id", a.ResourceID, KindJob); err != nil {
			return err
		}
	}
	if err := checkEnum(kind, "status", a.Status, a.Status.Valid()); err != nil {
		return err
	}
	if a.Reviewer != nil && *a.Reviewer == "" {
		return invalid(kind, "reviewer", "must not be empty when present")
	}
	if a.Consumption != nil {
		if err := firstErr(checkNonEmpty(kind, "consumption.token", a.Consumption.Token), checkUTCField(kind, "consumption.consumed_at", a.Consumption.ConsumedAt)); err != nil {
			return err
		}
		if a.Status != ApprovalApproved {
			return invalid(kind, "consumption", "only an approved approval can be consumed")
		}
	}
	return nil
}

func (l *ExclusiveLease) Validate() error {
	const kind = KindExclusiveLease
	if err := firstErr(l.validateKind(kind), checkNonEmpty(kind, "holder_id", l.HolderID), checkPos(kind, "fence_token", l.FenceToken), checkUTCField(kind, "expires_at", l.ExpiresAt)); err != nil {
		return err
	}
	if !validExclusiveLeaseKey(l.Key) {
		return invalid(kind, "key", "must match deploy:<env>:<service> or worker:<component>:<duty>")
	}
	return nil
}
func validExclusiveLeaseKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	first, second, found := strings.Cut(rest, ":")
	return ok && (prefix == "deploy" || prefix == "worker") && found && first != "" && second != "" && !strings.Contains(second, ":")
}
func (w *WebhookDestination) Validate() error {
	const kind = KindWebhookDestination
	return firstErr(w.validateKind(kind), checkURI(kind, "endpoint", w.Endpoint), checkIDSlice(kind, "secret_refs", w.SecretRefs, KindSecretRef), checkStrings(kind, "event_types", w.EventTypes), validateWebhookAuth(kind, w.Auth), validateWebhookHeaders(kind, w.Headers, w.SecretHeaders), validateWebhookConnector(kind, w.Connector))
}
func (e *Event) Validate() error {
	const kind = KindEvent
	if err := firstErr(e.validateKind(kind), checkNonEmpty(kind, "type", e.Type), checkOptRef(kind, "from_system_id", e.FromSystemID, KindSystem), checkOptRef(kind, "to_system_id", e.ToSystemID, KindSystem), checkMap(kind, "data", e.Data)); err != nil {
		return err
	}
	if e.Provenance != "" && !e.Provenance.Valid() {
		return invalid(kind, "provenance", fmt.Sprintf("invalid value %q", e.Provenance))
	}
	if e.Shard < int64(EventShardMin) || e.Shard > int64(EventShardMax) {
		return invalid(kind, "shard", fmt.Sprintf("must be in [%d, %d]", EventShardMin, EventShardMax))
	}
	return nil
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
