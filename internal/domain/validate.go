package domain

import (
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
	"unicode"
)

func (e *Envelope) validateKind(kind EntityKind) error {
	if err := ValidateEntityID(kind, e.ID); err != nil {
		return invalid(kind, "id", err.Error())
	}
	if e.SchemaVersion != SchemaV1 {
		return invalid(kind, "schema_version", fmt.Sprintf("must be %q", SchemaV1))
	}
	if e.Revision < 1 {
		return invalid(kind, "revision", "must be >= 1")
	}
	if err := checkUTC(e.CreatedAt); err != nil {
		return invalid(kind, "created_at", err.Error())
	}
	if err := checkUTC(e.UpdatedAt); err != nil {
		return invalid(kind, "updated_at", err.Error())
	}
	return nil
}

func checkUTC(t time.Time) error {
	if t.IsZero() {
		return fmt.Errorf("must be a non-zero RFC 3339 timestamp")
	}
	if _, offset := t.Zone(); offset != 0 {
		return fmt.Errorf("must be UTC (Z suffix)")
	}
	return nil
}

func checkNonEmpty(kind EntityKind, field, v string) error {
	if v == "" {
		return invalid(kind, field, "must not be empty")
	}
	return nil
}

func checkPos(kind EntityKind, field string, v int64) error {
	if v < 1 {
		return invalid(kind, field, "must be >= 1")
	}
	return nil
}

func checkNonNeg(kind EntityKind, field string, v int64) error {
	if v < 0 {
		return invalid(kind, field, "must be >= 0")
	}
	return nil
}

func checkNonNegFloat(kind EntityKind, field string, v float64) error {
	if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return invalid(kind, field, "must be finite and >= 0")
	}
	return nil
}

func checkURI(kind EntityKind, field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return invalid(kind, field, "must be an absolute URI")
	}
	return nil
}

func checkRef(kind EntityKind, field, id string, target EntityKind) error {
	if err := ValidateEntityID(target, id); err != nil {
		return invalid(kind, field, err.Error())
	}
	return nil
}

func checkOptRef(kind EntityKind, field string, id *string, target EntityKind) error {
	if id != nil {
		return checkRef(kind, field, *id, target)
	}
	return nil
}

func checkStrings(kind EntityKind, field string, items []string) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, s := range items {
		if s == "" {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), "must not be empty")
		}
	}
	return nil
}

func checkIDSlice(kind EntityKind, field string, items []string, target EntityKind) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, s := range items {
		if err := ValidateEntityID(target, s); err != nil {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), err.Error())
		}
	}
	return nil
}

func checkEnums[T ~string](kind EntityKind, field string, items []T, ok func(T) bool) error {
	if items == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	for i, v := range items {
		if !ok(v) {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), fmt.Sprintf("invalid value %q", v))
		}
	}
	return nil
}

func checkResources(kind EntityKind, field string, r Resources) error {
	if err := checkPos(kind, field+".cpu_millis", r.CPUMillis); err != nil {
		return err
	}
	if err := checkPos(kind, field+".memory_bytes", r.MemoryBytes); err != nil {
		return err
	}
	if r.DiskBytes != nil {
		if err := checkNonNeg(kind, field+".disk_bytes", *r.DiskBytes); err != nil {
			return err
		}
	}
	return nil
}

func checkMap[K comparable, V any](kind EntityKind, field string, m map[K]V) error {
	if m == nil {
		return invalid(kind, field, "must be present (object, possibly empty)")
	}
	return nil
}

// Validate mirrors platform-policy.schema.json including the policy invariant
// running_lease_ttl_ms >= 3*heartbeat + failover and
// accept_ttl_ms >= failover + heartbeat (overflow-safe comparisons).
func (p *PlatformPolicy) Validate() error {
	const kind = KindPlatformPolicy
	if err := p.validateKind(kind); err != nil {
		return err
	}
	for _, f := range []struct {
		name string
		v    int64
	}{
		{"heartbeat_interval_ms", p.HeartbeatIntervalMs},
		{"accept_ttl_ms", p.AcceptTTLMs},
		{"running_lease_ttl_ms", p.RunningLeaseTTLMs},
		{"reaper_interval_ms", p.ReaperIntervalMs},
		{"self_fence_margin_ms", p.SelfFenceMarginMs},
		{"offline_log_buffer_bytes", p.OfflineLogBufferBytes},
		{"node_jwt_max_ttl_sec", p.NodeJWTMaxTTLSec},
		{"runner_image_max_age_days", p.RunnerImageMaxAgeDays},
	} {
		if err := checkPos(kind, f.name, f.v); err != nil {
			return err
		}
	}
	for _, f := range []struct {
		name string
		v    int64
	}{
		{"failover_budget_ms", p.FailoverBudgetMs},
		{"max_burst_starts_per_minute", p.MaxBurstStartsPerMinute},
		{"burst_hold_sec", p.BurstHoldSec},
		{"burst_cooldown_sec", p.BurstCooldownSec},
	} {
		if err := checkNonNeg(kind, f.name, f.v); err != nil {
			return err
		}
	}
	if err := p.validateLeaseTiming(); err != nil {
		return err
	}
	if err := validatePolicyLimits(p.Limits); err != nil {
		return err
	}
	if p.ControlEndpoints == nil {
		return invalid(kind, "control_endpoints", "must be present")
	}
	for i, ep := range p.ControlEndpoints {
		if err := checkURI(kind, fmt.Sprintf("control_endpoints[%d]", i), ep); err != nil {
			return err
		}
	}
	if !p.DispatchMode.Valid() {
		return invalid(kind, "dispatch_mode", fmt.Sprintf("invalid value %q", p.DispatchMode))
	}
	if !p.DedupePolicy.Valid() {
		return invalid(kind, "dedupe_policy", fmt.Sprintf("invalid value %q", p.DedupePolicy))
	}
	return nil
}

func (p *PlatformPolicy) validateLeaseTiming() error {
	const kind = KindPlatformPolicy
	// Guard: accept_ttl >= failover + heartbeat (subtraction avoids overflow).
	if p.AcceptTTLMs < p.FailoverBudgetMs || p.AcceptTTLMs-p.FailoverBudgetMs < p.HeartbeatIntervalMs {
		return invalid(kind, "accept_ttl_ms", "must be >= failover_budget_ms + heartbeat_interval_ms")
	}
	// Guard: running_lease_ttl >= 3*heartbeat + failover.
	if p.RunningLeaseTTLMs < p.FailoverBudgetMs || (p.RunningLeaseTTLMs-p.FailoverBudgetMs)/3 < p.HeartbeatIntervalMs {
		return invalid(kind, "running_lease_ttl_ms", "must be >= 3*heartbeat_interval_ms + failover_budget_ms")
	}
	return nil
}

func validatePolicyLimits(limits []Limit) error {
	const kind = KindPlatformPolicy
	if limits == nil {
		return invalid(kind, "limits", "must be present")
	}
	for i, l := range limits {
		field := fmt.Sprintf("limits[%d]", i)
		if err := checkNonEmpty(kind, field+".name", l.Name); err != nil {
			return err
		}
		if err := checkNonNeg(kind, field+".value", l.Value); err != nil {
			return err
		}
		if err := checkNonEmpty(kind, field+".unit", l.Unit); err != nil {
			return err
		}
		if l.SyncProposal != nil {
			sp := l.SyncProposal
			if err := checkNonNeg(kind, field+".sync_proposal.current_limit", sp.CurrentLimit); err != nil {
				return err
			}
			if err := checkNonNeg(kind, field+".sync_proposal.proposed_limit", sp.ProposedLimit); err != nil {
				return err
			}
			if err := checkURI(kind, field+".sync_proposal.source", sp.Source); err != nil {
				return err
			}
			if err := checkUTC(sp.ObservedAt); err != nil {
				return invalid(kind, field+".sync_proposal.observed_at", err.Error())
			}
		}
	}
	return nil
}

func (a *AdapterType) Validate() error {
	const kind = KindAdapterType
	if err := a.validateKind(kind); err != nil {
		return err
	}
	if !a.Name.Valid() {
		return invalid(kind, "name", fmt.Sprintf("invalid value %q", a.Name))
	}
	return checkMap(kind, "config_schema", a.ConfigSchema)
}

func (p *Pool) Validate() error {
	const kind = KindPool
	if err := p.validateKind(kind); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "name", p.Name); err != nil {
		return err
	}
	if p.Tiers == nil {
		return invalid(kind, "tiers", "must be present")
	}
	for i, t := range p.Tiers {
		field := fmt.Sprintf("tiers[%d]", i)
		if err := checkPos(kind, field+".tier", t.Tier); err != nil {
			return err
		}
		if !t.Placement.Valid() {
			return invalid(kind, field+".placement", fmt.Sprintf("invalid value %q", t.Placement))
		}
	}
	return nil
}

func (s *System) Validate() error {
	const kind = KindSystem
	if err := s.validateKind(kind); err != nil {
		return err
	}
	if err := s.validateShape(); err != nil {
		return err
	}
	if err := s.validateGovernance(); err != nil {
		return err
	}
	return s.validateOverrides()
}

func (s *System) validateShape() error {
	const kind = KindSystem
	if err := checkRef(kind, "adapter_type_id", s.AdapterTypeID, KindAdapterType); err != nil {
		return err
	}
	if err := checkRef(kind, "pool_id", s.PoolID, KindPool); err != nil {
		return err
	}
	if err := checkPos(kind, "tier", s.Tier); err != nil {
		return err
	}
	if err := checkResources(kind, "resources", s.Resources); err != nil {
		return err
	}
	for field, items := range map[string][]string{
		"supported_isolation": s.SupportedIsolation,
		"capabilities":        s.Capabilities,
		"labels":              s.Labels,
	} {
		if err := checkStrings(kind, field, items); err != nil {
			return err
		}
	}
	if err := checkEnums(kind, "handoff_modes", s.HandoffModes, HandoffMode.Valid); err != nil {
		return err
	}
	return validateToolchainCapabilities(kind, "toolchain_capabilities", s.ToolchainCapabilities)
}

func (s *System) validateGovernance() error {
	const kind = KindSystem
	if err := checkNonEmpty(kind, "trust_policy", s.TrustPolicy); err != nil {
		return err
	}
	if err := checkOptRef(kind, "rate_card_ref", s.RateCardRef, KindRateCard); err != nil {
		return err
	}
	if err := checkOptRef(kind, "budget_ref", s.BudgetRef, KindBudget); err != nil {
		return err
	}
	if err := checkOptRef(kind, "secret_ref", s.SecretRef, KindSecretRef); err != nil {
		return err
	}
	if err := checkPos(kind, "max_concurrency", s.MaxConcurrency); err != nil {
		return err
	}
	if !s.Status.Valid() {
		return invalid(kind, "status", fmt.Sprintf("invalid value %q", s.Status))
	}
	return nil
}

func (s *System) validateOverrides() error {
	const kind = KindSystem
	if s.LeaseTTLOverrideMs != nil {
		if err := checkPos(kind, "lease_ttl_override_ms", *s.LeaseTTLOverrideMs); err != nil {
			return err
		}
	}
	for _, opt := range []struct {
		name string
		v    *int64
	}{
		{"max_burst_starts_per_minute", s.MaxBurstStartsPerMinute},
		{"burst_hold_sec", s.BurstHoldSec},
		{"burst_cooldown_sec", s.BurstCooldownSec},
	} {
		if opt.v != nil {
			if err := checkNonNeg(kind, opt.name, *opt.v); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Registration) Validate() error {
	const kind = KindRegistration
	if err := r.validateKind(kind); err != nil {
		return err
	}
	if !r.Status.Valid() {
		return invalid(kind, "status", fmt.Sprintf("invalid value %q", r.Status))
	}
	if err := checkResources(kind, "resources", r.Resources); err != nil {
		return err
	}
	if err := checkStrings(kind, "capabilities", r.Capabilities); err != nil {
		return err
	}
	return checkOptRef(kind, "system_id", r.SystemID, KindSystem)
}

func (p *ExecutionProfile) Validate() error {
	const kind = KindExecutionProfile
	if err := p.validateKind(kind); err != nil {
		return err
	}
	if err := checkStrings(kind, "preferred_isolation_order", p.PreferredIsolationOrder); err != nil {
		return err
	}
	if p.SpecsByIsolation == nil {
		return invalid(kind, "specs_by_isolation", "must be present")
	}
	for k, spec := range p.SpecsByIsolation {
		if spec == nil {
			return invalid(kind, "specs_by_isolation."+k, "must be an object")
		}
	}
	if err := checkResources(kind, "default_resources", p.DefaultResources); err != nil {
		return err
	}
	if err := checkPos(kind, "timeout_sec", p.TimeoutSec); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "cache_policy", p.CachePolicy); err != nil {
		return err
	}
	return checkIDSlice(kind, "allowed_secret_refs", p.AllowedSecretRefs, KindSecretRef)
}

func (c *CacheStore) Validate() error {
	const kind = KindCacheStore
	if err := c.validateKind(kind); err != nil {
		return err
	}
	if err := checkURI(kind, "endpoint", c.Endpoint); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "bucket", c.Bucket); err != nil {
		return err
	}
	if err := checkRef(kind, "secret_ref", c.SecretRef, KindSecretRef); err != nil {
		return err
	}
	if err := checkPos(kind, "presign_ttl_sec", c.PresignTTLSec); err != nil {
		return err
	}
	if err := checkPos(kind, "part_size_bytes", c.PartSizeBytes); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "namespace_policy.trusted", c.NamespacePolicy.Trusted); err != nil {
		return err
	}
	return checkNonEmpty(kind, "namespace_policy.untrusted", c.NamespacePolicy.Untrusted)
}

func (s *SecretRef) Validate() error {
	const kind = KindSecretRef
	if err := s.validateKind(kind); err != nil {
		return err
	}
	if !s.Provider.Valid() {
		return invalid(kind, "provider", fmt.Sprintf("invalid value %q", s.Provider))
	}
	if err := checkNonEmpty(kind, "external_uri", s.ExternalURI); err != nil {
		return err
	}
	if err := checkPos(kind, "rotation_version", s.RotationVersion); err != nil {
		return err
	}
	return checkStrings(kind, "allowed_bindings", s.AllowedBindings)
}

func (s *Source) Validate() error {
	const kind = KindSource
	if err := s.validateKind(kind); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "trust_tier", s.TrustTier); err != nil {
		return err
	}
	if err := checkRef(kind, "secret_ref", s.SecretRef, KindSecretRef); err != nil {
		return err
	}
	if err := checkNonNeg(kind, "cron_priority_cap", s.CronPriorityCap); err != nil {
		return err
	}
	if s.LabelMapping == nil {
		return invalid(kind, "label_mapping", "must be present")
	}
	for k, v := range s.LabelMapping {
		if v == "" {
			return invalid(kind, "label_mapping."+k, "must not be empty")
		}
	}
	return nil
}

func validateRuleWeights(kind EntityKind, weights map[string]float64) error {
	canonical := map[string]bool{
		"fit": true, "load": true, "pressure": true,
		"latency": true, "health": true, "cost": true,
	}
	return validateCanonicalFloatMap(kind, "weights", weights, canonical, false)
}

func validateRulePsiThresholds(kind EntityKind, thresholds map[string]float64) error {
	canonical := map[string]bool{
		"cpu_avg10_micro_pct": true, "memory_avg10_micro_pct": true,
		"io_avg10_micro_pct": true, "max_age_ms": true,
	}
	return validateCanonicalFloatMap(kind, "psi_thresholds", thresholds, canonical, true)
}

func validateCanonicalFloatMap(kind EntityKind, field string, values map[string]float64, canonical map[string]bool, integer bool) error {
	if values == nil {
		return invalid(kind, field, "must be present")
	}
	for k, v := range values {
		if !canonical[k] {
			return invalid(kind, field+"."+k, "unknown canonical key")
		}
		if err := checkNonNegFloat(kind, field+"."+k, v); err != nil {
			return err
		}
		if integer && math.Trunc(v) != v {
			return invalid(kind, field+"."+k, "must be an integer micro-unit")
		}
	}
	return nil
}

func (r *Rule) Validate() error {
	const kind = KindRule
	if err := r.validateKind(kind); err != nil {
		return err
	}
	if err := checkMap(kind, "when", r.When); err != nil {
		return err
	}
	if err := checkMap(kind, "then", r.Then); err != nil {
		return err
	}
	if err := checkRef(kind, "pool_id", r.PoolID, KindPool); err != nil {
		return err
	}
	if err := checkRef(kind, "apply_profile", r.ApplyProfile, KindExecutionProfile); err != nil {
		return err
	}
	if err := checkStrings(kind, "allowed_isolation", r.AllowedIsolation); err != nil {
		return err
	}
	if err := validateRuleWeights(kind, r.Weights); err != nil {
		return err
	}
	if err := validateRulePsiThresholds(kind, r.PsiThresholds); err != nil {
		return err
	}
	if err := checkNonNegFloat(kind, "tier_hysteresis", r.TierHysteresis); err != nil {
		return err
	}
	return checkOptRef(kind, "burst_budget_ref", r.BurstBudgetRef, KindBudget)
}

// ValidateJobImpact validates impact as execution input when it is read back
// across a service boundary. The entity validators keep their field context;
// this wrapper uses the canonical Job impact context.
func ValidateJobImpact(impact *JobImpact) error {
	return validateJobImpact(KindJob, "impact", impact)
}

func validateJobImpact(kind EntityKind, field string, impact *JobImpact) error {
	if impact == nil {
		return nil
	}
	if err := validateJobImpactScalars(kind, field, impact); err != nil {
		return err
	}
	if err := validateJobImpactDigests(kind, field, impact); err != nil {
		return err
	}
	if err := validateImpactSourceEvent(kind, field+".source_event", impact.SourceEvent); err != nil {
		return err
	}
	if err := validateToolchainRequirements(kind, field+".toolchain_requirements", impact.ToolchainRequirements); err != nil {
		return err
	}
	if err := validateSecondaryCheckouts(kind, field+".secondary_checkouts", impact.SecondaryCheckouts); err != nil {
		return err
	}
	return validateImpactDependencyClosure(kind, field+".dependency_closure", impact.DependencyClosure)
}

func validateJobImpactScalars(kind EntityKind, field string, impact *JobImpact) error {
	for _, item := range []struct {
		name  string
		value string
	}{
		{"workload_id", impact.WorkloadID},
		{"workload_version", impact.WorkloadVersion},
		{"repo", impact.Repo},
		{"command", impact.Command},
		{"platform", impact.Platform},
	} {
		if err := checkNonEmpty(kind, field+"."+item.name, item.value); err != nil {
			return err
		}
	}
	parts := strings.Split(impact.Repo, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return invalid(kind, field+".repo", "must use owner/repo")
	}
	if impact.RepositoryID < 0 || impact.RepositoryID > 9007199254740991 {
		return invalid(kind, field+".repository_id", "must be a positive JSON-safe integer when present")
	}
	if impact.FreshnessRef != "" && !ValidExecutionFreshnessRef(impact.FreshnessRef) {
		return invalid(kind, field+".freshness_ref", "must be a conservative exact refs/heads, refs/tags, refs/pull/<number>/merge or refs/heads/gh-readonly-queue git ref")
	}
	if err := checkNonNeg(kind, field+".scan_freshness_sec", impact.ScanFreshnessSec); err != nil {
		return err
	}
	if err := validateJobImpactOptionalBounds(kind, field, impact); err != nil {
		return err
	}
	if err := checkUTC(impact.ScannedAt); err != nil {
		return invalid(kind, field+".scanned_at", err.Error())
	}
	return nil
}

func validateJobImpactOptionalBounds(kind EntityKind, field string, impact *JobImpact) error {
	if impact.ExecutionTimeoutSec != nil {
		if *impact.ExecutionTimeoutSec <= 0 {
			return invalid(kind, field+".execution_timeout_sec", "must be positive")
		}
		if *impact.ExecutionTimeoutSec > math.MaxInt64/int64(time.Second) {
			return invalid(kind, field+".execution_timeout_sec", "exceeds the monotonic timer range")
		}
	}
	if impact.CheckoutFetchDepth != nil && *impact.CheckoutFetchDepth < 0 {
		return invalid(kind, field+".checkout_fetch_depth", "must be zero or positive")
	}
	return nil
}

func validateJobImpactDigests(kind EntityKind, field string, impact *JobImpact) error {
	if !validGitSHA(impact.HeadSHA) {
		return invalid(kind, field+".head_sha", "must be a lowercase 40-character hex SHA")
	}
	if impact.CurrentHeadSHA != "" && !validGitSHA(impact.CurrentHeadSHA) {
		return invalid(kind, field+".current_head_sha", "must be a lowercase 40-character hex SHA")
	}
	if !validGitSHA(impact.TreeSHA) {
		return invalid(kind, field+".tree_sha", "must be a lowercase 40-character hex SHA")
	}
	if !validSHA256Digest(impact.LockfileDigest) {
		return invalid(kind, field+".lockfile_digest", "must use sha256:<64 lowercase hex>")
	}
	if !validSHA256Digest(impact.PolicyDigest) {
		return invalid(kind, field+".policy_digest", "must use sha256:<64 lowercase hex>")
	}
	return nil
}

func validateImpactSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source == nil {
		return nil
	}
	if err := validateImpactSourceEventShape(kind, field, source); err != nil {
		return err
	}
	if err := validateImpactSourceEventSemantics(kind, field, source); err != nil {
		return err
	}
	return validateImpactSourceEventClassification(kind, field, source)
}

func validateImpactSourceEventShape(kind EntityKind, field string, source *ImpactSourceEvent) error {
	for _, item := range []struct {
		name  string
		value string
		max   int
	}{
		{"event_type", source.EventType, 32},
		{"ref", source.Ref, 256},
		{"workflow_path", source.WorkflowPath, 256},
		{"workflow_job_id", source.WorkflowJobID, 128},
		{"execution_semantics", source.ExecutionSemantics, 64},
		{"selector_state", source.SelectorState, 64},
		{"classification_mode", source.ClassificationMode, 128},
	} {
		if !validExactImpactString(item.value, item.max) {
			return invalid(kind, field+"."+item.name, "must be exact non-empty bounded contract text")
		}
	}
	if !validImpactWorkflowPath(source.WorkflowPath) {
		return invalid(kind, field+".workflow_path", "must be an exact .github/workflows YAML path")
	}
	if !validGitSHA(source.WorkflowBlobSHA) {
		return invalid(kind, field+".workflow_blob_sha", "must be a lowercase 40-character hex SHA")
	}
	if len(source.TriggerEvents) == 0 {
		return invalid(kind, field+".trigger_events", "must be present and non-empty")
	}
	seenTriggers := map[string]bool{}
	for i, event := range source.TriggerEvents {
		if !validExactImpactString(event, 64) || seenTriggers[event] {
			return invalid(kind, fmt.Sprintf("%s.trigger_events[%d]", field, i), "must be exact, bounded and unique")
		}
		seenTriggers[event] = true
	}
	if source.FindingCodes == nil {
		return invalid(kind, field+".finding_codes", "must be present (array, possibly empty)")
	}
	for i, code := range source.FindingCodes {
		if !validExactImpactString(code, 128) {
			return invalid(kind, fmt.Sprintf("%s.finding_codes[%d]", field, i), "must be exact bounded contract text")
		}
	}
	if err := validateImpactWorkflowSelectors(kind, field+".selectors", source.Selectors); err != nil {
		return err
	}
	if err := validateImpactWorkflowConcurrency(kind, field+".concurrency", source.Concurrency); err != nil {
		return err
	}
	return validateImpactCapabilitiesShape(kind, field+".capabilities", source.Capabilities)
}

func validateImpactWorkflowConcurrency(kind EntityKind, field string, concurrency *ImpactWorkflowConcurrency) error {
	if concurrency == nil {
		return nil
	}
	if !validWorkflowConcurrencyGroup(concurrency.Group) {
		return invalid(kind, field+".group", "must be exact printable ASCII bounded concurrency group text")
	}
	return nil
}

func validWorkflowConcurrencyGroup(value string) bool {
	if value == "" || len(value) > 256 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func validateImpactWorkflowSelectors(kind EntityKind, field string, selectors []ImpactWorkflowSelector) error {
	if selectors == nil {
		return invalid(kind, field, "must be present (array, exactly one static selector)")
	}
	if len(selectors) != 1 {
		return invalid(kind, field, "must contain exactly one static selector for direct local admission")
	}
	selector := selectors[0]
	if selector.Group != nil && !validExactImpactString(*selector.Group, 128) {
		return invalid(kind, field+"[0].group", "must be exact bounded contract text or null")
	}
	if len(selector.Labels) == 0 {
		return invalid(kind, field+"[0].labels", "must be present and non-empty")
	}
	return validateImpactStringSet(kind, field+"[0].labels", selector.Labels)
}

func impactSourceEventRequiredSemantics(kind EntityKind, field string, source *ImpactSourceEvent) (string, error) {
	switch source.EventType {
	case "push":
		return "EXACT_SOURCE_EVENT", validateImpactPushSourceEvent(kind, field, source)
	case "pull_request":
		return "CANDIDATE_MERGE_EVENT", validateImpactPullRequestSourceEvent(kind, field, source)
	case "merge_group":
		return "EXACT_SOURCE_EVENT", validateImpactMergeGroupSourceEvent(kind, field, source)
	default:
		return "", invalid(kind, field+".event_type", "must be push, pull_request or merge_group")
	}
}

func validateImpactPushSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber != 0 {
		return invalid(kind, field+".pull_number", "must be absent or zero for push")
	}
	if !ValidFreshnessRef(source.Ref) {
		return invalid(kind, field+".ref", "must be a conservative exact refs/heads or refs/tags git ref for push")
	}
	return nil
}

func validateImpactPullRequestSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber < 1 {
		return invalid(kind, field+".pull_number", "must be positive for pull_request")
	}
	if strings.HasPrefix(source.Ref, "refs/") || !ValidFreshnessRef("refs/heads/"+source.Ref) {
		return invalid(kind, field+".ref", "must be exact branch-name provenance for pull_request")
	}
	return nil
}

func validateImpactMergeGroupSourceEvent(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.PullNumber != 0 {
		return invalid(kind, field+".pull_number", "must be absent or zero for merge_group")
	}
	if !ValidMergeGroupRef(source.Ref) {
		return invalid(kind, field+".ref", "must be an exact GitHub merge-queue ref for merge_group")
	}
	return nil
}

func validateImpactSourceEventSemantics(kind EntityKind, field string, source *ImpactSourceEvent) error {
	requiredSemantics, err := impactSourceEventRequiredSemantics(kind, field, source)
	if err != nil {
		return err
	}
	if !impactSourceEventTriggerPresent(source.TriggerEvents, source.EventType) {
		return invalid(kind, field+".trigger_events", "must contain the concrete source event")
	}
	if source.ExecutionSemantics != requiredSemantics {
		return invalid(kind, field+".execution_semantics", "does not match the concrete source-event execution semantics")
	}
	if source.SelectorState != "STATIC" {
		return invalid(kind, field+".selector_state", "must be STATIC for direct local admission")
	}
	for _, code := range source.FindingCodes {
		if code != "GITHUB_HOSTED" && code != "MISSING_SCALE_SET_GROUP" {
			return invalid(kind, field+".finding_codes", "must contain only informational original-lane markers for artifact/cache-free local admission")
		}
	}
	return validateImpactCapabilitiesClean(kind, field+".capabilities", source.Capabilities)
}

func validateImpactCapabilitiesShape(kind EntityKind, field string, capabilities *ImpactWorkflowCapabilities) error {
	if capabilities == nil {
		return invalid(kind, field, "must be present for exact workflow capability classification")
	}
	if capabilities.WritePermissions == nil {
		return invalid(kind, field+".write_permissions", "must be present (array, possibly empty)")
	}
	if err := validateImpactStringSet(kind, field+".write_permissions", capabilities.WritePermissions); err != nil {
		return err
	}
	switch capabilities.PermissionResolution {
	case "JOB_EXPLICIT", "WORKFLOW_EXPLICIT", "UNKNOWN_REPOSITORY_DEFAULT", "INVALID_EXPLICIT_PERMISSIONS":
	default:
		return invalid(kind, field+".permission_resolution", "must be exact ci-runners permission resolution evidence")
	}
	if capabilities.PermissionScopeUnknown != (capabilities.PermissionResolution == "UNKNOWN_REPOSITORY_DEFAULT" || capabilities.PermissionResolution == "INVALID_EXPLICIT_PERMISSIONS") {
		return invalid(kind, field+".permission_scope_unknown", "must exactly match permission_resolution")
	}
	if capabilities.SecretReferences == nil {
		return invalid(kind, field+".secret_references", "must be present (array, possibly empty)")
	}
	if err := validateImpactStringSet(kind, field+".secret_references", capabilities.SecretReferences); err != nil {
		return err
	}
	if capabilities.ActionsArtifactStepCount < 0 || capabilities.ActionsArtifactStepCount > 1024 {
		return invalid(kind, field+".actions_artifact_step_count", "must be between 0 and 1024")
	}
	if capabilities.ActionsArtifactDependency != (capabilities.ActionsArtifactStepCount != 0) {
		return invalid(kind, field+".actions_artifact_dependency", "must exactly match whether artifact step count is non-zero")
	}
	return nil
}

func validateImpactStringSet(kind EntityKind, field string, values []string) error {
	seen := map[string]bool{}
	for i, value := range values {
		if !validExactImpactString(value, 128) || seen[value] {
			return invalid(kind, fmt.Sprintf("%s[%d]", field, i), "must be exact, bounded and unique")
		}
		seen[value] = true
	}
	return nil
}

func validateImpactCapabilitiesClean(kind EntityKind, field string, capabilities *ImpactWorkflowCapabilities) error {
	if len(capabilities.WritePermissions) != 0 {
		return invalid(kind, field+".write_permissions", "must be empty for artifact/cache-free local admission")
	}
	if capabilities.PermissionScopeUnknown {
		return invalid(kind, field+".permission_scope_unknown", "must be false because unknown repository default token scope is not read-only proof")
	}
	if capabilities.Environment {
		return invalid(kind, field+".environment", "must be false for artifact/cache-free local admission")
	}
	if len(capabilities.SecretReferences) != 0 || capabilities.SecretsInherit {
		return invalid(kind, field+".secret_references", "must be empty without inherited secrets for artifact/cache-free local admission")
	}
	if capabilities.DeployOrHostControlLanguage || capabilities.SudoOrDockerLanguage {
		return invalid(kind, field+".deploy_or_host_control_language", "must not contain deploy, host-control, sudo or docker language for artifact/cache-free local admission")
	}
	if capabilities.ActionsArtifactDependency || capabilities.ActionsArtifactStepCount != 0 {
		return invalid(kind, field+".actions_artifact_dependency", "must be false with zero artifact steps for artifact/cache-free local admission")
	}
	if capabilities.ProvenanceAttestation {
		return invalid(kind, field+".provenance_attestation", "must be false for artifact/cache-free local admission")
	}
	return nil
}

func validateImpactSourceEventClassification(kind EntityKind, field string, source *ImpactSourceEvent) error {
	if source.ClassificationMode != ImpactWorkflowClassificationMode {
		return invalid(kind, field+".classification_mode", "must be READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION")
	}
	if source.ClassificationSchemaVersion != ImpactWorkflowClassificationSchemaVersion {
		return invalid(kind, field+".classification_schema_version", "must be 1")
	}
	if err := checkUTC(source.ClassificationObservedAt); err != nil {
		return invalid(kind, field+".classification_observed_at", err.Error())
	}
	return nil
}

func validExactImpactString(value string, maxLength int) bool {
	if value == "" || len(value) > maxLength || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

// ValidImpactWorkflowPath reports whether path is the canonical relative
// GitHub Actions workflow path accepted in impact/source-event evidence.
func ValidImpactWorkflowPath(path string) bool {
	return validImpactWorkflowPath(path)
}

func validImpactWorkflowPath(path string) bool {
	if !strings.HasPrefix(path, ".github/workflows/") {
		return false
	}
	name := strings.TrimPrefix(path, ".github/workflows/")
	if name == "" || strings.Contains(name, "/") {
		return false
	}
	return strings.HasSuffix(name, ".yml") || strings.HasSuffix(name, ".yaml")
}

func impactSourceEventTriggerPresent(events []string, sourceEvent string) bool {
	for _, event := range events {
		if event == sourceEvent {
			return true
		}
	}
	return false
}

func validateSecondaryCheckouts(kind EntityKind, field string, checkouts []ImpactSecondaryCheckout) error {
	seenPaths := map[string]bool{}
	for index, checkout := range checkouts {
		itemField := fmt.Sprintf("%s[%d]", field, index)
		parts := strings.Split(checkout.Repository, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return invalid(kind, itemField+".repository", "must use owner/repo")
		}
		if checkout.RepositoryID <= 0 || checkout.RepositoryID > 9007199254740991 {
			return invalid(kind, itemField+".repository_id", "must be a positive JSON-safe integer")
		}
		if !validGitSHA(checkout.HeadSHA) {
			return invalid(kind, itemField+".head_sha", "must be a lowercase 40-character hex SHA")
		}
		if !validGitSHA(checkout.TreeSHA) {
			return invalid(kind, itemField+".tree_sha", "must be a lowercase 40-character hex SHA")
		}
		if !ValidSecondaryCheckoutPath(checkout.Path) {
			return invalid(kind, itemField+".path", "must be an exact safe checkout-relative path")
		}
		if checkout.FetchDepth < 0 {
			return invalid(kind, itemField+".fetch_depth", "must be zero or positive")
		}
		if seenPaths[checkout.Path] {
			return invalid(kind, itemField+".path", "duplicates another secondary checkout path")
		}
		seenPaths[checkout.Path] = true
	}
	return nil
}

func ValidSecondaryCheckoutPath(path string) bool {
	if path == "" || len(path) > 256 || strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if !validSecondaryCheckoutSegment(segment) {
			return false
		}
	}
	return true
}

func validSecondaryCheckoutSegment(segment string) bool {
	if segment == "" || segment == "." || segment == ".." || strings.EqualFold(segment, ".git") {
		return false
	}
	for _, char := range segment {
		if (char < 'A' || char > 'Z') && (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '_' && char != '-' && char != '.' {
			return false
		}
	}
	return true
}

func validateImpactDependencyClosure(kind EntityKind, field string, closure []ImpactDependency) error {
	if closure == nil {
		return invalid(kind, field, "must be present (array, possibly empty)")
	}
	seen := map[string]struct{}{}
	for i, dep := range closure {
		depField := fmt.Sprintf("%s[%d]", field, i)
		if err := checkNonEmpty(kind, depField+".name", dep.Name); err != nil {
			return err
		}
		if !validSHA256Digest(dep.Digest) {
			return invalid(kind, depField+".digest", "must use sha256:<64 lowercase hex>")
		}
		if _, ok := seen[dep.Name]; ok {
			return invalid(kind, depField+".name", "must be unique within dependency_closure")
		}
		seen[dep.Name] = struct{}{}
	}
	return nil
}

func validateTraceImpact(kind EntityKind, field string, impact *TraceImpact) error {
	if impact == nil {
		return nil
	}
	if !validSHA256Digest(impact.IdentitySHA256) {
		return invalid(kind, field+".identity_sha256", "must use sha256:<64 lowercase hex>")
	}
	if err := validateJobImpact(kind, field+".inputs", &impact.Inputs); err != nil {
		return err
	}
	if !impact.ReuseDecision.Valid() {
		return invalid(kind, field+".reuse_decision", fmt.Sprintf("invalid value %q", impact.ReuseDecision))
	}
	if err := checkOptRef(kind, field+".reused_job_id", impact.ReusedJobID, KindJob); err != nil {
		return err
	}
	if impact.SupersededJobIDs == nil {
		return invalid(kind, field+".superseded_job_ids", "must be present (array, possibly empty)")
	}
	for i, id := range impact.SupersededJobIDs {
		if err := checkRef(kind, fmt.Sprintf("%s.superseded_job_ids[%d]", field, i), id, KindJob); err != nil {
			return err
		}
	}
	if err := checkNonEmpty(kind, field+".reason", impact.Reason); err != nil {
		return err
	}
	return validateTraceImpactConsistency(kind, field, impact)
}

func validateTraceImpactConsistency(kind EntityKind, field string, impact *TraceImpact) error {
	switch impact.ReuseDecision {
	case ImpactReuseDropQueued:
		if impact.ReusedJobID == nil || len(impact.SupersededJobIDs) != 0 {
			return invalid(kind, field, "drop_if_queued requires reused_job_id and no superseded_job_ids")
		}
	case ImpactReuseSupersede:
		if impact.ReusedJobID != nil || len(impact.SupersededJobIDs) == 0 {
			return invalid(kind, field, "supersede_queued requires superseded_job_ids and no reused_job_id")
		}
	case ImpactReuseNone:
		if impact.ReusedJobID != nil || len(impact.SupersededJobIDs) != 0 {
			return invalid(kind, field, "none requires no reused or superseded job ids")
		}
	}
	return nil
}

func (j *Job) Validate() error {
	const kind = KindJob
	if err := j.validateKind(kind); err != nil {
		return err
	}
	if err := j.validateRefs(); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "trust_tier", j.TrustTier); err != nil {
		return err
	}
	if !j.HandoffMode.Valid() {
		return invalid(kind, "handoff_mode", fmt.Sprintf("invalid value %q", j.HandoffMode))
	}
	if err := checkPos(kind, "estimated_units", j.EstimatedUnits); err != nil {
		return err
	}
	if j.ResourcesOverride != nil {
		if err := checkResources(kind, "resources_override", *j.ResourcesOverride); err != nil {
			return err
		}
	}
	if err := checkNonEmpty(kind, "idempotency_key", j.IdempotencyKey); err != nil {
		return err
	}
	if err := validateJobImpact(kind, "impact", j.Impact); err != nil {
		return err
	}
	if !j.State.Valid() {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", j.State))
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
	return validateTraceImpact(kind, "impact", t.Impact)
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
	return checkStrings(kind, "event_types", w.EventTypes)
}

func (e *Event) Validate() error {
	const kind = KindEvent
	if err := e.validateKind(kind); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, "type", e.Type); err != nil {
		return err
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

func (r *BudgetReservation) Validate() error {
	const kind = KindBudget
	if err := checkNonEmpty(kind, "id", r.ID); err != nil {
		return err
	}
	if err := checkRef(kind, "budget_id", r.BudgetID, KindBudget); err != nil {
		return err
	}
	if r.JobID != "" {
		if err := checkRef(kind, "job_id", r.JobID, KindJob); err != nil {
			return err
		}
	}
	if r.EstimatedUnits < 1 {
		return invalid(kind, "estimated_units", "must be > 0")
	}
	if r.ActualUnits != nil && *r.ActualUnits < 0 {
		return invalid(kind, "actual_units", "must be >= 0")
	}
	if err := checkPos(kind, "expires_at_ms", r.ExpiresAtMs); err != nil {
		return err
	}
	if !r.State.Valid() {
		return invalid(kind, "state", fmt.Sprintf("invalid value %q", r.State))
	}
	return nil
}
