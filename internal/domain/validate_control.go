package domain

import (
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

// Validate mirrors platform-policy.schema.json including the policy invariant
// running_lease_ttl_ms >= 3*heartbeat + failover and
// accept_ttl_ms >= failover + heartbeat (overflow-safe comparisons).
func (p *PlatformPolicy) Validate() error {
	const kind = KindPlatformPolicy
	if err := firstErr(p.validateKind(kind), checkPos(kind, "heartbeat_interval_ms", p.HeartbeatIntervalMs), checkPos(kind, "accept_ttl_ms", p.AcceptTTLMs), checkPos(kind, "running_lease_ttl_ms", p.RunningLeaseTTLMs), checkPos(kind, "reaper_interval_ms", p.ReaperIntervalMs), checkPos(kind, "self_fence_margin_ms", p.SelfFenceMarginMs), checkPos(kind, "offline_log_buffer_bytes", p.OfflineLogBufferBytes), checkPos(kind, "node_jwt_max_ttl_sec", p.NodeJWTMaxTTLSec), checkPos(kind, "runner_image_max_age_days", p.RunnerImageMaxAgeDays), checkNonNeg(kind, "failover_budget_ms", p.FailoverBudgetMs), checkNonNeg(kind, "max_burst_starts_per_minute", p.MaxBurstStartsPerMinute), checkNonNeg(kind, "burst_hold_sec", p.BurstHoldSec), checkNonNeg(kind, "burst_cooldown_sec", p.BurstCooldownSec), p.validateLeaseTiming(), validatePolicyLimits(p.Limits)); err != nil {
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
	return firstErr(checkEnum(kind, "dispatch_mode", p.DispatchMode, p.DispatchMode.Valid()), checkEnum(kind, "dedupe_policy", p.DedupePolicy, p.DedupePolicy.Valid()))
}

func (p *PlatformPolicy) validateLeaseTiming() error {
	const kind = KindPlatformPolicy
	if p.AcceptTTLMs < p.FailoverBudgetMs || p.AcceptTTLMs-p.FailoverBudgetMs < p.HeartbeatIntervalMs {
		return invalid(kind, "accept_ttl_ms", "must be >= failover_budget_ms + heartbeat_interval_ms")
	}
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
		if err := firstErr(checkNonEmpty(kind, field+".name", l.Name), checkNonNeg(kind, field+".value", l.Value), checkNonEmpty(kind, field+".unit", l.Unit)); err != nil {
			return err
		}
		if sp := l.SyncProposal; sp != nil {
			if err := firstErr(checkNonNeg(kind, field+".sync_proposal.current_limit", sp.CurrentLimit), checkNonNeg(kind, field+".sync_proposal.proposed_limit", sp.ProposedLimit), checkURI(kind, field+".sync_proposal.source", sp.Source), checkUTCField(kind, field+".sync_proposal.observed_at", sp.ObservedAt)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *AdapterType) Validate() error {
	const kind = KindAdapterType
	return firstErr(a.validateKind(kind), checkEnum(kind, "name", a.Name, a.Name.Valid()), checkMap(kind, "config_schema", a.ConfigSchema))
}

func (p *Pool) Validate() error {
	const kind = KindPool
	if err := firstErr(p.validateKind(kind), checkNonEmpty(kind, "name", p.Name)); err != nil {
		return err
	}
	if p.Tiers == nil {
		return invalid(kind, "tiers", "must be present")
	}
	for i, t := range p.Tiers {
		field := fmt.Sprintf("tiers[%d]", i)
		if err := firstErr(checkPos(kind, field+".tier", t.Tier), checkEnum(kind, field+".placement", t.Placement, t.Placement.Valid())); err != nil {
			return err
		}
	}
	return checkOptRef(kind, "cache_store_id", p.CacheStoreID, KindCacheStore)
}

func (s *System) Validate() error {
	return firstErr(s.validateKind(KindSystem), s.validateShape(), s.validateGovernance(), s.validateOverrides())
}

func (s *System) validateShape() error {
	const kind = KindSystem
	return firstErr(checkRef(kind, "adapter_type_id", s.AdapterTypeID, KindAdapterType), checkRef(kind, "pool_id", s.PoolID, KindPool), checkPos(kind, "tier", s.Tier), checkResources(kind, "resources", s.Resources), checkStrings(kind, "supported_isolation", s.SupportedIsolation), checkStrings(kind, "capabilities", s.Capabilities), checkStrings(kind, "labels", s.Labels), checkEnums(kind, "handoff_modes", s.HandoffModes, HandoffMode.Valid), validateToolchainCapabilities(kind, "toolchain_capabilities", s.ToolchainCapabilities))
}

func (s *System) validateGovernance() error {
	const kind = KindSystem
	return firstErr(checkNonEmpty(kind, "trust_policy", s.TrustPolicy), checkOptRef(kind, "rate_card_ref", s.RateCardRef, KindRateCard), checkOptRef(kind, "budget_ref", s.BudgetRef, KindBudget), checkOptRef(kind, "secret_ref", s.SecretRef, KindSecretRef), checkPos(kind, "max_concurrency", s.MaxConcurrency), checkEnum(kind, "status", s.Status, s.Status.Valid()))
}

func (s *System) validateOverrides() error {
	const kind = KindSystem
	if s.LeaseTTLOverrideMs != nil {
		if err := checkPos(kind, "lease_ttl_override_ms", *s.LeaseTTLOverrideMs); err != nil {
			return err
		}
	}
	for name, v := range map[string]*int64{"max_burst_starts_per_minute": s.MaxBurstStartsPerMinute, "burst_hold_sec": s.BurstHoldSec, "burst_cooldown_sec": s.BurstCooldownSec} {
		if v != nil {
			if err := checkNonNeg(kind, name, *v); err != nil {
				return err
			}
		}
	}
	if s.MaintenanceReason != nil {
		if strings.TrimSpace(*s.MaintenanceReason) == "" {
			return invalid(kind, "maintenance_reason", "must not be empty")
		}
		if utf8.RuneCountInString(*s.MaintenanceReason) > 512 {
			return invalid(kind, "maintenance_reason", "must be at most 512 characters")
		}
	}
	if s.DrainDeadlineAt != nil {
		return checkUTCField(kind, "drain_deadline_at", *s.DrainDeadlineAt)
	}
	return nil
}

func (r *Registration) Validate() error {
	const kind = KindRegistration
	if err := firstErr(r.validateKind(kind), checkEnum(kind, "status", r.Status, r.Status.Valid()), checkResources(kind, "resources", r.Resources), checkStrings(kind, "capabilities", r.Capabilities)); err != nil {
		return err
	}
	if r.EnrollingSubject != "" && strings.TrimSpace(r.EnrollingSubject) == "" {
		return invalid(kind, "enrolling_subject", "must not be blank")
	}
	return checkOptRef(kind, "system_id", r.SystemID, KindSystem)
}

// ServiceReadinessProbe configures a loopback TCP readiness probe for a sidecar.
type ServiceReadinessProbe struct {
	Port           int   `json:"port"`
	InitialDelayMs int64 `json:"initial_delay_ms,omitempty"`
	IntervalMs     int64 `json:"interval_ms,omitempty"`
	TimeoutMs      int64 `json:"timeout_ms,omitempty"`
}

// ServiceTemplate defines an operator-approved, digest-pinned sidecar container.
type ServiceTemplate struct {
	Image     string                 `json:"image"`
	Env       map[string]string      `json:"env,omitempty"`
	Ports     []int                  `json:"ports"`
	Readiness *ServiceReadinessProbe `json:"readiness,omitempty"`
	Resources Resources              `json:"resources"`
	Cmd       []string               `json:"cmd,omitempty"`
	PidsLimit *int64                 `json:"pids_limit,omitempty"`
}

func (p *ExecutionProfile) Validate() error {
	const kind = KindExecutionProfile
	if err := firstErr(p.validateKind(kind), checkStrings(kind, "preferred_isolation_order", p.PreferredIsolationOrder)); err != nil {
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
	return firstErr(checkResources(kind, "default_resources", p.DefaultResources), checkPos(kind, "timeout_sec", p.TimeoutSec), checkNonEmpty(kind, "cache_policy", p.CachePolicy), checkOptRef(kind, "cache_store_id", p.CacheStoreID, KindCacheStore), checkIDSlice(kind, "allowed_secret_refs", p.AllowedSecretRefs, KindSecretRef), p.RetryPolicy.Validate(kind, "retry_policy"), validateServiceTemplates(kind, p.ServiceTemplates))
}

func validateServiceTemplates(kind EntityKind, templates map[string]ServiceTemplate) error {
	if len(templates) > 16 {
		return invalid(kind, "service_templates", "must define at most 16 templates")
	}
	for name, tpl := range templates {
		f := "service_templates." + name
		if !validServiceTemplateName(name) {
			return invalid(kind, f, "name must match ^[a-z0-9][a-z0-9._-]{0,62}$")
		}
		if imgName, dig, ok := strings.Cut(tpl.Image, "@"); !ok || imgName == "" || strings.ContainsAny(imgName, " \t\r\n@") || !validSHA256Digest(dig) {
			return invalid(kind, f+".image", "must be a digest-pinned OCI image reference (<name>@sha256:<64 lowercase hex>)")
		}
		if err := checkResources(kind, f+".resources", tpl.Resources); err != nil {
			return err
		}
		if len(tpl.Ports) == 0 || len(tpl.Ports) > 16 {
			return invalid(kind, f+".ports", "must declare between 1 and 16 loopback ports")
		}
		if err := validateServiceTemplateDetails(kind, f, tpl); err != nil {
			return err
		}
	}
	return nil
}

func validateServiceTemplateDetails(kind EntityKind, field string, tpl ServiceTemplate) error {
	ports := make(map[int]struct{}, len(tpl.Ports))
	for i, port := range tpl.Ports {
		if port < 1 || port > 65535 {
			return invalid(kind, fmt.Sprintf("%s.ports[%d]", field, i), fmt.Sprintf("port %d must be between 1 and 65535", port))
		}
		if _, dup := ports[port]; dup {
			return invalid(kind, fmt.Sprintf("%s.ports[%d]", field, i), fmt.Sprintf("duplicate port %d", port))
		}
		ports[port] = struct{}{}
	}
	if len(tpl.Env) > 64 {
		return invalid(kind, field+".env", "must define at most 64 environment entries")
	}
	for k := range tpl.Env {
		if !validServiceEnvKey(k) {
			return invalid(kind, field+".env."+k, "invalid environment variable name")
		}
	}
	if err := validateServiceReadiness(kind, field+".readiness", tpl.Readiness, ports); err != nil {
		return err
	}
	if len(tpl.Cmd) > 64 {
		return invalid(kind, field+".cmd", "must define at most 64 arguments")
	}
	for i, arg := range tpl.Cmd {
		if arg == "" {
			return invalid(kind, fmt.Sprintf("%s.cmd[%d]", field, i), "must not be empty")
		}
	}
	if tpl.PidsLimit != nil && *tpl.PidsLimit < 1 {
		return invalid(kind, field+".pids_limit", "must be >= 1")
	}
	return nil
}

func validateServiceReadiness(kind EntityKind, field string, r *ServiceReadinessProbe, ports map[int]struct{}) error {
	if r == nil {
		return nil
	}
	if _, ok := ports[r.Port]; r.Port < 1 || r.Port > 65535 || !ok {
		return invalid(kind, field+".port", fmt.Sprintf("port %d must be between 1 and 65535 and declared in template ports", r.Port))
	}
	if r.InitialDelayMs < 0 || r.InitialDelayMs > 300_000 {
		return invalid(kind, field+".initial_delay_ms", "must be between 0 and 300000")
	}
	if r.IntervalMs != 0 && (r.IntervalMs < 100 || r.IntervalMs > 60_000) {
		return invalid(kind, field+".interval_ms", "must be between 100 and 60000")
	}
	if r.TimeoutMs != 0 && (r.TimeoutMs < 100 || r.TimeoutMs > 300_000) {
		return invalid(kind, field+".timeout_ms", "must be between 100 and 300000")
	}
	return nil
}

func validServiceIdent(s string, maxLen int, first, rest func(byte) bool) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for i := range len(s) {
		if (i == 0 && !first(s[i])) || (i > 0 && !rest(s[i])) {
			return false
		}
	}
	return true
}
func validServiceTemplateName(name string) bool {
	alnum := func(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') }
	return validServiceIdent(name, 63, alnum, func(c byte) bool { return alnum(c) || c == '.' || c == '_' || c == '-' })
}
func validServiceEnvKey(key string) bool {
	alpha := func(c byte) bool { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' }
	return validServiceIdent(key, 128, alpha, func(c byte) bool { return alpha(c) || (c >= '0' && c <= '9') })
}
func (c *CacheStore) Validate() error {
	const kind = KindCacheStore
	return firstErr(c.validateKind(kind), checkURI(kind, "endpoint", c.Endpoint), checkNonEmpty(kind, "bucket", c.Bucket), checkRef(kind, "secret_ref", c.SecretRef, KindSecretRef), checkPos(kind, "presign_ttl_sec", c.PresignTTLSec), checkPos(kind, "part_size_bytes", c.PartSizeBytes), checkNonEmpty(kind, "namespace_policy.trusted", c.NamespacePolicy.Trusted), checkNonEmpty(kind, "namespace_policy.untrusted", c.NamespacePolicy.Untrusted))
}
func (s *SecretRef) Validate() error {
	const kind = KindSecretRef
	return firstErr(s.validateKind(kind), checkEnum(kind, "provider", s.Provider, s.Provider.Valid()), checkNonEmpty(kind, "external_uri", s.ExternalURI), checkPos(kind, "rotation_version", s.RotationVersion), checkStrings(kind, "allowed_bindings", s.AllowedBindings))
}
func (s *Source) Validate() error {
	const kind = KindSource
	if err := firstErr(s.validateKind(kind), checkNonEmpty(kind, "trust_tier", s.TrustTier), checkNonNeg(kind, "cron_priority_cap", s.CronPriorityCap), validateSourceSecrets(kind, s.SecretRef, s.SecretRefs), validateSourceInbound(kind, s)); err != nil {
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
func validateSourceSecrets(kind EntityKind, ref string, refs []string) error {
	if ref == "" && len(refs) == 0 {
		return invalid(kind, "secret_ref", "must be non-empty when secret_refs is empty")
	}
	if ref != "" && checkRef(kind, "secret_ref", ref, KindSecretRef) != nil {
		return checkRef(kind, "secret_ref", ref, KindSecretRef)
	}
	if len(refs) == 0 {
		return nil
	}
	if len(refs) > 8 {
		return invalid(kind, "secret_refs", "must have at most 8 entries")
	}
	seen := make(map[string]struct{}, len(refs))
	for i, r := range refs {
		if _, dup := seen[r]; dup {
			return invalid(kind, fmt.Sprintf("secret_refs[%d]", i), "duplicate secret_ref")
		}
		seen[r] = struct{}{}
	}
	return checkIDSlice(kind, "secret_refs", refs, KindSecretRef)
}
func validateSourceInbound(kind EntityKind, s *Source) error {
	if s.TenantID != "" && (strings.TrimSpace(s.TenantID) == "" || strings.ContainsAny(s.TenantID, "\r\n") || len(s.TenantID) > 128) {
		return invalid(kind, "tenant_id", "must be a valid non-empty identifier without CR/LF")
	}
	if s.SignatureScheme != "" && !s.SignatureScheme.Valid() {
		return invalid(kind, "signature_scheme", fmt.Sprintf("invalid value %q", s.SignatureScheme))
	}
	if s.ReplayToleranceSec < 0 || s.ReplayToleranceSec > 86400 {
		return invalid(kind, "replay_tolerance_sec", "must be between 0 and 86400")
	}
	return validateSourceIngestMapping(kind, s.IngestMapping)
}
func validateSourceIngestMapping(kind EntityKind, m *SourceIngestMapping) error {
	if m == nil {
		return nil
	}
	if m.Vendor != "" && !m.Vendor.Valid() {
		return invalid(kind, "ingest_mapping.vendor", fmt.Sprintf("invalid value %q", m.Vendor))
	}
	if name := strings.ToLower(strings.TrimSpace(m.SourceName)); name != "" {
		for _, ns := range []string{"job", "attempt", "system", "approval", "ilb", "dlq", "platform_policy", "registration", "event_trigger", "internal"} {
			if name == ns || strings.HasPrefix(name, ns+".") {
				return invalid(kind, "ingest_mapping.source_name", "reserved internal event namespace is not allowed")
			}
		}
	}
	for _, entries := range []map[string]string{m.DetailFields, m.StaticLabels} {
		for k := range entries {
			if strings.EqualFold(strings.TrimSpace(k), "tenant_id") || strings.EqualFold(strings.TrimSpace(k), "_chef_webhook_trigger") {
				return invalid(kind, "ingest_mapping."+k, "reserved key is not allowed")
			}
		}
	}
	return nil
}
func validateRuleWeights(kind EntityKind, weights map[string]float64) error {
	return validateCanonicalFloatMap(kind, "weights", weights, map[string]bool{"fit": true, "load": true, "pressure": true, "latency": true, "health": true, "cost": true, "warm_image": true}, false)
}
func validateRulePsiThresholds(kind EntityKind, thresholds map[string]float64) error {
	return validateCanonicalFloatMap(kind, "psi_thresholds", thresholds, map[string]bool{"cpu_avg10_micro_pct": true, "memory_avg10_micro_pct": true, "io_avg10_micro_pct": true, "max_age_ms": true}, true)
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
	return firstErr(r.validateKind(kind), checkMap(kind, "when", r.When), checkMap(kind, "then", r.Then), checkRef(kind, "pool_id", r.PoolID, KindPool), checkRef(kind, "apply_profile", r.ApplyProfile, KindExecutionProfile), checkStrings(kind, "allowed_isolation", r.AllowedIsolation), validateRuleWeights(kind, r.Weights), validateRulePsiThresholds(kind, r.PsiThresholds), checkNonNegFloat(kind, "tier_hysteresis", r.TierHysteresis), checkOptRef(kind, "burst_budget_ref", r.BurstBudgetRef, KindBudget))
}
func (p *SyncProposal) Validate() error {
	const kind = KindPlatformPolicy
	return firstErr(checkNonEmpty(kind, "id", p.ID), checkNonNeg(kind, "current_limit", p.CurrentLimit), checkNonNeg(kind, "proposed_limit", p.ProposedLimit), checkURI(kind, "source", p.Source), checkUTCField(kind, "observed_at", p.ObservedAt), checkEnum(kind, "state", p.State, p.State.Valid()))
}
