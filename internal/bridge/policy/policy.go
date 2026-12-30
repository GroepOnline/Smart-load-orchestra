package policy

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// policySchemaVersionV1 is the original routing-only document version.
// policySchemaVersionV2 adds explicit canonical admission mappings.
// policySchemaVersionV3 adds explicit direct source-event workload mappings.
// Newer documents fail closed instead of being silently reinterpreted.
const (
	policySchemaVersionV1 = "1.1"
	policySchemaVersionV2 = "1.2"
	policySchemaVersionV3 = "1.3"
)

// dispatchMode is the rollout mode declared by the Class-C policy data.
type DispatchMode string

const (
	ModeShadow DispatchMode = "shadow"
	ModeCanary DispatchMode = "canary"
	ModeLive   DispatchMode = "live"
)

// canarySelector is one ordered routing rule. An empty Repos list matches
// every repository; an empty Labels, Workflows or Jobs list imposes no
// constraint for that dimension. LabelMode "all" (the default) requires
// every listed label on the job, "any" requires at least one. Workflow and
// job names are exact because GitHub matrix job display names are the only
// stable job identity exposed by workflow_job webhooks.
type CanarySelector struct {
	Name          string            `json:"name"`
	Repos         []string          `json:"repos"`
	Labels        []string          `json:"labels"`
	LabelMode     string            `json:"label_mode"`
	Workflows     []string          `json:"workflows"`
	Jobs          []string          `json:"jobs"`
	Admission     *AdmissionMapping `json:"admission"`
	DirectTrigger *DirectTrigger    `json:"direct_trigger,omitempty"`
}

// admissionMapping is the explicit Class-C binding from one selected
// workflow-job cohort to canonical control-plane entities. A selector is an
// admission cohort: jobs needing different pool/profile/budget shapes belong
// in separate selectors instead of implicit per-job code.
type AdmissionMapping struct {
	TenantID       string `json:"tenant_id"`
	PoolID         string `json:"pool_id"`
	SourceID       string `json:"source_id"`
	ProfileID      string `json:"profile_id"`
	Priority       int64  `json:"priority"`
	TrustTier      string `json:"trust_tier"`
	HandoffMode    string `json:"handoff_mode"`
	EstimatedUnits int64  `json:"estimated_units"`
	BudgetID       string `json:"budget_id,omitempty"`
}

// directTrigger is the explicit Class-C binding from a signed push,
// pull_request or merge_group source event to one exact workflow/job workload. It is used
// only for artifact/cache-free local evidence runs; the scope value makes
// that boundary machine-checkable instead of implicit in prose.
type DirectTrigger struct {
	Events            []string           `json:"events"`
	WorkflowPath      string             `json:"workflow_path"`
	JobID             string             `json:"job_id"`
	EvidenceScope     string             `json:"evidence_scope"`
	WorkloadID        string             `json:"workload_id"`
	WorkloadVersion   string             `json:"workload_version"`
	Command           string             `json:"command"`
	Platform          string             `json:"platform"`
	LockfileDigest    string             `json:"lockfile_digest"`
	ScanFreshnessSec  int64              `json:"scan_freshness_sec"`
	DependencyClosure []ImpactDependency `json:"dependency_closure"`
}

type ImpactDependency struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// canaryPolicy is the Class-C JSON document loaded via --policy. It is
// pure data: repository names, labels, percentages, entity bindings and modes
// arrive from the file, never from code.
type CanaryPolicy struct {
	SchemaVersion string           `json:"schema_version"`
	DispatchMode  DispatchMode     `json:"dispatch_mode"`
	CanaryPercent int              `json:"canary_percent"`
	Selectors     []CanarySelector `json:"selectors"`
}

// routeDecision is the deterministic outcome of evaluating one webhook
// delivery against the policy.
type RouteDecision struct {
	Mode     string `json:"mode"`
	Selector string `json:"selector"`
	Bucket   int    `json:"bucket"`
	Selected bool   `json:"selected"`
	Reason   string `json:"reason"`
}

func LoadCanaryPolicy(path string) (*CanaryPolicy, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return nil, fmt.Errorf("read canary policy: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var p CanaryPolicy
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse canary policy %s: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("canary policy %s: trailing data after JSON document", path)
		}
		return nil, fmt.Errorf("canary policy %s: %w", path, err)
	}
	if err := p.validate(); err != nil {
		return nil, fmt.Errorf("invalid canary policy %s: %w", path, err)
	}
	return &p, nil
}

func (p *CanaryPolicy) validate() error {
	switch p.DispatchMode {
	case ModeShadow, ModeCanary, ModeLive:
	default:
		return fmt.Errorf("dispatch_mode %q is not one of shadow, canary, live", p.DispatchMode)
	}
	if p.CanaryPercent < 0 || p.CanaryPercent > 100 {
		return fmt.Errorf("canary_percent %d is outside 0-100", p.CanaryPercent)
	}
	if p.SchemaVersion != "" && p.SchemaVersion != policySchemaVersionV1 && p.SchemaVersion != policySchemaVersionV2 && p.SchemaVersion != policySchemaVersionV3 {
		return fmt.Errorf("schema_version %q is not supported (want %q, %q or %q)", p.SchemaVersion, policySchemaVersionV1, policySchemaVersionV2, policySchemaVersionV3)
	}
	if len(p.Selectors) == 0 {
		return errors.New("selectors must contain at least one entry")
	}
	seen := make(map[string]bool, len(p.Selectors))
	for i := range p.Selectors {
		if err := p.validateSelector(i, &p.Selectors[i], seen); err != nil {
			return err
		}
	}
	first, second := BucketFor("probe", "determinism-check"), BucketFor("probe", "determinism-check")
	if first != second || first < 0 || first >= 100 {
		return fmt.Errorf("hash bucketing is not deterministic: %d vs %d", first, second)
	}
	return nil
}

// validateSelector normalises one selector and rejects duplicates or empties.
func (p *CanaryPolicy) validateSelector(i int, s *CanarySelector, seen map[string]bool) error {
	s.Name = strings.TrimSpace(s.Name)
	if s.Name == "" {
		return fmt.Errorf("selectors[%d].name must be non-empty", i)
	}
	if seen[s.Name] {
		return fmt.Errorf("selectors[%d].name %q duplicates an earlier selector", i, s.Name)
	}
	seen[s.Name] = true
	switch s.LabelMode {
	case "", "all", "any":
	default:
		return fmt.Errorf("selectors[%d].label_mode %q is not one of all, any", i, s.LabelMode)
	}
	for _, list := range []struct {
		field  string
		values []string
	}{
		{"repos", s.Repos},
		{"labels", s.Labels},
		{"workflows", s.Workflows},
		{"jobs", s.Jobs},
	} {
		if err := validateSelectorList(i, list.field, list.values); err != nil {
			return err
		}
	}
	if err := validateAdmissionMapping(i, s.Admission); err != nil {
		return err
	}
	if s.Admission != nil && p.SchemaVersion != policySchemaVersionV2 && p.SchemaVersion != policySchemaVersionV3 {
		return fmt.Errorf("selectors[%d].admission requires schema_version %q or %q", i, policySchemaVersionV2, policySchemaVersionV3)
	}
	if err := validateDirectTrigger(i, s, s.DirectTrigger); err != nil {
		return err
	}
	if s.DirectTrigger != nil && p.SchemaVersion != policySchemaVersionV3 {
		return fmt.Errorf("selectors[%d].direct_trigger requires schema_version %q", i, policySchemaVersionV3)
	}
	return nil
}

func validateDirectTrigger(selectorIndex int, s *CanarySelector, d *DirectTrigger) error {
	if d == nil {
		return nil
	}
	// A direct-trigger selector may also match workflow_job compat traffic.
	// Without exact display-name constraints it would silently widen that compat
	// cohort to every job in the repository, so fail closed at policy load time.
	// Direct source admission itself still uses workflow_path/job_id below.
	if len(d.Events) == 0 {
		return fmt.Errorf("selectors[%d].direct_trigger.events must contain push, pull_request and/or merge_group", selectorIndex)
	}
	if len(s.Workflows) == 0 || len(s.Jobs) == 0 {
		return fmt.Errorf("selectors[%d] with direct_trigger must also constrain workflows and jobs for workflow_job compatibility", selectorIndex)
	}
	if s.Admission == nil {
		return fmt.Errorf("selectors[%d] with direct_trigger must declare admission mapping", selectorIndex)
	}
	if s.Admission.HandoffMode != "jit_ephemeral" {
		return fmt.Errorf("selectors[%d] with direct_trigger must use jit_ephemeral handoff for artifact/cache-free local evidence", selectorIndex)
	}
	if err := validateDirectTriggerEvents(selectorIndex, d.Events); err != nil {
		return err
	}
	if err := validateDirectTriggerWorkload(selectorIndex, d); err != nil {
		return err
	}
	return validateDirectTriggerDependencies(selectorIndex, d.DependencyClosure)
}

func validateDirectTriggerEvents(selectorIndex int, events []string) error {
	seenEvents := map[string]bool{}
	for _, event := range events {
		if event != "push" && event != "pull_request" && event != "merge_group" {
			return fmt.Errorf("selectors[%d].direct_trigger.events entry %q is not push, pull_request or merge_group", selectorIndex, event)
		}
		if seenEvents[event] {
			return fmt.Errorf("selectors[%d].direct_trigger.events entry %q is duplicated", selectorIndex, event)
		}
		seenEvents[event] = true
	}
	return nil
}

func validateDirectTriggerWorkload(selectorIndex int, d *DirectTrigger) error {
	for _, required := range []struct {
		field string
		value string
	}{
		{"workflow_path", d.WorkflowPath},
		{"job_id", d.JobID},
		{"evidence_scope", d.EvidenceScope},
		{"workload_id", d.WorkloadID},
		{"workload_version", d.WorkloadVersion},
		{"command", d.Command},
		{"platform", d.Platform},
	} {
		if strings.TrimSpace(required.value) == "" {
			return fmt.Errorf("selectors[%d].direct_trigger.%s must be non-empty", selectorIndex, required.field)
		}
	}
	if !domain.ValidImpactWorkflowPath(d.WorkflowPath) {
		return fmt.Errorf("selectors[%d].direct_trigger.workflow_path must be a canonical .github/workflows yaml path", selectorIndex)
	}
	if strings.ContainsRune(d.Command, '\x00') {
		return fmt.Errorf("selectors[%d].direct_trigger.command contains NUL", selectorIndex)
	}
	if !validRunnerPlatform(d.Platform) {
		return fmt.Errorf("selectors[%d].direct_trigger.platform must use lowercase <goos>/<goarch>", selectorIndex)
	}
	if d.EvidenceScope != DirectEvidenceScopeArtifactCacheFreeLocal {
		return fmt.Errorf("selectors[%d].direct_trigger.evidence_scope %q is not %q", selectorIndex, d.EvidenceScope, DirectEvidenceScopeArtifactCacheFreeLocal)
	}
	if !ValidSHA256DigestString(d.LockfileDigest) {
		return fmt.Errorf("selectors[%d].direct_trigger.lockfile_digest must use sha256:<64 lowercase hex>", selectorIndex)
	}
	if d.ScanFreshnessSec < 0 {
		return fmt.Errorf("selectors[%d].direct_trigger.scan_freshness_sec must be non-negative", selectorIndex)
	}
	return nil
}

func validRunnerPlatform(platform string) bool {
	parts := strings.Split(platform, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || platform != strings.ToLower(platform) {
		return false
	}
	for _, part := range parts {
		for _, r := range part {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
				return false
			}
		}
	}
	return true
}

func validateDirectTriggerDependencies(selectorIndex int, closure []ImpactDependency) error {
	if closure == nil {
		return fmt.Errorf("selectors[%d].direct_trigger.dependency_closure must be present (array, possibly empty)", selectorIndex)
	}
	seenDeps := map[string]bool{}
	for depIndex, dep := range closure {
		if strings.TrimSpace(dep.Name) == "" {
			return fmt.Errorf("selectors[%d].direct_trigger.dependency_closure[%d].name must be non-empty", selectorIndex, depIndex)
		}
		if seenDeps[dep.Name] {
			return fmt.Errorf("selectors[%d].direct_trigger.dependency_closure[%d].name %q is duplicated", selectorIndex, depIndex, dep.Name)
		}
		seenDeps[dep.Name] = true
		if !ValidSHA256DigestString(dep.Digest) {
			return fmt.Errorf("selectors[%d].direct_trigger.dependency_closure[%d].digest must use sha256:<64 lowercase hex>", selectorIndex, depIndex)
		}
	}
	return nil
}

func ValidSHA256DigestString(value string) bool {
	if len(value) != len("sha256:")+64 || !strings.HasPrefix(value, "sha256:") || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(value, "sha256:"))
	return err == nil
}

func validateSelectorList(selectorIndex int, field string, values []string) error {
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("selectors[%d].%s contains an empty entry", selectorIndex, field)
		}
	}
	return nil
}

func validateAdmissionMapping(i int, a *AdmissionMapping) error {
	if a == nil {
		return nil
	}
	for _, required := range []struct {
		field string
		value string
	}{
		{"tenant_id", a.TenantID},
		{"trust_tier", a.TrustTier},
	} {
		if strings.TrimSpace(required.value) == "" {
			return fmt.Errorf("selectors[%d].admission.%s must be non-empty", i, required.field)
		}
	}
	for _, ref := range []struct {
		field string
		value string
		kind  domain.EntityKind
	}{
		{"pool_id", a.PoolID, domain.KindPool},
		{"source_id", a.SourceID, domain.KindSource},
		{"profile_id", a.ProfileID, domain.KindExecutionProfile},
	} {
		if err := domain.ValidateEntityID(ref.kind, ref.value); err != nil {
			return fmt.Errorf("selectors[%d].admission.%s: %w", i, ref.field, err)
		}
	}
	if !domain.HandoffMode(a.HandoffMode).Valid() {
		return fmt.Errorf("selectors[%d].admission.handoff_mode %q is invalid", i, a.HandoffMode)
	}
	if domain.HandoffMode(a.HandoffMode) == domain.HandoffCD {
		return fmt.Errorf("selectors[%d].admission.handoff_mode cd requires canonical impact evidence the bridge cannot derive", i)
	}
	if a.BudgetID != "" {
		if err := domain.ValidateEntityID(domain.KindBudget, a.BudgetID); err != nil {
			return fmt.Errorf("selectors[%d].admission.budget_id: %w", i, err)
		}
	}
	if a.Priority < 0 {
		return fmt.Errorf("selectors[%d].admission.priority must be non-negative", i)
	}
	if a.EstimatedUnits <= 0 {
		return fmt.Errorf("selectors[%d].admission.estimated_units must be positive", i)
	}
	return nil
}
