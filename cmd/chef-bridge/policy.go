package main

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
type dispatchMode string

const (
	modeShadow dispatchMode = "shadow"
	modeCanary dispatchMode = "canary"
	modeLive   dispatchMode = "live"
)

// canarySelector is one ordered routing rule. An empty Repos list matches
// every repository; an empty Labels, Workflows or Jobs list imposes no
// constraint for that dimension. LabelMode "all" (the default) requires
// every listed label on the job, "any" requires at least one. Workflow and
// job names are exact because GitHub matrix job display names are the only
// stable job identity exposed by workflow_job webhooks.
type canarySelector struct {
	Name          string            `json:"name"`
	Repos         []string          `json:"repos"`
	Labels        []string          `json:"labels"`
	LabelMode     string            `json:"label_mode"`
	Workflows     []string          `json:"workflows"`
	Jobs          []string          `json:"jobs"`
	Admission     *admissionMapping `json:"admission"`
	DirectTrigger *directTrigger    `json:"direct_trigger,omitempty"`
}

// admissionMapping is the explicit Class-C binding from one selected
// workflow-job cohort to canonical control-plane entities. A selector is an
// admission cohort: jobs needing different pool/profile/budget shapes belong
// in separate selectors instead of implicit per-job code.
type admissionMapping struct {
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
type directTrigger struct {
	Events            []string               `json:"events"`
	WorkflowPath      string                 `json:"workflow_path"`
	JobID             string                 `json:"job_id"`
	EvidenceScope     string                 `json:"evidence_scope"`
	WorkloadID        string                 `json:"workload_id"`
	WorkloadVersion   string                 `json:"workload_version"`
	Command           string                 `json:"command"`
	Platform          string                 `json:"platform"`
	LockfileDigest    string                 `json:"lockfile_digest"`
	ScanFreshnessSec  int64                  `json:"scan_freshness_sec"`
	DependencyClosure []impactDependency     `json:"dependency_closure"`
	ArtifactPaths     []string               `json:"artifact_paths,omitempty"`
	ArtifactInputs    []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
}

type impactDependency struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// canaryPolicy is the Class-C JSON document loaded via --policy. It is
// pure data: repository names, labels, percentages, entity bindings and modes
// arrive from the file, never from code.
type canaryPolicy struct {
	SchemaVersion string           `json:"schema_version"`
	DispatchMode  dispatchMode     `json:"dispatch_mode"`
	CanaryPercent int              `json:"canary_percent"`
	Selectors     []canarySelector `json:"selectors"`
}

// routeDecision is the deterministic outcome of evaluating one webhook
// delivery against the policy.
type routeDecision struct {
	Mode     string `json:"mode"`
	Selector string `json:"selector"`
	Bucket   int    `json:"bucket"`
	Selected bool   `json:"selected"`
	Reason   string `json:"reason"`
}

func loadCanaryPolicy(path string) (*canaryPolicy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read canary policy: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var p canaryPolicy
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse canary policy %s: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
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

func (p *canaryPolicy) validate() error {
	switch p.DispatchMode {
	case modeShadow, modeCanary, modeLive:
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
	first, second := bucketFor("probe", "determinism-check"), bucketFor("probe", "determinism-check")
	if first != second || first < 0 || first >= 100 {
		return fmt.Errorf("hash bucketing is not deterministic: %d vs %d", first, second)
	}
	return nil
}

// validateSelector normalises one selector and rejects duplicates or empties.
func (p *canaryPolicy) validateSelector(i int, s *canarySelector, seen map[string]bool) error {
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

func validateDirectTrigger(selectorIndex int, s *canarySelector, d *directTrigger) error {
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
	if err := validateDirectTriggerArtifacts(selectorIndex, d); err != nil {
		return err
	}
	return validateDirectTriggerDependencies(selectorIndex, d.DependencyClosure)
}

func validateDirectTriggerArtifacts(selectorIndex int, d *directTrigger) error {
	for i, pattern := range d.ArtifactPaths {
		if err := domain.ValidateArtifactPathPattern(pattern); err != nil {
			return fmt.Errorf("selectors[%d].direct_trigger.artifact_paths[%d]: %w", selectorIndex, i, err)
		}
	}
	seenDest := make(map[string]struct{}, len(d.ArtifactInputs))
	for i, inp := range d.ArtifactInputs {
		if err := domain.ValidateArtifactInput(inp); err != nil {
			return fmt.Errorf("selectors[%d].direct_trigger.artifact_inputs[%d]: %w", selectorIndex, i, err)
		}
		if _, dup := seenDest[inp.DestPath]; dup {
			return fmt.Errorf("selectors[%d].direct_trigger.artifact_inputs[%d]: duplicate dest_path %q", selectorIndex, i, inp.DestPath)
		}
		seenDest[inp.DestPath] = struct{}{}
	}
	return nil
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

func validateDirectTriggerWorkload(selectorIndex int, d *directTrigger) error {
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
	if d.EvidenceScope != directEvidenceScopeArtifactCacheFreeLocal {
		return fmt.Errorf("selectors[%d].direct_trigger.evidence_scope %q is not %q", selectorIndex, d.EvidenceScope, directEvidenceScopeArtifactCacheFreeLocal)
	}
	if !validSHA256DigestString(d.LockfileDigest) {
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

func validateDirectTriggerDependencies(selectorIndex int, closure []impactDependency) error {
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
		if !validSHA256DigestString(dep.Digest) {
			return fmt.Errorf("selectors[%d].direct_trigger.dependency_closure[%d].digest must use sha256:<64 lowercase hex>", selectorIndex, depIndex)
		}
	}
	return nil
}

func validSHA256DigestString(value string) bool {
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

func validateAdmissionMapping(i int, a *admissionMapping) error {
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
			return fmt.Errorf("selectors[%d].admission.%s: %v", i, ref.field, err)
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
			return fmt.Errorf("selectors[%d].admission.budget_id: %v", i, err)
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
