package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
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
// policySchemaVersionV2 adds explicit canonical admission mappings. Newer
// documents fail closed instead of being silently reinterpreted.
const (
	policySchemaVersionV1 = "1.1"
	policySchemaVersionV2 = "1.2"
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
	Name      string            `json:"name"`
	Repos     []string          `json:"repos"`
	Labels    []string          `json:"labels"`
	LabelMode string            `json:"label_mode"`
	Workflows []string          `json:"workflows"`
	Jobs      []string          `json:"jobs"`
	Admission *admissionMapping `json:"admission"`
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
	if p.SchemaVersion != "" && p.SchemaVersion != policySchemaVersionV1 && p.SchemaVersion != policySchemaVersionV2 {
		return fmt.Errorf("schema_version %q is not supported (want %q or %q)", p.SchemaVersion, policySchemaVersionV1, policySchemaVersionV2)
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
	if s.Admission != nil && p.SchemaVersion != policySchemaVersionV2 {
		return fmt.Errorf("selectors[%d].admission requires schema_version %q", i, policySchemaVersionV2)
	}
	return nil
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

// bucketFor maps a delivery onto a stable [0,100) slice. The input is
// "repo\ndelivery_id" hashed with SHA-256 so the result is identical on
// every platform and independent of iteration order.
func bucketFor(repo, deliveryID string) int {
	sum := sha256.Sum256([]byte(repo + "\n" + deliveryID))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

func (s *canarySelector) matchesRepo(repo string) bool {
	if len(s.Repos) == 0 {
		return true
	}
	for _, candidate := range s.Repos {
		if strings.EqualFold(candidate, repo) {
			return true
		}
	}
	return false
}

func (s *canarySelector) matchesLabels(labels []string) bool {
	if len(s.Labels) == 0 {
		return true
	}
	if s.LabelMode == "any" {
		for _, want := range s.Labels {
			for _, have := range labels {
				if strings.EqualFold(want, have) {
					return true
				}
			}
		}
		return false
	}
	for _, want := range s.Labels {
		found := false
		for _, have := range labels {
			if strings.EqualFold(want, have) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func matchesExactName(candidates []string, actual string) bool {
	if len(candidates) == 0 {
		return true
	}
	if actual == "" {
		return false
	}
	for _, candidate := range candidates {
		if candidate == actual {
			return true
		}
	}
	return false
}

func (s *canarySelector) matchesJobIdentity(job webhookJob) bool {
	return matchesExactName(s.Workflows, job.Workflow) && matchesExactName(s.Jobs, job.JobName)
}

func (s *canarySelector) missingJobIdentity(job webhookJob) bool {
	return (len(s.Workflows) > 0 && job.Workflow == "") || (len(s.Jobs) > 0 && job.JobName == "")
}

func validBridgeGitSHA(v string) bool {
	if len(v) != 40 || v != strings.ToLower(v) {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

// rolloutIdentity is the stable cohort-bucketing identity. Real workflow_job
// input buckets by run/job/attempt, so webhook redelivery cannot move the same
// GitHub job in or out of the canary slice. Legacy dry-run fixtures without
// run identity fall back to their explicit delivery id.
func rolloutIdentity(job webhookJob) string {
	if stableRunIdentity(job) {
		return fmt.Sprintf("workflow-job:%d:%d:%d", job.RunID, job.WorkflowJobID, job.RunAttempt)
	}
	return job.DeliveryID
}

func (p *canaryPolicy) matchSelector(job webhookJob) *canarySelector {
	for i := range p.Selectors {
		s := &p.Selectors[i]
		if s.matchesRepo(job.Repo) && s.matchesLabels(job.Labels) && s.matchesJobIdentity(job) {
			return s
		}
	}
	return nil
}

func (p *canaryPolicy) missingJobIdentity(job webhookJob) bool {
	for i := range p.Selectors {
		s := &p.Selectors[i]
		if s.matchesRepo(job.Repo) && s.matchesLabels(job.Labels) && s.missingJobIdentity(job) {
			return true
		}
	}
	return false
}

// decide evaluates one delivery. Selected reports whether the delivery is
// inside the rollout slice: every matched delivery under live, matched
// deliveries whose bucket is below canary_percent under canary, and — as a
// preview of the canary slice — the same bucket rule under shadow. The
// routing decision is side-effect-free; each command gates its own side effect.
func (p *canaryPolicy) decide(job webhookJob) routeDecision {
	d := routeDecision{
		Mode:   string(p.DispatchMode),
		Bucket: bucketFor(job.Repo, rolloutIdentity(job)),
	}
	sel := p.matchSelector(job)
	if sel == nil {
		if p.missingJobIdentity(job) {
			d.Reason = "job_identity_missing"
		} else {
			d.Reason = "no_selector_match"
		}
		return d
	}
	d.Selector = sel.Name
	if p.DispatchMode != modeShadow {
		if job.HeadSHA == "" || job.CurrentHeadSHA == "" {
			d.Reason = "head_metadata_missing"
			return d
		}
		if !validBridgeGitSHA(job.HeadSHA) || !validBridgeGitSHA(job.CurrentHeadSHA) {
			d.Reason = "head_metadata_invalid"
			return d
		}
		if job.HeadSHA != job.CurrentHeadSHA {
			d.Reason = "stale_commit"
			return d
		}
	}
	inSlice := d.Bucket < p.CanaryPercent
	switch p.DispatchMode {
	case modeLive:
		d.Selected = true
		d.Reason = "live_mode"
	case modeCanary:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "canary_bucket_selected"
		} else {
			d.Reason = "canary_bucket_skipped"
		}
	default:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "shadow_observe_selected"
		} else {
			d.Reason = "shadow_observe_skipped"
		}
	}
	return d
}
