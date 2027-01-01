// Package onboarding implements Control Plane onboarding status inspection and
// atomic CI repository planning. All policy weights and thresholds are inherited
// from existing Class-C entities rather than hardcoded in Go.
package onboarding

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

var repoPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)

// EntityScanner abstracts paginated entity scans from the Control Plane store.
type EntityScanner interface {
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// PoolSummary is a compact representation of an execution pool for onboarding.
type PoolSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// ProfileSummary is a compact representation of an execution profile for onboarding.
type ProfileSummary struct {
	ID          string `json:"id"`
	TimeoutSec  int64  `json:"timeout_sec"`
	CachePolicy string `json:"cache_policy"`
}

// Status reports active cluster onboarding readiness and resolved defaults.
type Status struct {
	Bootstrapped      bool             `json:"bootstrapped"`
	ConfigRevision    int64            `json:"config_revision"`
	ETag              string           `json:"etag"`
	DispatchMode      string           `json:"dispatch_mode"`
	DefaultPoolID     string           `json:"default_pool_id,omitempty"`
	DefaultProfileID  string           `json:"default_profile_id,omitempty"`
	DefaultSourceID   string           `json:"default_source_id,omitempty"`
	Pools             []PoolSummary    `json:"pools"`
	Profiles          []ProfileSummary `json:"profiles"`
	SourceCount       int64            `json:"source_count"`
	SystemCount       int64            `json:"system_count"`
	OnlineSystemCount int64            `json:"online_system_count"`
	RuleCount         int64            `json:"rule_count"`
	ReadinessHints    []string         `json:"readiness_hints"`
}

// CIRepositoryRequest carries the operator inputs for atomic CI repository onboarding.
type CIRepositoryRequest struct {
	Repository       string   `json:"repository"`
	Labels           []string `json:"labels"`
	TenantID         string   `json:"tenant_id,omitempty"`
	Pool             string   `json:"pool,omitempty"`
	Profile          string   `json:"profile,omitempty"`
	TrustTier        string   `json:"trust_tier,omitempty"`
	SecretRefID      string   `json:"secret_ref_id,omitempty"`
	WebhookSecretURI string   `json:"webhook_secret_uri,omitempty"`
	DispatchMode     string   `json:"dispatch_mode,omitempty"`
	CanaryPercent    *int64   `json:"canary_percent,omitempty"`
}

// CIRepositoryResult is returned after validating or atomically persisting a CI repository.
type CIRepositoryResult struct {
	Repository     string   `json:"repository"`
	TenantID       string   `json:"tenant_id"`
	Labels         []string `json:"labels"`
	SourceID       string   `json:"source_id"`
	SecretRefID    string   `json:"secret_ref_id"`
	RuleID         string   `json:"rule_id"`
	PoolID         string   `json:"pool_id"`
	PoolName       string   `json:"pool_name"`
	ProfileID      string   `json:"profile_id"`
	TrustTier      string   `json:"trust_tier"`
	DispatchMode   string   `json:"dispatch_mode"`
	CanaryPercent  int64    `json:"canary_percent"`
	ConfigRevision int64    `json:"config_revision"`
	ETag           string   `json:"etag"`
	DryRun         bool     `json:"dry_run"`
}

// Snapshot holds the typed Control Plane entities scanned for onboarding operations.
type Snapshot struct {
	Pools    []domain.Pool
	Profiles []domain.ExecutionProfile
	Sources  []domain.Source
	Systems  []domain.System
	Rules    []domain.Rule
}

// Plan holds the validated entities to persist atomically and the resulting metadata.
type Plan struct {
	Resources      []json.RawMessage
	ExistingSecRef string
	Result         CIRepositoryResult
}

// ErrValidation signals invalid operator input (HTTP 422).
var ErrValidation = errors.New("onboarding validation error")

// ErrNotFound signals a missing referenced pool, profile, or secret ref (HTTP 404).
var ErrNotFound = errors.New("onboarding target not found")

// ScanAll scans all entities of kind into typed values sorted by ID.
func ScanAll[T any](ctx context.Context, scanner EntityScanner, kind domain.EntityKind, pageLimit int, idOf func(T) string) ([]T, error) {
	if pageLimit <= 0 {
		pageLimit = 100
	}
	var out []T
	cursor := ""
	for {
		rawItems, next, err := scanner.Scan(ctx, kind, cursor, pageLimit)
		if err != nil {
			return nil, err
		}
		for _, raw := range rawItems {
			var item T
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, fmt.Errorf("decode %s: %w", kind, err)
			}
			out = append(out, item)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	slices.SortFunc(out, func(a, b T) int { return strings.Compare(idOf(a), idOf(b)) })
	return out, nil
}

// LoadSnapshot scans pools, profiles, sources, systems, and rules deterministically.
func LoadSnapshot(ctx context.Context, scanner EntityScanner, pageLimit int) (Snapshot, error) {
	pools, err := ScanAll(ctx, scanner, domain.KindPool, pageLimit, func(v domain.Pool) string { return v.ID })
	if err != nil {
		return Snapshot{}, err
	}
	profiles, err := ScanAll(ctx, scanner, domain.KindExecutionProfile, pageLimit, func(v domain.ExecutionProfile) string { return v.ID })
	if err != nil {
		return Snapshot{}, err
	}
	sources, err := ScanAll(ctx, scanner, domain.KindSource, pageLimit, func(v domain.Source) string { return v.ID })
	if err != nil {
		return Snapshot{}, err
	}
	systems, err := ScanAll(ctx, scanner, domain.KindSystem, pageLimit, func(v domain.System) string { return v.ID })
	if err != nil {
		return Snapshot{}, err
	}
	rules, err := ScanAll(ctx, scanner, domain.KindRule, pageLimit, func(v domain.Rule) string { return v.ID })
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Pools:    pools,
		Profiles: profiles,
		Sources:  sources,
		Systems:  systems,
		Rules:    rules,
	}, nil
}

// BuildStatus computes the onboarding readiness payload from a scanned snapshot.
func BuildStatus(configRev int64, policy *domain.PlatformPolicy, snap Snapshot) Status {
	dispatchMode := string(domain.DispatchShadow)
	if policy != nil && policy.DispatchMode.Valid() {
		dispatchMode = string(policy.DispatchMode)
	}
	pools := make([]PoolSummary, 0, len(snap.Pools))
	for _, p := range snap.Pools {
		pools = append(pools, PoolSummary{ID: p.ID, Name: p.Name})
	}
	profiles := make([]ProfileSummary, 0, len(snap.Profiles))
	for _, p := range snap.Profiles {
		profiles = append(profiles, ProfileSummary{
			ID:          p.ID,
			TimeoutSec:  p.TimeoutSec,
			CachePolicy: p.CachePolicy,
		})
	}
	var onlineSystems int64
	for _, sys := range snap.Systems {
		if sys.Status == domain.SystemOnline {
			onlineSystems++
		}
	}
	etag := fmt.Sprintf(`"rev-%d"`, configRev)
	status := Status{
		Bootstrapped:      configRev >= 1 && len(pools) > 0 && len(profiles) > 0,
		ConfigRevision:    configRev,
		ETag:              etag,
		DispatchMode:      dispatchMode,
		Pools:             pools,
		Profiles:          profiles,
		SourceCount:       int64(len(snap.Sources)),
		SystemCount:       int64(len(snap.Systems)),
		OnlineSystemCount: onlineSystems,
		RuleCount:         int64(len(snap.Rules)),
	}
	if len(pools) > 0 {
		status.DefaultPoolID = pools[0].ID
	}
	if len(profiles) > 0 {
		status.DefaultProfileID = profiles[0].ID
	}
	if len(snap.Sources) > 0 {
		status.DefaultSourceID = snap.Sources[0].ID
	}
	status.ReadinessHints = buildReadinessHints(status)
	return status
}

func buildReadinessHints(s Status) []string {
	var hints []string
	if !s.Bootstrapped {
		hints = append(hints, "Cluster is not bootstrapped yet; start chef-server with --bootstrap-write once against an empty Valkey store.")
	}
	if s.OnlineSystemCount == 0 {
		hints = append(hints, "No online execution systems registered; enroll a runner with chef-runner --enroll and approve it with chef-cli enrollment approve.")
	}
	if s.SourceCount == 0 {
		hints = append(hints, "No CI sources registered yet; run chef-cli onboard github-ci --repo <owner/repo> --labels <csv> to register a repository.")
	}
	if s.DispatchMode == string(domain.DispatchShadow) {
		hints = append(hints, "Cluster dispatch_mode is shadow; smoke-test jobs can be validated safely with chef-cli onboard first-job --dry-run.")
	}
	if len(hints) == 0 {
		hints = append(hints, "Cluster is ready for workloads; submit a verification job with chef-cli onboard first-job.")
	}
	return hints
}

// PlanCIRepository validates req and builds the atomic SecretRef/Source/Rule entities.
func PlanCIRepository(
	req CIRepositoryRequest,
	policy *domain.PlatformPolicy,
	snap Snapshot,
	now time.Time,
	newID func(domain.EntityKind) (string, error),
) (Plan, error) {
	repo := strings.TrimSpace(req.Repository)
	if !repoPattern.MatchString(repo) {
		return Plan{}, fmt.Errorf("%w: repository %q must be in owner/repo format", ErrValidation, req.Repository)
	}
	labels, err := normalizeLabels(req.Labels)
	if err != nil {
		return Plan{}, err
	}
	pool, err := resolvePool(req.Pool, snap.Pools)
	if err != nil {
		return Plan{}, err
	}
	profile, err := resolveProfile(req.Profile, snap.Profiles)
	if err != nil {
		return Plan{}, err
	}
	dispatchMode, canaryPct, err := resolveDispatchAndCanary(req, policy)
	if err != nil {
		return Plan{}, err
	}
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		owner, _, _ := strings.Cut(repo, "/")
		tenantID = owner
	}
	trustTier := strings.TrimSpace(req.TrustTier)
	if trustTier == "" {
		trustTier = "standard"
	}

	ts := now.UTC()
	secretRefID, existingSecRef, rawSec, err := planSecretRef(req, ts, newID)
	if err != nil {
		return Plan{}, err
	}
	var resources []json.RawMessage
	if len(rawSec) > 0 {
		resources = append(resources, rawSec)
	}

	sourceID, err := newID(domain.KindSource)
	if err != nil {
		return Plan{}, err
	}
	labelMap := make(map[string]string, len(labels))
	for _, lbl := range labels {
		labelMap[lbl] = pool.Name
	}
	src := domain.Source{
		Envelope:        newEnvelope(sourceID, ts),
		TrustTier:       trustTier,
		SecretRef:       secretRefID,
		CronPriorityCap: 0,
		LabelMapping:    labelMap,
	}
	rawSrc, err := json.Marshal(src)
	if err != nil {
		return Plan{}, err
	}
	resources = append(resources, rawSrc)

	ruleID, err := newID(domain.KindRule)
	if err != nil {
		return Plan{}, err
	}
	rule := buildOnboardingRule(ruleID, ts, repo, tenantID, labels, sourceID, pool, profile, dispatchMode, canaryPct, snap.Rules)
	rawRule, err := json.Marshal(rule)
	if err != nil {
		return Plan{}, err
	}
	resources = append(resources, rawRule)

	return Plan{
		Resources:      resources,
		ExistingSecRef: existingSecRef,
		Result: CIRepositoryResult{
			Repository:    repo,
			TenantID:      tenantID,
			Labels:        labels,
			SourceID:      sourceID,
			SecretRefID:   secretRefID,
			RuleID:        ruleID,
			PoolID:        pool.ID,
			PoolName:      pool.Name,
			ProfileID:     profile.ID,
			TrustTier:     trustTier,
			DispatchMode:  dispatchMode,
			CanaryPercent: canaryPct,
		},
	}, nil
}

func planSecretRef(req CIRepositoryRequest, ts time.Time, newID func(domain.EntityKind) (string, error)) (string, string, json.RawMessage, error) {
	secretRefID := strings.TrimSpace(req.SecretRefID)
	if secretRefID != "" {
		if err := domain.ValidateEntityID(domain.KindSecretRef, secretRefID); err != nil {
			return "", "", nil, fmt.Errorf("%w: invalid secret_ref_id %q: %w", ErrValidation, secretRefID, err)
		}
		return secretRefID, secretRefID, nil, nil
	}
	id, err := newID(domain.KindSecretRef)
	if err != nil {
		return "", "", nil, err
	}
	extURI := strings.TrimSpace(req.WebhookSecretURI)
	if extURI == "" {
		extURI = "file:///etc/chef-bridge/github-webhook.secret"
	}
	sec := domain.SecretRef{
		Envelope:        newEnvelope(id, ts),
		Provider:        domain.SecretFile,
		ExternalURI:     extURI,
		RotationVersion: 1,
		AllowedBindings: []string{"webhook"},
	}
	rawSec, err := json.Marshal(sec)
	if err != nil {
		return "", "", nil, err
	}
	return id, "", rawSec, nil
}

func newEnvelope(id string, ts time.Time) domain.Envelope {
	return domain.Envelope{
		ID:            id,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     ts,
		UpdatedAt:     ts,
	}
}

func normalizeLabels(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: labels must contain at least one entry", ErrValidation)
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		lbl := strings.TrimSpace(item)
		if lbl == "" {
			return nil, fmt.Errorf("%w: labels must not contain empty values", ErrValidation)
		}
		if _, dup := seen[lbl]; dup {
			continue
		}
		seen[lbl] = struct{}{}
		out = append(out, lbl)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: labels must contain at least one entry", ErrValidation)
	}
	return out, nil
}

func resolvePool(selector string, pools []domain.Pool) (domain.Pool, error) {
	if len(pools) == 0 {
		return domain.Pool{}, fmt.Errorf("%w: no pools configured; bootstrap the cluster first", ErrNotFound)
	}
	sel := strings.TrimSpace(selector)
	if sel == "" {
		return pools[0], nil
	}
	for _, p := range pools {
		if p.ID == sel || p.Name == sel {
			return p, nil
		}
	}
	return domain.Pool{}, fmt.Errorf("%w: pool %q not found", ErrNotFound, sel)
}

func resolveProfile(selector string, profiles []domain.ExecutionProfile) (domain.ExecutionProfile, error) {
	if len(profiles) == 0 {
		return domain.ExecutionProfile{}, fmt.Errorf("%w: no execution profiles configured; bootstrap the cluster first", ErrNotFound)
	}
	sel := strings.TrimSpace(selector)
	if sel == "" {
		return profiles[0], nil
	}
	for _, p := range profiles {
		if p.ID == sel {
			return p, nil
		}
	}
	return domain.ExecutionProfile{}, fmt.Errorf("%w: execution profile %q not found", ErrNotFound, sel)
}

func resolveDispatchAndCanary(req CIRepositoryRequest, policy *domain.PlatformPolicy) (string, int64, error) {
	mode := strings.TrimSpace(req.DispatchMode)
	if mode == "" {
		if policy != nil && policy.DispatchMode.Valid() {
			mode = string(policy.DispatchMode)
		} else {
			mode = string(domain.DispatchShadow)
		}
	}
	if !domain.DispatchMode(mode).Valid() {
		return "", 0, fmt.Errorf("%w: dispatch_mode %q must be shadow, canary, or live", ErrValidation, mode)
	}
	var pct int64
	if req.CanaryPercent != nil {
		pct = *req.CanaryPercent
		if pct < 0 || pct > 100 {
			return "", 0, fmt.Errorf("%w: canary_percent %d must be between 0 and 100", ErrValidation, pct)
		}
	} else if mode == string(domain.DispatchLive) {
		pct = 100
	}
	return mode, pct, nil
}

func buildOnboardingRule(
	ruleID string,
	ts time.Time,
	repo, tenantID string,
	labels []string,
	sourceID string,
	pool domain.Pool,
	profile domain.ExecutionProfile,
	dispatchMode string,
	canaryPct int64,
	existingRules []domain.Rule,
) domain.Rule {
	weights := map[string]float64{}
	psi := map[string]float64{}
	var hysteresis float64
	if len(existingRules) > 0 {
		tpl := existingRules[0]
		maps.Copy(weights, tpl.Weights)
		maps.Copy(psi, tpl.PsiThresholds)
		hysteresis = tpl.TierHysteresis
	}
	allowedIsolation := slices.Clone(profile.PreferredIsolationOrder)
	if allowedIsolation == nil {
		allowedIsolation = []string{}
	}
	return domain.Rule{
		Envelope: newEnvelope(ruleID, ts),
		When: map[string]any{
			"repository":   repo,
			"repositories": []string{repo},
			"labels":       labels,
			"source_id":    sourceID,
		},
		Then: map[string]any{
			"dispatch_mode":  dispatchMode,
			"canary_percent": canaryPct,
			"pool":           pool.Name,
			"profile_id":     profile.ID,
			"tenant_id":      tenantID,
		},
		PoolID:           pool.ID,
		ApplyProfile:     profile.ID,
		AllowedIsolation: allowedIsolation,
		Weights:          weights,
		PsiThresholds:    psi,
		TierHysteresis:   hysteresis,
		Preemption:       false,
		BurstBudgetRef:   nil,
	}
}
