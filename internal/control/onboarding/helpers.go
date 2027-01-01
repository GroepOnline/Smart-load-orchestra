package onboarding

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
