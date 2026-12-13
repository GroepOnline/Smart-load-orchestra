package bootstrap

import (
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// MappingConfig is the data-driven bridge between the source inventory and
// the Layer-1 domain entities. Every value it carries is Class-C
// configuration: this package never embeds provider names, tiers, dispatch
// modes, weights or thresholds as Go literals. The config is supplied as JSON
// by the caller (bootstrap JSON or ops data).
type MappingConfig struct {
	// PoolTiers assigns a tier list to every source route kind (pool name).
	PoolTiers map[string][]TierSpec `json:"pool_tiers"`
	// ProfileBindings binds every capacity profile to a pool and system
	// surface (adapter, trust policy, isolation, handoff, labels, status).
	ProfileBindings map[string]ProfileBinding `json:"profile_bindings"`
	// RouteProfiles assigns an execution profile name to every route id.
	RouteProfiles map[string]string `json:"route_profiles"`
	// RoutePools optionally overrides the pool of a specific route id, for
	// routes that match no source route definition by (group, labels).
	RoutePools map[string]string `json:"route_pools"`
	// DefaultPool is the fallback pool for routes without an explicit
	// override and without a matching route definition.
	DefaultPool string `json:"default_pool"`
	// StatusDispatch maps every source route status to a dispatch mode.
	StatusDispatch map[string]string `json:"status_dispatch"`
	// RouteDispatch optionally overrides the dispatch mode for one route id
	// when its source status alone is insufficiently specific.
	RouteDispatch map[string]string `json:"route_dispatch"`
	// Weights, PsiThresholds, TierHysteresis, Preemption and
	// BurstBudgetRef are the ILB scoring inputs of every imported rule.
	Weights        map[string]float64 `json:"weights"`
	PsiThresholds  map[string]float64 `json:"psi_thresholds"`
	TierHysteresis float64            `json:"tier_hysteresis"`
	Preemption     bool               `json:"preemption"`
	BurstBudgetRef *string            `json:"burst_budget_ref"`
	// AllowedIsolation is the isolation vocabulary accepted by imported
	// rules.
	AllowedIsolation []string `json:"allowed_isolation"`
}

// TierSpec is one pool tier with its placement strategy.
type TierSpec struct {
	Tier      int64  `json:"tier"`
	Placement string `json:"placement"`
}

// ProfileBinding binds one capacity profile to a pool and system surface.
type ProfileBinding struct {
	Pool               string   `json:"pool"`
	Tier               int64    `json:"tier"`
	Status             string   `json:"status"`
	Adapter            string   `json:"adapter"`
	TrustPolicy        string   `json:"trust_policy"`
	HandoffModes       []string `json:"handoff_modes"`
	SupportedIsolation []string `json:"supported_isolation"`
	Labels             []string `json:"labels"`
	TimeoutSec         int64    `json:"timeout_sec"`
	CachePolicy        string   `json:"cache_policy"`
	AllowedSecretRefs  []string `json:"allowed_secret_refs"`
}

// LoadMappingConfig parses and validates the mapping configuration document.
func LoadMappingConfig(data []byte) (MappingConfig, error) {
	var cfg MappingConfig
	dec := json.NewDecoder(bytesReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return MappingConfig{}, importErr(fileMapping, "$", "", "invalid JSON: %v", err)
	}
	if err := eof(dec); err != nil {
		return MappingConfig{}, importErr(fileMapping, "$", "", "%v", err)
	}
	if err := cfg.validate(); err != nil {
		return MappingConfig{}, err
	}
	return cfg, nil
}

func (c MappingConfig) validate() error {
	if err := c.validatePoolTiers(); err != nil {
		return err
	}
	if err := c.validateProfileBindings(); err != nil {
		return err
	}
	if err := c.validateRouteRefs(); err != nil {
		return err
	}
	if err := c.validateScoring(); err != nil {
		return err
	}
	if c.BurstBudgetRef != nil {
		if err := domain.ValidateEntityID(domain.KindBudget, *c.BurstBudgetRef); err != nil {
			return importErr(fileMapping, "burst_budget_ref", "", "%v", err)
		}
	}
	return checkEnumSlice("$", "allowed_isolation", c.AllowedIsolation, nonEmpty)
}

func (c MappingConfig) validatePoolTiers() error {
	for name, tiers := range c.PoolTiers {
		if len(tiers) == 0 {
			return importErr(fileMapping, fmt.Sprintf("pool_tiers.%s", name), "", "at least one tier is required")
		}
		for i, tier := range tiers {
			path := fmt.Sprintf("pool_tiers.%s.tiers[%d]", name, i)
			if tier.Tier < 1 {
				return importErr(fileMapping, path, "tier", "must be >= 1")
			}
			if !domain.Placement(tier.Placement).Valid() {
				return importErr(fileMapping, path, "placement", "invalid placement %q", tier.Placement)
			}
		}
	}
	return nil
}

func (c MappingConfig) validateProfileBindings() error {
	for name, binding := range c.ProfileBindings {
		path := fmt.Sprintf("profile_bindings.%s", name)
		if binding.Pool == "" {
			return importErr(fileMapping, path, "pool", "must not be empty")
		}
		if binding.Tier < 1 {
			return importErr(fileMapping, path, "tier", "must be >= 1")
		}
		if !domain.SystemStatus(binding.Status).Valid() {
			return importErr(fileMapping, path, "status", "invalid system status %q", binding.Status)
		}
		if !domain.AdapterName(binding.Adapter).Valid() {
			return importErr(fileMapping, path, "adapter", "invalid adapter name %q", binding.Adapter)
		}
		if binding.TrustPolicy == "" {
			return importErr(fileMapping, path, "trust_policy", "must not be empty")
		}
		if err := checkEnumSlice(path, "handoff_modes", binding.HandoffModes, func(v string) bool {
			return domain.HandoffMode(v).Valid()
		}); err != nil {
			return err
		}
		if len(binding.SupportedIsolation) == 0 {
			return importErr(fileMapping, path, "supported_isolation", "must not be empty")
		}
		if err := checkEnumSlice(path, "supported_isolation", binding.SupportedIsolation, nonEmpty); err != nil {
			return err
		}
		if err := checkEnumSlice(path, "labels", binding.Labels, nonEmpty); err != nil {
			return err
		}
		if binding.TimeoutSec < 1 {
			return importErr(fileMapping, path, "timeout_sec", "must be >= 1")
		}
		if binding.CachePolicy == "" {
			return importErr(fileMapping, path, "cache_policy", "must not be empty")
		}
		for i, ref := range binding.AllowedSecretRefs {
			if err := domain.ValidateEntityID(domain.KindSecretRef, ref); err != nil {
				return importErr(fileMapping, fmt.Sprintf("%s.allowed_secret_refs[%d]", path, i), "", "%v", err)
			}
		}
	}
	return nil
}

func (c MappingConfig) validateRouteRefs() error {
	for routeID, profile := range c.RouteProfiles {
		if profile == "" {
			return importErr(fileMapping, fmt.Sprintf("route_profiles.%s", routeID), "", "must not be empty")
		}
	}
	for routeID, pool := range c.RoutePools {
		if pool == "" {
			return importErr(fileMapping, fmt.Sprintf("route_pools.%s", routeID), "", "must not be empty")
		}
	}
	for status, mode := range c.StatusDispatch {
		if !domain.DispatchMode(mode).Valid() {
			return importErr(fileMapping, fmt.Sprintf("status_dispatch.%s", status), "", "invalid dispatch mode %q", mode)
		}
	}
	for id, mode := range c.RouteDispatch {
		if !domain.DispatchMode(mode).Valid() {
			return importErr(fileMapping, fmt.Sprintf("route_dispatch.%s", id), "", "invalid dispatch mode %q", mode)
		}
	}
	return nil
}

func (c MappingConfig) validateScoring() error {
	if len(c.Weights) == 0 {
		return importErr(fileMapping, "weights", "", "at least one weight is required")
	}
	for key, weight := range c.Weights {
		if weight < 0 {
			return importErr(fileMapping, fmt.Sprintf("weights.%s", key), "", "must be >= 0")
		}
	}
	for key, threshold := range c.PsiThresholds {
		if threshold < 0 {
			return importErr(fileMapping, fmt.Sprintf("psi_thresholds.%s", key), "", "must be >= 0")
		}
	}
	if c.TierHysteresis < 0 {
		return importErr(fileMapping, "tier_hysteresis", "", "must be >= 0")
	}
	return nil
}

func checkEnumSlice(path, field string, items []string, ok func(string) bool) error {
	for i, item := range items {
		if !ok(item) {
			return importErr(fileMapping, fmt.Sprintf("%s.%s[%d]", path, field, i), "", "invalid value %q", item)
		}
	}
	return nil
}

func nonEmpty(v string) bool { return v != "" }
