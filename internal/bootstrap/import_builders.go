package bootstrap

import (
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"maps"
	"slices"
	"strings"
	"time"
)

// buildExecutionProfiles creates one ExecutionProfile per capacity profile so
// every imported rule reference resolves to a real entity instead of only a
// deterministic id.
func buildExecutionProfiles(policy CapacityPolicy, cfg MappingConfig, ms int64) ([]domain.ExecutionProfile, error) {
	names := make([]string, 0, len(policy.Profiles))
	for name := range policy.Profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	profiles := make([]domain.ExecutionProfile, 0, len(names))
	for _, name := range names {
		profile := policy.Profiles[name]
		binding, ok := cfg.ProfileBindings[name]
		if !ok {
			return nil, importErr(filePolicy, fmt.Sprintf("profiles.%s", name), "",
				"mapping config has no profile_bindings entry for profile %q", name)
		}
		resources, err := profileResources(name, profile)
		if err != nil {
			return nil, err
		}
		id, err := deterministicID(domain.KindExecutionProfile, name, ms)
		if err != nil {
			return nil, err
		}
		specs := make(map[string]map[string]any, len(binding.SupportedIsolation))
		for _, isolation := range binding.SupportedIsolation {
			specs[isolation] = map[string]any{}
		}
		profiles = append(profiles, domain.ExecutionProfile{
			Envelope:                envelope(id, ms),
			PreferredIsolationOrder: nonNil(binding.SupportedIsolation),
			SpecsByIsolation:        specs,
			DefaultResources:        resources,
			TimeoutSec:              binding.TimeoutSec,
			CachePolicy:             binding.CachePolicy,
			AllowedSecretRefs:       nonNil(binding.AllowedSecretRefs),
		})
	}
	return profiles, nil
}

// profileResources converts a source profile into domain Resources.
func profileResources(name string, profile Profile) (domain.Resources, error) {
	path := fmt.Sprintf("profiles.%s", name)
	if profile.MemoryMib > maxMib {
		return domain.Resources{}, importErr(filePolicy, path, "memory_mib", "value %d overflows the byte domain", profile.MemoryMib)
	}
	if profile.EphemeralDiskMib != nil && *profile.EphemeralDiskMib > maxMib {
		return domain.Resources{}, importErr(filePolicy, path, "ephemeral_disk_mib", "value %d overflows the byte domain", *profile.EphemeralDiskMib)
	}
	resources := domain.Resources{
		CPUMillis:   profile.CPUMillis,
		MemoryBytes: mibToBytes(profile.MemoryMib),
	}
	if profile.EphemeralDiskMib != nil {
		disk := mibToBytes(*profile.EphemeralDiskMib)
		resources.DiskBytes = &disk
	}
	return resources, nil
}

// mibToBytes converts mebibytes to bytes; callers bound the input first.
func mibToBytes(mib int64) int64 { return mib << 20 }

// maxMib bounds a mebibyte value so the byte product stays positive int64.
const maxMib = (1 << 62) >> 20

// buildRules creates one Rule per source route, joining each route to a pool
// via its route definition (group + labels) or an explicit mapping override,
// and resolves its dispatch mode from the status mapping.
func buildRules(routing WorkflowRouting, policy CapacityPolicy, cfg MappingConfig, poolIDs map[string]string, ms int64) ([]domain.Rule, error) {
	if cfg.DefaultPool != "" {
		if _, ok := poolIDs[cfg.DefaultPool]; !ok {
			return nil, importErr(fileMapping, "", "default_pool",
				"pool %q is not a source route kind", cfg.DefaultPool)
		}
	}
	rules := make([]domain.Rule, 0, len(routing.Routes))
	for i := range routing.Routes {
		route := routing.Routes[i]
		path := fmt.Sprintf("routes[%d]", i)
		poolName, err := resolvePoolName(route, policy, cfg, poolIDs, path)
		if err != nil {
			return nil, err
		}
		profileName, ok := cfg.RouteProfiles[route.ID]
		if !ok {
			return nil, importErr(fileRouting, path, "id",
				"mapping config has no route_profiles entry for route %q", route.ID)
		}
		if _, ok := policy.Profiles[profileName]; !ok {
			return nil, importErr(fileRouting, path, "id",
				"mapping config route_profiles.%s references unknown capacity profile %q", route.ID, profileName)
		}
		mode, ok := cfg.RouteDispatch[route.ID]
		if !ok {
			mode, ok = cfg.StatusDispatch[route.Status]
		}
		if !ok {
			return nil, importErr(fileRouting, path, "status",
				"mapping config has no status_dispatch entry for status %q", route.Status)
		}
		poolID, ok := poolIDs[poolName]
		if !ok {
			return nil, importErr(fileRouting, path, "pool",
				"pool %q is not a source route kind", poolName)
		}
		profileID, err := deterministicID(domain.KindExecutionProfile, profileName, ms)
		if err != nil {
			return nil, err
		}
		id, err := deterministicID(domain.KindRule, route.ID, ms)
		if err != nil {
			return nil, err
		}
		rules = append(rules, domain.Rule{
			Envelope: envelope(id, ms),
			When: map[string]any{
				"route_id":        route.ID,
				"labels":          slices.Clone(route.Labels),
				"repositories":    slices.Clone(route.Repositories),
				"runner_group":    route.RunnerGroup,
				"runner_group_id": route.RunnerGroupID,
				"proof_runs":      slices.Clone(route.ProofRuns),
				"fallback_for":    route.FallbackFor,
				"trust_class":     route.TrustClass,
				"route_extras":    cloneExtras(route.Extra),
				"pool_metadata":   poolDefinitionMetadata(policy, poolName),
			},
			Then: map[string]any{
				"pool":          poolName,
				"profile":       profileName,
				"dispatch_mode": mode,
				"route_status":  route.Status,
				"plane_id":      route.PlaneID,
			},
			PoolID:           poolID,
			ApplyProfile:     profileID,
			AllowedIsolation: nonNil(cfg.AllowedIsolation),
			Weights:          cloneFloats(cfg.Weights),
			PsiThresholds:    cloneFloats(cfg.PsiThresholds),
			TierHysteresis:   cfg.TierHysteresis,
			Preemption:       cfg.Preemption,
			BurstBudgetRef:   cfg.BurstBudgetRef,
		})
	}
	return rules, nil
}

// resolvePoolName picks the pool for one route: explicit mapping override,
// then (group, labels) join against the source route definitions, then the
// configured default pool.
func resolvePoolName(route Route, policy CapacityPolicy, cfg MappingConfig, poolIDs map[string]string, path string) (string, error) {
	if name, ok := cfg.RoutePools[route.ID]; ok {
		if _, known := poolIDs[name]; !known {
			return "", importErr(fileMapping, "route_pools", route.ID,
				"pool %q is not a source route kind", name)
		}
		return name, nil
	}
	var matches []string
	for i := range policy.RouteDefinitions {
		def := policy.RouteDefinitions[i]
		if def.Group == route.RunnerGroup && slices.Equal(def.Labels, route.Labels) {
			matches = append(matches, def.Kind)
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		slices.Sort(matches)
		return "", importErr(fileRouting, path, "runner_group",
			"route %q matches multiple route definitions (%s); disambiguate via route_pools",
			route.ID, strings.Join(matches, ", "))
	}
	if cfg.DefaultPool != "" {
		if _, known := poolIDs[cfg.DefaultPool]; !known {
			return "", importErr(fileMapping, "", "default_pool",
				"pool %q is not a source route kind", cfg.DefaultPool)
		}
		return cfg.DefaultPool, nil
	}
	return "", importErr(fileRouting, path, "runner_group",
		"route %q matches no route definition and no route_pools override or default_pool is configured", route.ID)
}

// poolDefinitionMetadata returns a deep copy of the complete source route
// definition, preserving both typed governance fields and unconsumed extras on
// every joined rule.
func poolDefinitionMetadata(policy CapacityPolicy, poolName string) map[string]any {
	for i := range policy.RouteDefinitions {
		def := policy.RouteDefinitions[i]
		if def.Kind != poolName {
			continue
		}
		meta := cloneExtras(def.Extra)
		if meta == nil {
			meta = map[string]any{}
		}
		meta["kind"] = def.Kind
		meta["group"] = def.Group
		meta["labels"] = slices.Clone(def.Labels)
		meta["role"] = def.Role
		meta["authority"] = def.Authority
		meta["selection"] = def.Selection
		meta["resource_profile"] = def.ResourceProfile
		meta["architecture"] = def.Architecture
		meta["trust_class"] = def.TrustClass
		return meta
	}
	return nil
}

func cloneExtras(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAnyValue(v)
	}
	return out
}

func cloneAnySlice(s []any) []any {
	if s == nil {
		return nil
	}
	out := make([]any, len(s))
	for i, v := range s {
		out[i] = cloneAnyValue(v)
	}
	return out
}

func cloneAnyValue(v any) any {
	switch typed := v.(type) {
	case map[string]any:
		return cloneExtras(typed)
	case []any:
		return cloneAnySlice(typed)
	case map[string]string:
		return maps.Clone(typed)
	case []string:
		return slices.Clone(typed)
	default:
		return v
	}
}

func cloneFloats(m map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// nonNil clones items, mapping an empty source to an empty (non-null) JSON
// array so generated documents satisfy "must be present" schema rules.
func nonNil(items []string) []string {
	cloned := slices.Clone(items)
	if cloned == nil {
		return []string{}
	}
	return cloned
}

// envelope builds the shared identity block for an imported entity.
func envelope(id string, ms int64) domain.Envelope {
	at := time.UnixMilli(ms).UTC()
	return domain.Envelope{
		ID:            id,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     at,
		UpdatedAt:     at,
	}
}
