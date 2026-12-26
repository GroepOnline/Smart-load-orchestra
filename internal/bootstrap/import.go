package bootstrap

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Result is the lossless import output: the imported entity kinds in
// deterministic order plus the parsed sources for provenance.
type Result struct {
	AdapterTypes      []domain.AdapterType      `json:"adapter_types"`
	Pools             []domain.Pool             `json:"pools"`
	Systems           []domain.System           `json:"systems"`
	ExecutionProfiles []domain.ExecutionProfile `json:"execution_profiles"`
	Rules             []domain.Rule             `json:"rules"`

	Routing WorkflowRouting `json:"-"`
	Policy  CapacityPolicy  `json:"-"`
}

// Marshal renders the entities as deterministic JSON: slices are ordered by
// entity id and encoding/json sorts object keys, so repeated imports of
// identical sources produce byte-identical output.
func (r Result) Marshal() ([]byte, error) {
	slices.SortFunc(r.AdapterTypes, func(a, b domain.AdapterType) int { return strcmp(a.ID, b.ID) })
	slices.SortFunc(r.Pools, func(a, b domain.Pool) int { return strcmp(a.ID, b.ID) })
	slices.SortFunc(r.Systems, func(a, b domain.System) int { return strcmp(a.ID, b.ID) })
	slices.SortFunc(r.ExecutionProfiles, func(a, b domain.ExecutionProfile) int { return strcmp(a.ID, b.ID) })
	slices.SortFunc(r.Rules, func(a, b domain.Rule) int { return strcmp(a.ID, b.ID) })
	return json.MarshalIndent(r, "", "  ")
}

func strcmp(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// Import maps the source inventory documents into Layer-1 domain entities
// using the supplied mapping configuration. at is the explicit import
// timestamp (must be UTC); it seeds every envelope, keeping output
// deterministic. All failures name the file, JSON path and field.
func Import(routingData, policyData, mappingData []byte, at time.Time) (Result, error) {
	ms, err := unixMilliUTC(at)
	if err != nil {
		return Result{}, err
	}
	routing, err := ParseWorkflowRouting(routingData)
	if err != nil {
		return Result{}, err
	}
	policy, err := ParseCapacityPolicy(policyData)
	if err != nil {
		return Result{}, err
	}
	cfg, err := LoadMappingConfig(mappingData)
	if err != nil {
		return Result{}, err
	}
	if err := validateMappingCoverage(routing, policy, cfg); err != nil {
		return Result{}, err
	}

	adapters, err := buildAdapterTypes(cfg, ms)
	if err != nil {
		return Result{}, err
	}
	poolIDs, pools, err := buildPools(policy, cfg, ms)
	if err != nil {
		return Result{}, err
	}
	systems, err := buildSystems(policy, cfg, poolIDs, ms)
	if err != nil {
		return Result{}, err
	}
	profiles, err := buildExecutionProfiles(policy, cfg, ms)
	if err != nil {
		return Result{}, err
	}
	rules, err := buildRules(routing, policy, cfg, poolIDs, ms)
	if err != nil {
		return Result{}, err
	}
	return Result{
		AdapterTypes:      adapters,
		Pools:             pools,
		Systems:           systems,
		ExecutionProfiles: profiles,
		Rules:             rules,
		Routing:           routing,
		Policy:            policy,
	}, nil
}

// validateMappingCoverage rejects stale or accidental mapping entries that do
// not refer to the exact source inventory being imported. Missing entries are
// checked where entities are built; this check closes the opposite direction so
// an old route/profile/pool name cannot hide silently in a hand-maintained file.
func validateMappingCoverage(routing WorkflowRouting, policy CapacityPolicy, cfg MappingConfig) error {
	routeIDs := map[string]bool{}
	for _, route := range routing.Routes {
		routeIDs[route.ID] = true
	}
	for _, id := range slices.Sorted(maps.Keys(cfg.RouteProfiles)) {
		if !routeIDs[id] {
			return importErr(fileMapping, fmt.Sprintf("route_profiles.%s", id), "", "unknown route id in workflow routing")
		}
	}
	for _, id := range slices.Sorted(maps.Keys(cfg.RoutePools)) {
		if !routeIDs[id] {
			return importErr(fileMapping, fmt.Sprintf("route_pools.%s", id), "", "unknown route id in workflow routing")
		}
	}
	for _, id := range slices.Sorted(maps.Keys(cfg.RouteDispatch)) {
		if !routeIDs[id] {
			return importErr(fileMapping, fmt.Sprintf("route_dispatch.%s", id), "", "unknown route id in workflow routing")
		}
	}
	routeKinds := map[string]bool{}
	for _, def := range policy.RouteDefinitions {
		routeKinds[def.Kind] = true
	}
	for _, kind := range slices.Sorted(maps.Keys(cfg.PoolTiers)) {
		if !routeKinds[kind] {
			return importErr(fileMapping, fmt.Sprintf("pool_tiers.%s", kind), "", "unknown route kind in capacity policy")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.ProfileBindings)) {
		if _, ok := policy.Profiles[name]; !ok {
			return importErr(fileMapping, fmt.Sprintf("profile_bindings.%s", name), "", "unknown capacity profile")
		}
	}
	return nil
}

// ConfigBundle is the canonical control-plane configuration transfer shape
// for the entity subset produced by Import.
type ConfigBundle struct {
	Resources []json.RawMessage `json:"resources"`
}

// MarshalConfigBundle renders imported entities in control-plane ConfigBundle
// order. Adapter types precede pools, systems, execution profiles and rules so
// every local reference introduced by this import appears before its consumer.
func (r Result) MarshalConfigBundle() ([]byte, error) {
	if _, err := r.Marshal(); err != nil {
		return nil, fmt.Errorf("canonicalize import result: %w", err)
	}
	resources := make([]json.RawMessage, 0, len(r.AdapterTypes)+len(r.Pools)+len(r.Systems)+len(r.ExecutionProfiles)+len(r.Rules))
	appendResource := func(value any) error {
		raw, err := json.Marshal(value)
		if err != nil {
			return fmt.Errorf("marshal config bundle resource: %w", err)
		}
		resources = append(resources, json.RawMessage(raw))
		return nil
	}
	for _, adapter := range r.AdapterTypes {
		if err := appendResource(adapter); err != nil {
			return nil, err
		}
	}
	for _, pool := range r.Pools {
		if err := appendResource(pool); err != nil {
			return nil, err
		}
	}
	for _, system := range r.Systems {
		if err := appendResource(system); err != nil {
			return nil, err
		}
	}
	for _, profile := range r.ExecutionProfiles {
		if err := appendResource(profile); err != nil {
			return nil, err
		}
	}
	for _, rule := range r.Rules {
		if err := appendResource(rule); err != nil {
			return nil, err
		}
	}
	return json.MarshalIndent(ConfigBundle{Resources: resources}, "", "  ")
}
