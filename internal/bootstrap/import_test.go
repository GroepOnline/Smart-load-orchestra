package bootstrap_test

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// importTime mirrors the canonical inventory's latest_partial_refresh_at so
// the committed fixtures are reproducible without wall-clock time.
var importTime = time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func importCanonical(t *testing.T) bootstrap.Result {
	t.Helper()
	result, err := bootstrap.Import(
		readFixture(t, "workflow-routing.json"),
		readFixture(t, "dynamic-ci-capacity-policy.json"),
		readFixture(t, "bootstrap-mapping.json"),
		importTime,
	)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestCIRunnersBootstrapMappingIsExplicitSeed(t *testing.T) {
	raw, err := os.ReadFile("../../configs/ci-runners/bootstrap-mapping.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := bootstrap.LoadMappingConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	wantDispatch := map[string]string{
		"active_proven":               "live",
		"admitted_unproven":           "canary",
		"blocked_subscription_warned": "shadow",
		"configured_unproven":         "shadow",
		"planned_not_live":            "shadow",
	}
	for status, want := range wantDispatch {
		if cfg.StatusDispatch[status] != want {
			t.Errorf("status_dispatch.%s=%q, want %q", status, cfg.StatusDispatch[status], want)
		}
	}
	for name, binding := range cfg.ProfileBindings {
		if binding.Status != "pending" {
			t.Errorf("profile_bindings.%s.status=%q, want pending until real system registration", name, binding.Status)
		}
	}
	for _, route := range []string{
		"commander-general-ci",
		"commander-general-ci-fallback",
		"generic-private-ci",
		"commander-release-publish",
		"cheffactory-full-publisher",
		"company-deploy",
		"vault-docker-ci",
	} {
		if cfg.RouteProfiles[route] == "" {
			t.Errorf("route_profiles missing %s", route)
		}
	}
	for _, route := range []string{"commander-general-ci", "commander-release-publish", "company-deploy", "cheffactory-full-publisher", "vault-docker-ci"} {
		if cfg.RouteDispatch[route] != "shadow" {
			t.Errorf("route_dispatch.%s=%q, want shadow quarantine", route, cfg.RouteDispatch[route])
		}
	}
}

func TestImportCanonicalSources(t *testing.T) {
	result := importCanonical(t)
	if len(result.AdapterTypes) != 3 {
		t.Errorf("adapter types = %d, want 3", len(result.AdapterTypes))
	}
	if len(result.Pools) != 7 {
		t.Errorf("pools = %d, want 7", len(result.Pools))
	}
	if len(result.Systems) != 4 {
		t.Errorf("systems = %d, want 4", len(result.Systems))
	}
	if len(result.ExecutionProfiles) != 4 {
		t.Errorf("execution profiles = %d, want 4", len(result.ExecutionProfiles))
	}
	if len(result.Rules) != 7 {
		t.Errorf("rules = %d, want 7", len(result.Rules))
	}
	adapterIDs := map[string]bool{}
	for _, adapter := range result.AdapterTypes {
		adapterIDs[adapter.ID] = true
		if err := adapter.Validate(); err != nil {
			t.Errorf("adapter type %s: %v", adapter.ID, err)
		}
	}
	for _, pool := range result.Pools {
		if err := pool.Validate(); err != nil {
			t.Errorf("pool %s: %v", pool.ID, err)
		}
	}
	for _, system := range result.Systems {
		if !adapterIDs[system.AdapterTypeID] {
			t.Errorf("system %s references missing adapter type %s", system.ID, system.AdapterTypeID)
		}
		if err := system.Validate(); err != nil {
			t.Errorf("system %s: %v", system.ID, err)
		}
	}
	profileIDs := map[string]bool{}
	for i := range result.ExecutionProfiles {
		profile := &result.ExecutionProfiles[i]
		profileIDs[profile.ID] = true
		if err := profile.Validate(); err != nil {
			t.Errorf("execution profile %s: %v", profile.ID, err)
		}
	}
	for i := range result.Rules {
		if !profileIDs[result.Rules[i].ApplyProfile] {
			t.Errorf("rule %s references missing execution profile %s", result.Rules[i].ID, result.Rules[i].ApplyProfile)
		}
		if err := result.Rules[i].Validate(); err != nil {
			t.Errorf("rule %s: %v", result.Rules[i].ID, err)
		}
	}
}

func TestImportIsDeterministic(t *testing.T) {
	first, err := importCanonical(t).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	second, err := importCanonical(t).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Fatal("repeated imports produced different bytes")
	}
	if !strings.Contains(string(first), `"pools"`) {
		t.Fatal("marshal output is missing pools")
	}
}

func TestImportLosslessMapping(t *testing.T) {
	result := importCanonical(t)
	routing, err := bootstrap.ParseWorkflowRouting(readFixture(t, "workflow-routing.json"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := bootstrap.ParseCapacityPolicy(readFixture(t, "dynamic-ci-capacity-policy.json"))
	if err != nil {
		t.Fatal(err)
	}

	// Every source route is fully captured in its rule: id, status, trust
	// class, group, repositories and labels, plus every unconsumed field.
	for _, route := range routing.Routes {
		rule := findRule(t, result, route.ID)
		if got := rule.Then["route_status"]; got != route.Status {
			t.Errorf("route %s: route_status %v, want %s", route.ID, got, route.Status)
		}
		if got := rule.When["trust_class"]; got != route.TrustClass {
			t.Errorf("route %s: trust_class %v, want %s", route.ID, got, route.TrustClass)
		}
		if got := rule.When["runner_group"]; got != route.RunnerGroup {
			t.Errorf("route %s: runner_group %v, want %s", route.ID, got, route.RunnerGroup)
		}
		if got := rule.When["runner_group_id"]; !reflect.DeepEqual(got, route.RunnerGroupID) {
			t.Errorf("route %s: runner_group_id %#v, want %#v", route.ID, got, route.RunnerGroupID)
		}
		if got := rule.When["proof_runs"]; !reflect.DeepEqual(got, route.ProofRuns) {
			t.Errorf("route %s: proof_runs %#v, want %#v", route.ID, got, route.ProofRuns)
		}
		if got := rule.When["fallback_for"]; !reflect.DeepEqual(got, route.FallbackFor) {
			t.Errorf("route %s: fallback_for %#v, want %#v", route.ID, got, route.FallbackFor)
		}
		repos := toStrings(t, rule.When["repositories"])
		if len(repos) != len(route.Repositories) {
			t.Errorf("route %s: captured %d repositories, want %d", route.ID, len(repos), len(route.Repositories))
		}
		labels := toStrings(t, rule.When["labels"])
		if len(labels) != len(route.Labels) {
			t.Errorf("route %s: captured %d labels, want %d", route.ID, len(labels), len(route.Labels))
		}
		for _, label := range route.Labels {
			if !contains(labels, label) {
				t.Errorf("route %s: label %q not captured", route.ID, label)
			}
		}
		if route.PlaneID != nil {
			got, ok := rule.Then["plane_id"].(*string)
			if !ok || got == nil || *got != *route.PlaneID {
				t.Errorf("route %s: plane_id %v, want %s", route.ID, rule.Then["plane_id"], *route.PlaneID)
			}
		}
		for key := range route.Extra {
			extras, ok := rule.When["route_extras"].(map[string]any)
			if !ok {
				t.Fatalf("route %s: route_extras is not an object", route.ID)
			}
			if _, ok := extras[key]; !ok {
				t.Errorf("route %s: unconsumed source field %q not captured", route.ID, key)
			}
		}
	}

	// Explicit regression checks for unconsumed fields that must be preserved in Extra.
	for _, want := range []struct {
		routeID string
		count   int
	}{
		{routeID: "route-live-fallback", count: 1},
		{routeID: "route-live-shared", count: 3},
	} {
		rule := findRule(t, result, want.routeID)
		extras, ok := rule.When["route_extras"].(map[string]any)
		if !ok {
			t.Fatalf("%s: route_extras missing", want.routeID)
		}
		admissions, ok := extras["post_snapshot_admissions"].([]any)
		if !ok || len(admissions) != want.count {
			t.Errorf("%s: post_snapshot_admissions = %T (len %d), want len %d", want.routeID, extras["post_snapshot_admissions"], len(admissions), want.count)
		}
	}
	for _, profileName := range []string{"rust-heavy", "experiment"} {
		notes, ok := result.Policy.Profiles[profileName].Extra["notes"].(string)
		if !ok || notes == "" {
			t.Errorf("profile %q: Extra[notes] = %v, want non-empty string", profileName, result.Policy.Profiles[profileName].Extra["notes"])
		}
	}
	var nativeSource any
	for _, def := range result.Policy.RouteDefinitions {
		if def.Kind == "oci_arc_native" {
			nativeSource = def.Extra["source"]
			break
		}
	}
	if nativeSource != "scripts/render_example_scaleset.py" {
		t.Errorf("route definition oci_arc_native Extra[source] = %v, want scripts/render_example_scaleset.py", nativeSource)
	}

	// Every route definition kind becomes a pool name.
	poolNames := map[string]bool{}
	for _, pool := range result.Pools {
		poolNames[pool.Name] = true
	}
	for _, def := range policy.RouteDefinitions {
		if !poolNames[def.Kind] {
			t.Errorf("route definition kind %q has no pool", def.Kind)
		}
	}

	// Every capacity profile becomes a system with faithful resources; a
	// system is matched to its profile by its resource signature.
	for name, profile := range policy.Profiles {
		var found *domain.System
		for i := range result.Systems {
			system := &result.Systems[i]
			if system.Resources.CPUMillis != profile.CPUMillis ||
				system.Resources.MemoryBytes != profile.MemoryMib<<20 ||
				system.MaxConcurrency != profile.Slots ||
				len(system.Capabilities) != len(profile.RequiredCapabilities) {
				continue
			}
			found = system
			break
		}
		if found == nil {
			t.Errorf("profile %q has no system", name)
			continue
		}
		if len(found.Capabilities) != len(profile.RequiredCapabilities) {
			t.Errorf("profile %s: capabilities %d, want %d", name, len(found.Capabilities), len(profile.RequiredCapabilities))
		}
		for _, capability := range profile.RequiredCapabilities {
			if !contains(found.Capabilities, capability) {
				t.Errorf("profile %s: capability %q not captured", name, capability)
			}
		}
		if profile.EphemeralDiskMib != nil {
			if found.Resources.DiskBytes == nil || *found.Resources.DiskBytes != *profile.EphemeralDiskMib<<20 {
				t.Errorf("profile %s: disk bytes not captured", name)
			}
		}
	}
}

func findRule(t *testing.T, result bootstrap.Result, routeID string) domain.Rule {
	t.Helper()
	for i := range result.Rules {
		if result.Rules[i].When["route_id"] == routeID {
			return result.Rules[i]
		}
	}
	t.Fatalf("no rule carries route %q", routeID)
	return domain.Rule{}
}

func toStrings(t *testing.T, value any) []string {
	t.Helper()
	switch items := value.(type) {
	case []string:
		return items
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			out = append(out, item.(string))
		}
		return out
	default:
		t.Fatalf("value %v is not a string list", value)
		return nil
	}
}

func contains(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func TestDispatchModes(t *testing.T) {
	result := importCanonical(t)
	routing, err := bootstrap.ParseWorkflowRouting(readFixture(t, "workflow-routing.json"))
	if err != nil {
		t.Fatal(err)
	}
	modes := map[string]bool{}
	for _, route := range routing.Routes {
		rule := findRule(t, result, route.ID)
		mode, ok := rule.Then["dispatch_mode"].(string)
		if !ok {
			t.Fatalf("route %s: dispatch_mode is not a string", route.ID)
		}
		modes[mode] = true
	}
	for _, want := range []string{"shadow", "canary", "live"} {
		if !modes[want] {
			t.Errorf("dispatch mode %q not exercised by the canonical inventory", want)
		}
	}
}

func TestImportAltVariant(t *testing.T) {
	// The alt inventory carries the blocked publisher route; the importer
	// must accept both source variants.
	_, err := bootstrap.Import(
		readFixture(t, "workflow-routing-alt.json"),
		readFixture(t, "dynamic-ci-capacity-policy.json"),
		readFixture(t, "bootstrap-mapping.json"),
		importTime,
	)
	if err != nil {
		t.Fatalf("alt routing variant: %v", err)
	}
}

func mustReplace(t *testing.T, src, old, newVal string) string {
	t.Helper()
	out := strings.Replace(src, old, newVal, 1)
	if out == src {
		t.Fatalf("anchor %q not found", old)
	}
	return out
}

func TestImportRejectsInvalidInput(t *testing.T) {
	routing := readFixture(t, "workflow-routing.json")
	policy := readFixture(t, "dynamic-ci-capacity-policy.json")
	mapping := readFixture(t, "bootstrap-mapping.json")

	dupPolicy := mustReplace(t, string(policy), `"route_definitions": [`,
		`"route_definitions": [{"kind": "oci_arc_generic_dup", "group": "example-ephemeral-b", "labels": ["example-oci-b"], "role": "dup", "authority": "NOT_ADMITTED", "selection": "dup"},`)
	dupMapping := mustReplace(t, string(mapping), `"external": [{"tier": 1, "placement": "spread"}],`,
		`"external": [{"tier": 1, "placement": "spread"}], "oci_arc_generic_dup": [{"tier": 1, "placement": "spread"}],`)
	dupMappingWithDefault := mustReplace(t, dupMapping, `"tier_hysteresis": 0.1,`,
		`"default_pool": "external", "tier_hysteresis": 0.1,`)

	tests := []struct {
		name     string
		routing  []byte
		policy   []byte
		mapping  []byte
		at       time.Time
		wantFile string
		wantPath string
		wantIn   string
		wantF    string
		wantAll  []string
	}{
		{
			name:    "malformed routing json",
			routing: []byte("{"),
			policy:  policy,
			mapping: mapping,
			at:      importTime,
			wantIn:  "workflow-routing.json",
			wantF:   "",
		},
		{
			name:    "duplicate route id",
			routing: []byte(strings.Replace(string(routing), `"id": "route-deploy-reserved"`, `"id": "route-live-primary"`, 1)),
			policy:  policy,
			mapping: mapping,
			at:      importTime,
			wantIn:  "workflow-routing.json",
			wantF:   "id",
		},
		{
			name:    "unmapped route status",
			routing: []byte(strings.Replace(string(routing), `"status": "admitted_unproven"`, `"status": "mystery_status"`, 1)),
			policy:  policy,
			mapping: mapping,
			at:      importTime,
			wantIn:  "status_dispatch",
			wantF:   "",
		},
		{
			name:    "extra route profile entry",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"route_profiles": {`, `"route_profiles": {
    "route-removed": "medium",`, 1)),
			at:     importTime,
			wantIn: "unknown route id",
			wantF:  "",
		},
		{
			name:    "extra pool tier entry",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"pool_tiers": {`, `"pool_tiers": {
    "pool_removed": [{"tier": 1, "placement": "spread"}],`, 1)),
			at:     importTime,
			wantIn: "unknown route kind",
			wantF:  "",
		},
		{
			name:    "extra profile binding entry",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"profile_bindings": {`, `"profile_bindings": {
    "profile_removed": {"pool": "external", "tier": 1, "status": "pending", "adapter": "node-daemon", "trust_policy": "UNTRUSTED_GENERIC", "handoff_modes": ["jit_ephemeral"], "supported_isolation": ["oci_arc_partial_pod"], "labels": ["x"], "timeout_sec": 60, "cache_policy": "none", "allowed_secret_refs": []},`, 1)),
			at:     importTime,
			wantIn: "unknown capacity profile",
			wantF:  "",
		},
		{
			name:    "extra route dispatch entry",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"status_dispatch": {`, `"route_dispatch": {"route-removed": "shadow"},
  "status_dispatch": {`, 1)),
			at:     importTime,
			wantIn: "unknown route id",
			wantF:  "",
		},
		{
			name:    "invalid route dispatch mode",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"status_dispatch": {`, `"route_dispatch": {"route-live-primary": "stealth"},
  "status_dispatch": {`, 1)),
			at:     importTime,
			wantIn: "invalid dispatch mode",
			wantF:  "",
		},
		{
			name:    "route without resolvable pool",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"route-publish-pending": "external",`, "", 1)),
			at:      importTime,
			wantIn:  "matches no route definition",
			wantF:   "",
		},
		{
			name:    "route without profile assignment",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"route-deploy-reserved": "light"`, `"route-deploy-reserved-x": "light"`, 1)),
			at:      importTime,
			wantIn:  "route_profiles",
			wantF:   "",
		},
		{
			name:    "route profile missing from capacity policy",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"route-live-primary": "medium"`, `"route-live-primary": "does-not-exist"`, 1)),
			at:      importTime,
			wantIn:  "references unknown capacity profile",
			wantF:   "id",
		},
		{
			name:    "missing pool tiers",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"external": [{"tier": 1, "placement": "spread"}],`, `"external-x": [{"tier": 1, "placement": "spread"}],`, 1)),
			at:      importTime,
			wantIn:  "pool_tiers",
			wantF:   "",
		},
		{
			name:    "missing profile binding",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"experiment": {`, `"experiment-x": {`, 1)),
			at:      importTime,
			wantIn:  "profile_bindings",
			wantF:   "",
		},
		{
			name:    "profile bound to unknown pool",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"pool": "oci_arc_native"`, `"pool": "nowhere"`, 1)),
			at:      importTime,
			wantIn:  "is not a source route kind",
			wantF:   "pool",
		},
		{
			name:    "invalid placement",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"placement": "binpack"`, `"placement": "packed"`, 1)),
			at:      importTime,
			wantIn:  "invalid placement",
			wantF:   "placement",
		},
		{
			name:    "invalid dispatch mode",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"planned_not_live": "shadow"`, `"planned_not_live": "stealth"`, 1)),
			at:      importTime,
			wantIn:  "invalid dispatch mode",
			wantF:   "",
		},
		{
			name:    "invalid adapter name",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"adapter": "moby-rootless"`, `"adapter": "hyperd"`, 1)),
			at:      importTime,
			wantIn:  "invalid adapter name",
			wantF:   "adapter",
		},
		{
			name:    "invalid system status",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"status": "pending"`, `"status": "primed"`, 1)),
			at:      importTime,
			wantIn:  "invalid system status",
			wantF:   "status",
		},
		{
			name:    "invalid handoff mode",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"handoff_modes": ["jit_ephemeral"]`, `"handoff_modes": ["teleport"]`, 1)),
			at:      importTime,
			wantIn:  "handoff_modes",
			wantF:   "",
		},
		{
			name:    "missing source timestamp",
			routing: routing,
			policy:  policy,
			mapping: mapping,
			at:      time.Time{},
			wantIn:  "must not be zero",
			wantF:   "",
		},
		{
			name:    "non-utc timestamp",
			routing: routing,
			policy:  policy,
			mapping: mapping,
			at:      time.Date(2026, 11, 3, 6, 6, 43, 0, time.FixedZone("CET", 3600)),
			wantIn:  "must be UTC",
			wantF:   "",
		},
		{
			name:    "memory overflow",
			routing: routing,
			policy:  []byte(strings.Replace(string(policy), `"memory_mib": 8192`, `"memory_mib": 4503599627370496`, 1)),
			mapping: mapping,
			at:      importTime,
			wantIn:  "overflows the byte domain",
			wantF:   "memory_mib",
		},
		{
			name:    "malformed capacity policy",
			routing: routing,
			policy:  []byte("[]"),
			mapping: mapping,
			at:      importTime,
			wantIn:  "dynamic-ci-capacity-policy.json",
			wantF:   "",
		},
		{
			name:    "capacity policy without profiles",
			routing: routing,
			policy:  []byte(`{"schema_version":1,"as_of_utc":"2026-01-01T00:00:00Z","profiles":{},"route_definitions":[]}`),
			mapping: mapping,
			at:      importTime,
			wantIn:  "at least one profile is required",
			wantF:   "",
		},
		{
			name:    "unknown mapping field",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"preemption": false`, `"preemption": false, "route_dispacth": {}`, 1)),
			at:      importTime,
			wantIn:  "unknown field",
			wantF:   "",
		},
		{
			name:    "malformed mapping",
			routing: routing,
			policy:  policy,
			mapping: []byte("["),
			at:      importTime,
			wantIn:  "bootstrap-mapping.json",
			wantF:   "",
		},
		{
			name:    "unsupported source schema version",
			routing: []byte(strings.Replace(string(routing), `"schema_version": 1`, `"schema_version": 2`, 1)),
			policy:  policy,
			mapping: mapping,
			at:      importTime,
			wantIn:  "unsupported source schema_version",
			wantF:   "",
		},
		{
			name:    "route_pools override to unknown pool",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"route-publish-pending": "external"`, `"route-publish-pending": "nowhere"`, 1)),
			at:      importTime,
			wantIn:  `bootstrap-mapping.json: route_pools.route-publish-pending: pool "nowhere" is not a source route kind`,
			wantF:   "route-publish-pending",
		},
		{
			name:    "default_pool fallback to unknown pool",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(
				strings.Replace(string(mapping), `"route-publish-pending": "external",`, "", 1),
				`"tier_hysteresis": 0.1,`,
				`"default_pool": "nowhere", "tier_hysteresis": 0.1,`,
				1,
			)),
			at:     importTime,
			wantIn: `bootstrap-mapping.json: default_pool: pool "nowhere" is not a source route kind`,
			wantF:  "default_pool",
		},
		{
			name:    "eager unknown default_pool",
			routing: routing,
			policy:  policy,
			mapping: []byte(strings.Replace(string(mapping), `"tier_hysteresis": 0.1,`, `"default_pool": "nowhere", "tier_hysteresis": 0.1,`, 1)),
			at:      importTime,
			wantIn:  `bootstrap-mapping.json: default_pool: pool "nowhere" is not a source route kind`,
			wantF:   "default_pool",
		},
		{
			name:    "ephemeral disk overflow",
			routing: routing,
			policy:  []byte(strings.Replace(string(policy), `"ephemeral_disk_mib": 20480`, `"ephemeral_disk_mib": 4503599627370496`, 1)),
			mapping: mapping,
			at:      importTime,
			wantIn:  "dynamic-ci-capacity-policy.json: profiles.rust-heavy.ephemeral_disk_mib: value 4503599627370496 overflows the byte domain",
			wantF:   "ephemeral_disk_mib",
		},
		{
			name:     "conflicting route definitions without route_pools override",
			routing:  routing,
			policy:   []byte(dupPolicy),
			mapping:  []byte(dupMapping),
			at:       importTime,
			wantFile: "workflow-routing.json",
			wantPath: "routes[1]",
			wantIn:   "matches multiple route definitions",
			wantF:    "runner_group",
			wantAll:  []string{"oci_arc_generic", "oci_arc_generic_dup"},
		},
		{
			name:     "conflicting route definitions with default_pool configured",
			routing:  routing,
			policy:   []byte(dupPolicy),
			mapping:  []byte(dupMappingWithDefault),
			at:       importTime,
			wantFile: "workflow-routing.json",
			wantPath: "routes[1]",
			wantIn:   "matches multiple route definitions",
			wantF:    "runner_group",
			wantAll:  []string{"oci_arc_generic", "oci_arc_generic_dup"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := bootstrap.Import(tt.routing, tt.policy, tt.mapping, tt.at)
			if err == nil {
				t.Fatal("import succeeded, want failure")
			}
			var importErr *bootstrap.ImportError
			if !errors.As(err, &importErr) {
				t.Fatalf("error %T is not *bootstrap.ImportError: %v", err, err)
			}
			if tt.wantFile != "" && importErr.File != tt.wantFile {
				t.Errorf("error file = %q, want %q", importErr.File, tt.wantFile)
			}
			if tt.wantPath != "" && importErr.Path != tt.wantPath {
				t.Errorf("error path = %q, want %q", importErr.Path, tt.wantPath)
			}
			if tt.wantIn != "" && !strings.Contains(err.Error(), tt.wantIn) {
				t.Errorf("error %q does not mention %q", err.Error(), tt.wantIn)
			}
			for _, want := range tt.wantAll {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err.Error(), want)
				}
			}
			if tt.wantF != "" && importErr.Field != tt.wantF {
				t.Errorf("error field = %q, want %q", importErr.Field, tt.wantF)
			}
		})
	}
}

func TestImportErrorFormatting(t *testing.T) {
	tests := []struct {
		name string
		err  *bootstrap.ImportError
		want string
	}{
		{
			name: "path and field joined with dot",
			err:  &bootstrap.ImportError{File: "workflow-routing.json", Path: "routes[3]", Field: "id", Issue: "must not be empty"},
			want: "bootstrap import: workflow-routing.json: routes[3].id: must not be empty",
		},
		{
			name: "dotted profile path and field",
			err:  &bootstrap.ImportError{File: "dynamic-ci-capacity-policy.json", Path: "profiles.x", Field: "memory_mib", Issue: "must be >= 1"},
			want: "bootstrap import: dynamic-ci-capacity-policy.json: profiles.x.memory_mib: must be >= 1",
		},
		{
			name: "trailing dot on path is normalized",
			err:  &bootstrap.ImportError{File: "workflow-routing.json", Path: "routes[3].", Field: "id", Issue: "must not be empty"},
			want: "bootstrap import: workflow-routing.json: routes[3].id: must not be empty",
		},
		{
			name: "bracket field has no extra dot",
			err:  &bootstrap.ImportError{File: "workflow-routing.json", Path: "routes", Field: "[3]", Issue: "invalid route"},
			want: "bootstrap import: workflow-routing.json: routes[3]: invalid route",
		},
		{
			name: "empty path with field",
			err:  &bootstrap.ImportError{File: "bootstrap-mapping.json", Path: "", Field: "default_pool", Issue: `pool "nowhere" is not a source route kind`},
			want: `bootstrap import: bootstrap-mapping.json: default_pool: pool "nowhere" is not a source route kind`,
		},
		{
			name: "empty path and empty field with file",
			err:  &bootstrap.ImportError{File: "timestamp", Path: "", Field: "", Issue: "import timestamp must not be zero"},
			want: "bootstrap import: timestamp: import timestamp must not be zero",
		},
		{
			name: "all location fields empty",
			err:  &bootstrap.ImportError{Issue: "something failed"},
			want: "bootstrap import: something failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRouteDispatchOverridesStatusDefault(t *testing.T) {
	routing := readFixture(t, "workflow-routing.json")
	policy := readFixture(t, "dynamic-ci-capacity-policy.json")
	mapping := string(readFixture(t, "bootstrap-mapping.json"))
	mapping = strings.Replace(mapping, `"status_dispatch": {`, `"route_dispatch": {"route-live-primary": "shadow"},
  "status_dispatch": {`, 1)
	res, err := bootstrap.Import(routing, policy, []byte(mapping), importTime)
	if err != nil {
		t.Fatal(err)
	}
	if got := findRule(t, res, "route-live-primary").Then["dispatch_mode"]; got != "shadow" {
		t.Errorf("route-live-primary dispatch_mode=%v, want shadow", got)
	}
	if got := findRule(t, res, "route-live-fallback").Then["dispatch_mode"]; got != "live" {
		t.Errorf("route-live-fallback dispatch_mode=%v, want status default live", got)
	}
}

func TestDefaultPoolFallbackAndPoolMetadataSource(t *testing.T) {
	routing := readFixture(t, "workflow-routing.json")
	policy := readFixture(t, "dynamic-ci-capacity-policy.json")
	mapping := string(readFixture(t, "bootstrap-mapping.json"))

	// Drop route-publish-pending override and fall back via valid default_pool.
	withoutOverride := strings.Replace(mapping, `"route-publish-pending": "external",`, "", 1)
	if withoutOverride == mapping {
		t.Fatal("route-publish-pending anchor not found")
	}
	withDefault := strings.Replace(withoutOverride, `"tier_hysteresis": 0.1,`, `"default_pool": "external", "tier_hysteresis": 0.1,`, 1)
	if withDefault == withoutOverride {
		t.Fatal("tier_hysteresis anchor not found")
	}
	res, err := bootstrap.Import(routing, policy, []byte(withDefault), importTime)
	if err != nil {
		t.Fatalf("valid default_pool fallback failed: %v", err)
	}
	rule := findRule(t, res, "route-publish-pending")
	if rule.PoolID == "" {
		t.Fatal("fallback rule has empty PoolID")
	}
	if rule.Then["pool"] != "external" {
		t.Errorf("fallback rule pool = %v, want external", rule.Then["pool"])
	}
	if err := rule.Validate(); err != nil {
		t.Fatalf("fallback rule invalid: %v", err)
	}

	// Route mapped to oci_arc_native preserves RouteDefinition.Extra["source"] in pool_metadata.
	withNative := strings.Replace(mapping, `"route-publish-pending": "external",`, `"route-publish-pending": "oci_arc_native",`, 1)
	resNative, err := bootstrap.Import(routing, policy, []byte(withNative), importTime)
	if err != nil {
		t.Fatalf("oci_arc_native override failed: %v", err)
	}
	nativeRule := findRule(t, resNative, "route-publish-pending")
	meta, ok := nativeRule.When["pool_metadata"].(map[string]any)
	if !ok {
		t.Fatalf("pool_metadata is %T, want map[string]any", nativeRule.When["pool_metadata"])
	}
	if meta["source"] != "scripts/render_example_scaleset.py" {
		t.Errorf("pool_metadata[source] = %v, want scripts/render_example_scaleset.py", meta["source"])
	}
	if meta["authority"] != "NOT_ADMITTED_UNTIL_EXACT_HEAD_RUNTIME_JOB_CANARY" {
		t.Errorf("pool_metadata[authority] = %v, want exact source authority", meta["authority"])
	}
	if meta["role"] != "proposed_native_rust_x64" {
		t.Errorf("pool_metadata[role] = %v, want exact source role", meta["role"])
	}
}

func TestConflictingRouteDefinitionsDisambiguatedByRoutePools(t *testing.T) {
	routing := readFixture(t, "workflow-routing.json")
	policy := string(readFixture(t, "dynamic-ci-capacity-policy.json"))
	mapping := string(readFixture(t, "bootstrap-mapping.json"))

	dupPolicy := mustReplace(t, policy, `"route_definitions": [`,
		`"route_definitions": [{"kind": "oci_arc_generic_dup", "group": "example-ephemeral-b", "labels": ["example-oci-b"], "role": "dup", "authority": "NOT_ADMITTED", "selection": "dup"},`)
	disambiguated := mustReplace(t, mapping, `"external": [{"tier": 1, "placement": "spread"}],`,
		`"external": [{"tier": 1, "placement": "spread"}], "oci_arc_generic_dup": [{"tier": 1, "placement": "spread"}],`)
	disambiguated = mustReplace(t, disambiguated, `"route_pools": {`,
		`"route_pools": {"route-live-fallback": "oci_arc_generic", "route-live-shared": "oci_arc_generic_dup",`)

	res, err := bootstrap.Import(routing, []byte(dupPolicy), []byte(disambiguated), importTime)
	if err != nil {
		t.Fatalf("disambiguated import failed: %v", err)
	}
	if got := findRule(t, res, "route-live-fallback").Then["pool"]; got != "oci_arc_generic" {
		t.Errorf("route-live-fallback pool = %v, want oci_arc_generic", got)
	}
	if got := findRule(t, res, "route-live-shared").Then["pool"]; got != "oci_arc_generic_dup" {
		t.Errorf("route-live-shared pool = %v, want oci_arc_generic_dup", got)
	}
	for _, pool := range res.Pools {
		if err := pool.Validate(); err != nil {
			t.Errorf("pool %s invalid: %v", pool.ID, err)
		}
	}
	for _, sys := range res.Systems {
		if err := sys.Validate(); err != nil {
			t.Errorf("system %s invalid: %v", sys.ID, err)
		}
	}
	for i := range res.Rules {
		if err := res.Rules[i].Validate(); err != nil {
			t.Errorf("rule %s invalid: %v", res.Rules[i].ID, err)
		}
	}
}

func TestRuleExtrasImmutability(t *testing.T) {
	routing := readFixture(t, "workflow-routing.json")
	policy := mustReplace(t, string(readFixture(t, "dynamic-ci-capacity-policy.json")),
		`"kind": "oci_arc_generic",`,
		`"kind": "oci_arc_generic", "extra_top": "orig", "extra_obj": {"nested": "orig"}, "extra_arr": [{"k": "v"}],`)
	mapping := readFixture(t, "bootstrap-mapping.json")

	res, err := bootstrap.Import(routing, []byte(policy), mapping, importTime)
	if err != nil {
		t.Fatalf("import failed: %v", err)
	}

	// 1. Cross-rule and Policy pool_metadata isolation (top-level, nested map, nested slice).
	rFallback := findRule(t, res, "route-live-fallback")
	rShared := findRule(t, res, "route-live-shared")

	fallbackMeta := rFallback.When["pool_metadata"].(map[string]any)
	fallbackMeta["injected"] = "bad"
	fallbackMeta["extra_top"] = "mutated"
	fallbackMeta["extra_obj"].(map[string]any)["nested"] = "mutated"
	fallbackMeta["extra_arr"].([]any)[0].(map[string]any)["k"] = "mutated"

	sharedMeta := rShared.When["pool_metadata"].(map[string]any)
	if _, exists := sharedMeta["injected"]; exists {
		t.Error("pool_metadata top-level mutation leaked to sibling rule")
	}
	if sharedMeta["extra_top"] != "orig" {
		t.Errorf("sibling pool_metadata[extra_top] = %v, want orig", sharedMeta["extra_top"])
	}
	if got := sharedMeta["extra_obj"].(map[string]any)["nested"]; got != "orig" {
		t.Errorf("sibling pool_metadata[extra_obj][nested] = %v, want orig", got)
	}
	if got := sharedMeta["extra_arr"].([]any)[0].(map[string]any)["k"]; got != "v" {
		t.Errorf("sibling pool_metadata[extra_arr][0][k] = %v, want v", got)
	}

	policyExtra := res.Policy.RouteDefinitions[0].Extra
	if _, exists := policyExtra["injected"]; exists {
		t.Error("pool_metadata top-level mutation leaked to Result.Policy")
	}
	if policyExtra["extra_top"] != "orig" {
		t.Errorf("Result.Policy extra_top = %v, want orig", policyExtra["extra_top"])
	}
	if got := policyExtra["extra_obj"].(map[string]any)["nested"]; got != "orig" {
		t.Errorf("Result.Policy extra_obj[nested] = %v, want orig", got)
	}
	if got := policyExtra["extra_arr"].([]any)[0].(map[string]any)["k"]; got != "v" {
		t.Errorf("Result.Policy extra_arr[0][k] = %v, want v", got)
	}

	// Mutating Result.Policy directly must also not affect existing rules.
	policyExtra["from_policy"] = "mutated"
	policyExtra["extra_obj"].(map[string]any)["nested"] = "mutated_from_policy"
	if _, exists := sharedMeta["from_policy"]; exists {
		t.Error("Result.Policy mutation leaked to rule pool_metadata")
	}
	if got := sharedMeta["extra_obj"].(map[string]any)["nested"]; got != "orig" {
		t.Errorf("Result.Policy nested mutation leaked to rule: got %v, want orig", got)
	}

	// 2. route_extras isolation (top-level + post_snapshot_admissions).
	sharedExtras := rShared.When["route_extras"].(map[string]any)
	sharedExtras["injected"] = "bad"
	sharedExtras["post_snapshot_admissions"].([]any)[0].(map[string]any)["runner_name"] = "mutated-runner"

	routeExtra := res.Routing.Routes[2].Extra
	if _, exists := routeExtra["injected"]; exists {
		t.Error("route_extras top-level mutation leaked to Result.Routing")
	}
	gotRunner := routeExtra["post_snapshot_admissions"].([]any)[0].(map[string]any)["runner_name"]
	if gotRunner != "example-oci-b-runner-def34" {
		t.Errorf("Result.Routing runner_name = %v, want example-oci-b-runner-def34", gotRunner)
	}

	// 3. Metadata map isolation across rules sharing "external".
	rDeploy := findRule(t, res, "route-deploy-reserved")
	rDocker := findRule(t, res, "route-docker-planned")
	deployMeta, ok := rDeploy.When["pool_metadata"].(map[string]any)
	if !ok || deployMeta == nil || len(deployMeta) == 0 {
		t.Fatalf("rDeploy pool_metadata = %#v, want non-nil source metadata", rDeploy.When["pool_metadata"])
	}
	dockerMeta, ok := rDocker.When["pool_metadata"].(map[string]any)
	if !ok || dockerMeta == nil || len(dockerMeta) == 0 {
		t.Fatalf("rDocker pool_metadata = %#v, want non-nil source metadata", rDocker.When["pool_metadata"])
	}
	dockerLen := len(dockerMeta)
	deployMeta["k"] = "v"
	if len(dockerMeta) != dockerLen {
		t.Errorf("pool_metadata mutation leaked to sibling rule: %v", dockerMeta)
	}
	if len(res.Policy.RouteDefinitions[6].Extra) != 0 {
		t.Errorf("empty pool_metadata mutation leaked to Result.Policy: %v", res.Policy.RouteDefinitions[6].Extra)
	}
}
