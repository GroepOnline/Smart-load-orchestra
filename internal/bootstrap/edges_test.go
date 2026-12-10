package bootstrap_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

// TestSourceValidationBranches walks every structural rejection of the two
// source parsers with minimal mutations of the canonical fixture documents.
func TestSourceValidationBranches(t *testing.T) {
	routing := string(readFixture(t, "workflow-routing.json"))
	policy := string(readFixture(t, "dynamic-ci-capacity-policy.json"))
	mapping := readFixture(t, "bootstrap-mapping.json")

	routingCases := []struct{ name, old, new, wantPath string }{
		{"empty route id", `"id": "route-deploy-reserved"`, `"id": ""`, "routes[5]"},
		{"empty route status", `"status": "admitted_unproven"`, `"status": ""`, "routes[3]"},
		{"empty trust class", `"trust_class": "untrusted_ephemeral_ci"`, `"trust_class": ""`, "routes[0]"},
		{"empty runner group", `"runner_group": "example-release-publisher"`, `"runner_group": ""`, "routes[3]"},
		{"empty repository", `"example-org/example-app"`, `""`, "routes[0].repositories[0]"},
		{"empty label", `"example-oci-a"`, `""`, "routes[0].labels[0]"},
		{"empty observed at", `"observed_at": "2026-01-01"`, `"observed_at": ""`, "observed_at"},
		{"empty refresh timestamp", `"latest_partial_refresh_at": "2026-01-05T00:00:00.000000+00:00"`, `"latest_partial_refresh_at": ""`, "latest_partial_refresh_at"},
		{"duplicate route id", `"id": "route-deploy-reserved"`, `"id": "route-live-shared"`, "routes[5]"},
		{"trailing garbage", `"latest_partial_refresh_at": "2026-01-05T00:00:00.000000+00:00"
}`, `"latest_partial_refresh_at": "2026-01-05T00:00:00.000000+00:00"
} trailing`, "$"},
	}
	for _, tc := range routingCases {
		t.Run("routing/"+tc.name, func(t *testing.T) {
			mutated := strings.Replace(routing, tc.old, tc.new, 1)
			if mutated == routing {
				t.Fatalf("anchor %q not found", tc.old)
			}
			_, err := bootstrap.Import([]byte(mutated), readFixture(t, "dynamic-ci-capacity-policy.json"), mapping, importTime)
			if err == nil {
				t.Fatal("mutation was accepted")
			}
			var importErr *bootstrap.ImportError
			if !asImportError(err, &importErr) || importErr.File != "workflow-routing.json" {
				t.Fatalf("error %v does not name workflow-routing.json", err)
			}
			if tc.wantPath != "" && importErr.Path != tc.wantPath {
				t.Errorf("error path = %q, want %q", importErr.Path, tc.wantPath)
			}
		})
	}

	policyCases := []struct{ name, old, new string }{
		{"empty as_of", `"as_of_utc": "2026-01-01T00:00:00Z"`, `"as_of_utc": ""`},
		{"zero cpu", `"cpu_m": 4000`, `"cpu_m": 0`},
		{"zero memory", `"memory_mib": 8192`, `"memory_mib": 0`},
		{"negative disk", `"ephemeral_disk_mib": 20480`, `"ephemeral_disk_mib": -1`},
		{"zero slots", `"slots": 1`, `"slots": 0`},
		{"empty capability", `"actions-runner>=2.300.0"`, `""`},
		{"empty kind", `"kind": "external"`, `"kind": ""`},
		{"duplicate kind", `"kind": "external"`, `"kind": "github_hosted"`},
		{"empty group", `"group": "none"`, `"group": ""`},
		{"unsupported schema version", `"schema_version": 1`, `"schema_version": 2`},
		{"trailing garbage", `"suspended_route_kinds": [
    "gcp_repo_x64"
  ]
}`, `"suspended_route_kinds": [
    "gcp_repo_x64"
  ]
} trailing`},
	}
	for _, tc := range policyCases {
		t.Run("policy/"+tc.name, func(t *testing.T) {
			mutated := strings.Replace(policy, tc.old, tc.new, 1)
			if mutated == policy {
				t.Fatalf("anchor %q not found", tc.old)
			}
			_, err := bootstrap.Import(readFixture(t, "workflow-routing.json"), []byte(mutated), mapping, importTime)
			if err == nil {
				t.Fatal("mutation was accepted")
			}
			var importErr *bootstrap.ImportError
			if !asImportError(err, &importErr) || importErr.File != "dynamic-ci-capacity-policy.json" {
				t.Fatalf("error %v does not name dynamic-ci-capacity-policy.json", err)
			}
		})
	}
}

func asImportError(err error, target **bootstrap.ImportError) bool {
	if e, ok := err.(*bootstrap.ImportError); ok {
		*target = e
		return true
	}
	return false
}

// TestMappingValidationBranches walks every mapping-config rejection.
func TestMappingValidationBranches(t *testing.T) {
	tests := []struct{ name, doc, wantIn string }{
		{"empty tiers", `{"pool_tiers":{"x":[]}}`, "at least one tier"},
		{"zero tier", `{"pool_tiers":{"x":[{"tier":0,"placement":"spread"}]}}`, "tier"},
		{"bad placement", `{"pool_tiers":{"x":[{"tier":1,"placement":"pack"}]}}`, "invalid placement"},
		{"missing pool", `{"profile_bindings":{"p":{"tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x"}}}`, "pool"},
		{"zero binding tier", `{"profile_bindings":{"p":{"pool":"x","tier":0,"status":"pending","adapter":"node-daemon","trust_policy":"x"}}}`, "tier"},
		{"bad status", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"primed","adapter":"node-daemon","trust_policy":"x"}}}`, "invalid system status"},
		{"bad adapter", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"hyperd","trust_policy":"x"}}}`, "invalid adapter name"},
		{"empty trust policy", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":""}}}`, "trust_policy"},
		{"bad handoff", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","handoff_modes":["teleport"]}}}`, "handoff_modes"},
		{"blank isolation", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":[""]}}}`, "supported_isolation"},
		{"empty isolation list", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":[]}}}`, "supported_isolation"},
		{"blank label", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":["host"],"labels":[""]}}}`, "labels"},
		{"zero profile timeout", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":["host"],"timeout_sec":0,"cache_policy":"none"}}}`, "timeout_sec"},
		{"empty profile cache policy", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":["host"],"timeout_sec":1}}}`, "cache_policy"},
		{"invalid profile secret ref", `{"profile_bindings":{"p":{"pool":"x","tier":1,"status":"pending","adapter":"node-daemon","trust_policy":"x","supported_isolation":["host"],"timeout_sec":1,"cache_policy":"none","allowed_secret_refs":["not-a-secret-ref"]}}}`, "allowed_secret_refs"},
		{"empty route profile", `{"route_profiles":{"r":""}}`, "route_profiles"},
		{"empty route pool", `{"route_pools":{"r":""}}`, "route_pools"},
		{"bad dispatch", `{"status_dispatch":{"s":"stealth"}}`, "invalid dispatch mode"},
		{"empty weights", `{"weights":{}}`, "at least one weight"},
		{"negative weight", `{"weights":{"w":-1}}`, "weights"},
		{"negative psi", `{"weights":{"w":1},"psi_thresholds":{"p":-1}}`, "psi_thresholds"},
		{"negative hysteresis", `{"weights":{"w":1},"tier_hysteresis":-0.1}`, "tier_hysteresis"},
		{"invalid burst_budget_ref", `{"weights":{"w":1},"burst_budget_ref":"not-a-budget-id"}`, "burst_budget_ref"},
		{"empty burst_budget_ref", `{"weights":{"w":1},"burst_budget_ref":""}`, "burst_budget_ref"},
		{"blank isolation vocabulary", `{"weights":{"w":1},"allowed_isolation":[""]}`, "allowed_isolation"},
		{"malformed", `{`, "invalid JSON"},
		{"trailing garbage", `{} trailing`, "trailing data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := bootstrap.LoadMappingConfig([]byte(tt.doc))
			if err == nil {
				t.Fatal("mapping config was accepted")
			}
			if !strings.Contains(err.Error(), tt.wantIn) {
				t.Errorf("error %q does not mention %q", err.Error(), tt.wantIn)
			}
			var importErr *bootstrap.ImportError
			if !asImportError(err, &importErr) || importErr.File != "bootstrap-mapping.json" {
				t.Fatalf("error %v does not name bootstrap-mapping.json", err)
			}
		})
	}
	t.Run("minimal config accepted", func(t *testing.T) {
		if _, err := bootstrap.LoadMappingConfig([]byte(`{"weights":{"w":1}}`)); err != nil {
			t.Fatalf("minimal mapping rejected: %v", err)
		}
	})
	t.Run("valid burst_budget_ref accepted", func(t *testing.T) {
		cfg, err := bootstrap.LoadMappingConfig([]byte(`{"weights":{"w":1},"burst_budget_ref":"bud_01KE5Q86002G7PT7N53C4F5A0S"}`))
		if err != nil {
			t.Fatalf("valid burst_budget_ref rejected: %v", err)
		}
		if cfg.BurstBudgetRef == nil || *cfg.BurstBudgetRef != "bud_01KE5Q86002G7PT7N53C4F5A0S" {
			t.Fatalf("burst_budget_ref = %v, want bud_01KE5Q86002G7PT7N53C4F5A0S", cfg.BurstBudgetRef)
		}
	})
}

// TestImportTimestampRange rejects import timestamps beyond the 48-bit ULID
// millisecond range.
func TestImportTimestampRange(t *testing.T) {
	_, err := bootstrap.Import(
		readFixture(t, "workflow-routing.json"),
		readFixture(t, "dynamic-ci-capacity-policy.json"),
		readFixture(t, "bootstrap-mapping.json"),
		time.Date(22000, 1, 1, 0, 0, 0, 0, time.UTC),
	)
	if err == nil || !strings.Contains(err.Error(), "48-bit") {
		t.Fatalf("far-future timestamp accepted: %v", err)
	}
}

// copySchemas copies the 20 schema files into dir.
func copySchemas(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(repoRoot, "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(repoRoot, "schemas", entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, entry.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func overwrite(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCompileSchemasRejectsMismatchedNames(t *testing.T) {
	dir := t.TempDir()
	copySchemas(t, dir)
	if err := os.Rename(filepath.Join(dir, "attempt.schema.json"), filepath.Join(dir, "unused.schema.json")); err != nil {
		t.Fatal(err)
	}
	_, err := bootstrap.CompileSchemas(dir)
	if err == nil {
		t.Fatal("renamed domain schema was accepted")
	}
	if !strings.Contains(err.Error(), "schema names") || !strings.Contains(err.Error(), "attempt") || !strings.Contains(err.Error(), "unused") {
		t.Fatalf("error %q does not identify the schema-name mismatch", err.Error())
	}
}

// TestCompileSchemasPerFileErrors walks the per-document failure branches.
func TestCompileSchemasPerFileErrors(t *testing.T) {
	const rule = "rule.schema.json"
	tests := []struct{ name, content, wantIn string }{
		{"unparsable", `{"$id":`, "parse"},
		{"not an object", `[]`, "not a JSON object"},
		{"missing id", `{"type":"object"}`, "$id"},
		{"id not a string", `{"$id":42}`, "$id"},
		{"duplicate id", `{"$id":"https://schemas.chefgroep.online/build-exec/v1/pool.schema.json"}`, "register"},
		{"invalid schema body", `{"$id":"https://x.example/rule.schema.json","minimum":"x"}`, "compile"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			copySchemas(t, dir)
			overwrite(t, dir, rule, tt.content)
			_, err := bootstrap.CompileSchemas(dir)
			if err == nil {
				t.Fatal("broken schema dir was accepted")
			}
			if !strings.Contains(err.Error(), tt.wantIn) {
				t.Errorf("error %q does not mention %q", err.Error(), tt.wantIn)
			}
		})
	}
}

// TestValidateFileIOErrors walks the read and parse failure branches.
func TestValidateFileIOErrors(t *testing.T) {
	v := compileSchemas(t)
	if err := v.ValidateFile(filepath.Join(t.TempDir(), "pool.json")); err == nil {
		t.Fatal("missing file accepted")
	}
	dir := t.TempDir()
	overwrite(t, dir, "pool.json", "not json")
	if err := v.ValidateFile(filepath.Join(dir, "pool.json")); err == nil {
		t.Fatal("unparsable document accepted")
	}
}

// TestLoadBootstrapDirRejectsDomainInvalidPolicy proves the domain layer (not
// just the JSON schema) rejects a policy violating the lease invariants: the
// mutated document passes every schema constraint but breaks
// running_lease_ttl_ms >= 3*heartbeat + failover.
func TestLoadBootstrapDirRejectsDomainInvalidPolicy(t *testing.T) {
	v := compileSchemas(t)
	dir := t.TempDir()
	policyBytes, err := os.ReadFile(filepath.Join(repoRoot, "configs", "bootstrap", "platform-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	valid := string(policyBytes)
	for _, pair := range [][2]string{
		{`"heartbeat_interval_ms": 5000`, `"heartbeat_interval_ms": 1`},
		{`"accept_ttl_ms": 20000`, `"accept_ttl_ms": 1`},
		{`"running_lease_ttl_ms": 45000`, `"running_lease_ttl_ms": 1`},
		{`"failover_budget_ms": 15000`, `"failover_budget_ms": 0`},
	} {
		next := strings.Replace(valid, pair[0], pair[1], 1)
		if next == valid {
			t.Fatalf("anchor %q not found", pair[0])
		}
		valid = next
	}
	overwrite(t, dir, "platform-policy.json", valid)
	if _, err := v.LoadBootstrapDir(dir); err == nil {
		t.Fatal("lease-invariant violation was accepted")
	} else if !strings.Contains(err.Error(), "running_lease_ttl_ms") {
		t.Errorf("error %q does not name the invariant field", err.Error())
	}
}
