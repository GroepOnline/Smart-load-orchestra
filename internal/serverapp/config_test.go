package serverapp

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func writePolicyFile(t *testing.T, dir string, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "platform-policy.json"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadOfflineContractCanonicalBootstrap(t *testing.T) {
	policy, err := loadOfflineContract(filepath.Join("..", "..", "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	if policy.HeartbeatIntervalMS != 5000 || policy.AcceptTTLMS != 20000 || policy.RunningLeaseTTLMS != 45000 || policy.FailoverBudgetMS != 15000 {
		t.Fatalf("canonical policy = %+v", policy)
	}
	vc := policy.ValkeyCluster
	if vc.StateReloadInterval != 5*time.Second || vc.MaxRedirects != 3 || vc.MinRetryBackoff != 10*time.Millisecond || vc.MaxRetryBackoff != 250*time.Millisecond {
		t.Fatalf("canonical ValkeyCluster = %+v, want 5s / 3 / 10ms / 250ms", vc)
	}
}

func TestLoadOfflineContractAppliesPositiveEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	writePolicyFile(t, dir, `{
		"heartbeat_interval_ms": 5000,
		"accept_ttl_ms": 20000,
		"running_lease_ttl_ms": 45000,
		"reaper_interval_ms": 5000,
		"failover_budget_ms": 15000,
		"self_fence_margin_ms": 5000,
		"node_jwt_max_ttl_sec": 600,
		"limits": [
			{"name": "valkey_cluster_state_reload_interval", "value": 5000, "unit": "milliseconds"},
			{"name": "valkey_cluster_max_redirects", "value": 3, "unit": "attempts"},
			{"name": "valkey_cluster_retry_min_backoff", "value": 10, "unit": "milliseconds"},
			{"name": "valkey_cluster_retry_max_backoff", "value": 250, "unit": "milliseconds"}
		]
	}`)
	for _, tc := range []struct {
		env   string
		value string
	}{
		{"CHEF_HEARTBEAT_INTERVAL_MS", "4000"},
		{"CHEF_ACCEPT_TTL_MS", "19000"},
		{"CHEF_RUNNING_LEASE_TTL_MS", "45000"},
		{"CHEF_REAPER_INTERVAL_MS", "4000"},
		{"CHEF_FAILOVER_BUDGET_MS", "15000"},
		{"CHEF_SELF_FENCE_MARGIN_MS", "4000"},
		{"CHEF_NODE_JWT_MAX_TTL_SEC", "300"},
	} {
		t.Setenv(tc.env, tc.value)
	}
	policy, err := loadOfflineContract(dir)
	if err != nil {
		t.Fatal(err)
	}
	if policy.HeartbeatIntervalMS != 4000 || policy.AcceptTTLMS != 19000 || policy.RunningLeaseTTLMS != 45000 || policy.NodeJWTMaxTTLSec != 300 {
		t.Fatalf("overridden policy = %+v", policy)
	}
}

func TestLoadOfflineContractValidationFailures(t *testing.T) {
	valid := `{
		"heartbeat_interval_ms": 5000,
		"accept_ttl_ms": 20000,
		"running_lease_ttl_ms": 45000,
		"reaper_interval_ms": 5000,
		"failover_budget_ms": 15000,
		"self_fence_margin_ms": 5000,
		"node_jwt_max_ttl_sec": 600,
		"limits": [
			{"name": "valkey_cluster_state_reload_interval", "value": 5000, "unit": "milliseconds"},
			{"name": "valkey_cluster_max_redirects", "value": 3, "unit": "attempts"},
			{"name": "valkey_cluster_retry_min_backoff", "value": 10, "unit": "milliseconds"},
			{"name": "valkey_cluster_retry_max_backoff", "value": 250, "unit": "milliseconds"}
		]
	}`
	t.Run("missing dir", func(t *testing.T) {
		if _, err := loadOfflineContract(filepath.Join(t.TempDir(), "missing")); err == nil {
			t.Fatal("missing dir = nil error")
		}
	})
	t.Run("no json", func(t *testing.T) {
		if _, err := loadOfflineContract(t.TempDir()); err == nil {
			t.Fatal("empty dir = nil error")
		}
	})
	t.Run("invalid json", func(t *testing.T) {
		dir := t.TempDir()
		writePolicyFile(t, dir, `{`)
		if _, err := loadOfflineContract(dir); err == nil {
			t.Fatal("invalid json = nil error")
		}
	})
	t.Run("negative env", func(t *testing.T) {
		dir := t.TempDir()
		writePolicyFile(t, dir, valid)
		t.Setenv("CHEF_HEARTBEAT_INTERVAL_MS", "0")
		if _, err := loadOfflineContract(dir); err == nil {
			t.Fatal("zero env override = nil error")
		}
	})
	t.Run("running lease invariant", func(t *testing.T) {
		dir := t.TempDir()
		writePolicyFile(t, dir, strings.Replace(valid, `"running_lease_ttl_ms": 45000`, `"running_lease_ttl_ms": 29999`, 1))
		if _, err := loadOfflineContract(dir); err == nil || !strings.Contains(err.Error(), "running_lease_ttl_ms") {
			t.Fatalf("invariant error = %v", err)
		}
	})
	t.Run("accept ttl invariant", func(t *testing.T) {
		dir := t.TempDir()
		writePolicyFile(t, dir, strings.Replace(valid, `"accept_ttl_ms": 20000`, `"accept_ttl_ms": 19999`, 1))
		if _, err := loadOfflineContract(dir); err == nil || !strings.Contains(err.Error(), "accept_ttl_ms") {
			t.Fatalf("invariant error = %v", err)
		}
	})
}

func TestLoadOfflineContractRejectsOverflowingLimits(t *testing.T) {
	valid := `{
		"heartbeat_interval_ms": 5000,
		"accept_ttl_ms": 20000,
		"running_lease_ttl_ms": 45000,
		"reaper_interval_ms": 5000,
		"failover_budget_ms": 15000,
		"self_fence_margin_ms": 5000,
		"node_jwt_max_ttl_sec": 600,
		"limits": [
			{"name": "valkey_cluster_state_reload_interval", "value": 5000, "unit": "milliseconds"},
			{"name": "valkey_cluster_max_redirects", "value": 3, "unit": "attempts"},
			{"name": "valkey_cluster_retry_min_backoff", "value": 10, "unit": "milliseconds"},
			{"name": "valkey_cluster_retry_max_backoff", "value": 250, "unit": "milliseconds"}
		]
	}`
	cases := []struct {
		name string
		old  string
		new  string
	}{
		{
			name: "state_reload_interval",
			old:  `{"name": "valkey_cluster_state_reload_interval", "value": 5000, "unit": "milliseconds"}`,
			new:  `{"name": "valkey_cluster_state_reload_interval", "value": 9223372036854775807, "unit": "milliseconds"}`,
		},
		{
			name: "max_redirects",
			old:  `{"name": "valkey_cluster_max_redirects", "value": 3, "unit": "attempts"}`,
			new:  `{"name": "valkey_cluster_max_redirects", "value": 4096, "unit": "attempts"}`,
		},
		{
			name: "retry_min_backoff",
			old:  `{"name": "valkey_cluster_retry_min_backoff", "value": 10, "unit": "milliseconds"}`,
			new:  `{"name": "valkey_cluster_retry_min_backoff", "value": 9223372036854775807, "unit": "milliseconds"}`,
		},
		{
			name: "retry_max_backoff",
			old:  `{"name": "valkey_cluster_retry_max_backoff", "value": 250, "unit": "milliseconds"}`,
			new:  `{"name": "valkey_cluster_retry_max_backoff", "value": 9223372036854775807, "unit": "milliseconds"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			body := strings.Replace(valid, tc.old, tc.new, 1)
			if body == valid {
				t.Fatalf("failed to replace %q in valid policy", tc.old)
			}
			writePolicyFile(t, dir, body)
			_, err := loadOfflineContract(dir)
			if err == nil {
				t.Fatalf("overflowing %s = nil error", tc.name)
			}
			if !strings.Contains(err.Error(), "exceeds the maximum") {
				t.Fatalf("overflowing %s error = %q, want substring %q", tc.name, err.Error(), "exceeds the maximum")
			}
		})
	}
}

func TestLoadOfflineContractRequiresValkeyClusterLimits(t *testing.T) {
	base := `{
		"heartbeat_interval_ms": 5000,
		"accept_ttl_ms": 20000,
		"running_lease_ttl_ms": 45000,
		"reaper_interval_ms": 5000,
		"failover_budget_ms": 15000,
		"self_fence_margin_ms": 5000,
		"node_jwt_max_ttl_sec": 600
	}`
	dir := t.TempDir()
	writePolicyFile(t, dir, base)
	_, err := loadOfflineContract(dir)
	if err == nil {
		t.Fatal("policy without valkey_cluster limits = nil error")
	}
	if !strings.Contains(err.Error(), "valkey_cluster") {
		t.Fatalf("error = %v, want missing valkey_cluster limit", err)
	}

	partial := `{
		"heartbeat_interval_ms": 5000,
		"accept_ttl_ms": 20000,
		"running_lease_ttl_ms": 45000,
		"reaper_interval_ms": 5000,
		"failover_budget_ms": 15000,
		"self_fence_margin_ms": 5000,
		"node_jwt_max_ttl_sec": 600,
		"limits": [
			{"name": "valkey_cluster_state_reload_interval", "value": 5000, "unit": "milliseconds"}
		]
	}`
	writePolicyFile(t, dir, partial)
	if _, err := loadOfflineContract(dir); err == nil {
		t.Fatal("partial valkey_cluster limits = nil error")
	} else if !strings.Contains(err.Error(), "valkey_cluster") {
		t.Fatalf("error = %v, want missing valkey_cluster limit", err)
	}
}

func TestControlPlaneMCPCORSConfigValidation(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile canonical: %v", err)
	}
	if len(cfg.MCP.CORS.AllowedOrigins) != 0 {
		t.Fatalf("default mcp.cors.allowed_origins = %v, want empty", cfg.MCP.CORS.AllowedOrigins)
	}
	if cfg.MCP.CORS.MaxAgeSeconds != 600 {
		t.Fatalf("default mcp.cors.max_age_seconds = %d, want 600", cfg.MCP.CORS.MaxAgeSeconds)
	}

	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read control-plane.json: %v", err)
	}
	writeMutated := func(t *testing.T, cors map[string]any) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		doc["mcp"] = map[string]any{"cors": cors}
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		p := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		return p
	}

	t.Run("rejects invalid origins and negative max age", func(t *testing.T) {
		badCases := []map[string]any{
			{"allowed_origins": []string{"*"}, "max_age_seconds": 600},
			{"allowed_origins": []string{"https://inspector.example.com/mcp"}, "max_age_seconds": 600},
			{"allowed_origins": []string{"ftp://inspector.example.com"}, "max_age_seconds": 600},
			{"allowed_origins": []string{}, "max_age_seconds": -5},
		}
		for _, bad := range badCases {
			if _, err := loadControlPlaneFile(writeMutated(t, bad)); err == nil || !strings.Contains(err.Error(), "mcp.cors") {
				t.Fatalf("loadControlPlaneFile(%v) error = %v, want mcp.cors validation error", bad, err)
			}
		}
	})

	t.Run("accepts valid origins and resolves env override", func(t *testing.T) {
		loaded, err := loadControlPlaneFile(writeMutated(t, map[string]any{
			"allowed_origins": []string{"https://inspector.example.com"},
			"max_age_seconds": 300,
		}))
		if err != nil {
			t.Fatalf("loadControlPlaneFile valid mcp.cors: %v", err)
		}
		t.Setenv("CHEF_MCP_CORS_ALLOWED_ORIGINS", "https://override.example.com,http://localhost:6274")
		resolved, err := mcpadapter.ResolveCORSConfigFromEnv(loaded.MCP.CORS, "CHEF_MCP_CORS_ALLOWED_ORIGINS")
		if err != nil {
			t.Fatalf("resolveMCPCORSConfig: %v", err)
		}
		want := []string{"https://override.example.com", "http://localhost:6274"}
		if !reflect.DeepEqual(resolved.AllowedOrigins, want) || resolved.MaxAgeSeconds != 300 {
			t.Fatalf("resolved = %+v, want origins=%v maxAge=300", resolved, want)
		}
	})
}
