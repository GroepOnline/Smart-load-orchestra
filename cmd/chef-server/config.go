package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

type offlineLimit struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
	Unit  string `json:"unit"`
}

type offlineContract struct {
	HeartbeatIntervalMS int64                         `json:"heartbeat_interval_ms"`
	AcceptTTLMS         int64                         `json:"accept_ttl_ms"`
	RunningLeaseTTLMS   int64                         `json:"running_lease_ttl_ms"`
	ReaperIntervalMS    int64                         `json:"reaper_interval_ms"`
	FailoverBudgetMS    int64                         `json:"failover_budget_ms"`
	SelfFenceMarginMS   int64                         `json:"self_fence_margin_ms"`
	NodeJWTMaxTTLSec    int64                         `json:"node_jwt_max_ttl_sec"`
	Limits              []offlineLimit                `json:"limits"`
	ValkeyCluster       valkeyboot.ClusterRetryConfig `json:"-"`
}

func envOr(value, env string) string {
	if value != "" {
		return value
	}
	return os.Getenv(env)
}

// loadOfflineContract reads and validates every bootstrap JSON document, then
// applies the environment-overridable Offline Contract subset. The values are
// Class-C configuration data: missing files or invalid values fail startup
// rather than falling back to hardcoded product limits.
func loadOfflineContract(dir string) (offlineContract, error) {
	var zero offlineContract
	entries, err := os.ReadDir(dir)
	if err != nil {
		return zero, fmt.Errorf("read bootstrap config dir %s: %w", dir, err)
	}
	jsonFiles := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			jsonFiles = append(jsonFiles, entry.Name())
		}
	}
	if len(jsonFiles) == 0 {
		return zero, fmt.Errorf("bootstrap config dir %s contains no JSON files", dir)
	}
	slices.Sort(jsonFiles)

	var policy offlineContract
	foundPolicy := false
	for _, name := range jsonFiles {
		path := filepath.Join(dir, name)
		raw, err := os.ReadFile(path)
		if err != nil {
			return zero, fmt.Errorf("read %s: %w", path, err)
		}
		if !json.Valid(raw) {
			return zero, fmt.Errorf("%s contains invalid JSON", path)
		}
		if name == "platform-policy.json" {
			if err := json.Unmarshal(raw, &policy); err != nil {
				return zero, fmt.Errorf("parse %s: %w", path, err)
			}
			foundPolicy = true
		}
	}
	if !foundPolicy {
		return zero, fmt.Errorf("bootstrap config dir %s lacks platform-policy.json", dir)
	}
	if err := applyOfflineContractEnv(&policy); err != nil {
		return zero, err
	}
	if err := parseOfflineValkeyCluster(&policy); err != nil {
		return zero, err
	}
	if err := validateOfflineContract(policy); err != nil {
		return zero, err
	}
	return policy, nil
}

func parseOfflineValkeyCluster(policy *offlineContract) error {
	var cfg valkeyboot.ClusterRetryConfig
	seen := map[string]bool{}
	for _, limit := range policy.Limits {
		switch limit.Name {
		case "valkey_cluster_state_reload_interval":
			if err := validateOfflineLimit(limit, "milliseconds", maxDurationMillis, seen); err != nil {
				return err
			}
			cfg.StateReloadInterval = time.Duration(limit.Value) * time.Millisecond
		case "valkey_cluster_max_redirects":
			if err := validateOfflineLimit(limit, "attempts", maxRedirectLimit, seen); err != nil {
				return err
			}
			cfg.MaxRedirects = int(limit.Value)
		case "valkey_cluster_retry_min_backoff":
			if err := validateOfflineLimit(limit, "milliseconds", maxDurationMillis, seen); err != nil {
				return err
			}
			cfg.MinRetryBackoff = time.Duration(limit.Value) * time.Millisecond
		case "valkey_cluster_retry_max_backoff":
			if err := validateOfflineLimit(limit, "milliseconds", maxDurationMillis, seen); err != nil {
				return err
			}
			cfg.MaxRetryBackoff = time.Duration(limit.Value) * time.Millisecond
		}
	}
	for _, name := range []string{
		"valkey_cluster_state_reload_interval",
		"valkey_cluster_max_redirects",
		"valkey_cluster_retry_min_backoff",
		"valkey_cluster_retry_max_backoff",
	} {
		if !seen[name] {
			return fmt.Errorf("offline contract missing required limit %q: all valkey_cluster_* limits must be set explicitly", name)
		}
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("offline contract %w", err)
	}
	policy.ValkeyCluster = cfg
	return nil
}

// Upper bound for duration-valued limits so the later time.Duration
// conversion cannot wrap (CWE-190). math.MaxInt64/1e6 ms ~= 292 years.
const maxDurationMillis = int64(math.MaxInt64 / int64(time.Millisecond))

// Upper bound for attempt-style limits.
const maxRedirectLimit = 1024

func validateOfflineLimit(limit offlineLimit, wantUnit string, maxValue int64, seen map[string]bool) error {
	if seen[limit.Name] {
		return fmt.Errorf("offline contract duplicate limit %q", limit.Name)
	}
	seen[limit.Name] = true
	if limit.Unit != wantUnit || limit.Value < 1 {
		return fmt.Errorf("offline contract limit %q must be a positive %s value, got %d %q", limit.Name, wantUnit, limit.Value, limit.Unit)
	}
	if limit.Value > maxValue {
		return fmt.Errorf("offline contract limit %q exceeds the maximum of %d %s, got %d", limit.Name, maxValue, wantUnit, limit.Value)
	}
	return nil
}

func applyOfflineContractEnv(policy *offlineContract) error {
	for _, field := range []struct {
		env string
		dst *int64
	}{
		{"CHEF_HEARTBEAT_INTERVAL_MS", &policy.HeartbeatIntervalMS},
		{"CHEF_ACCEPT_TTL_MS", &policy.AcceptTTLMS},
		{"CHEF_RUNNING_LEASE_TTL_MS", &policy.RunningLeaseTTLMS},
		{"CHEF_REAPER_INTERVAL_MS", &policy.ReaperIntervalMS},
		{"CHEF_FAILOVER_BUDGET_MS", &policy.FailoverBudgetMS},
		{"CHEF_SELF_FENCE_MARGIN_MS", &policy.SelfFenceMarginMS},
		{"CHEF_NODE_JWT_MAX_TTL_SEC", &policy.NodeJWTMaxTTLSec},
	} {
		raw := os.Getenv(field.env)
		if raw == "" {
			continue
		}
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value <= 0 {
			return fmt.Errorf("invalid %s %q: expected positive integer", field.env, raw)
		}
		*field.dst = value
	}
	return nil
}

func validateOfflineContract(policy offlineContract) error {
	for _, field := range []struct {
		name  string
		value int64
	}{
		{"heartbeat_interval_ms", policy.HeartbeatIntervalMS},
		{"accept_ttl_ms", policy.AcceptTTLMS},
		{"running_lease_ttl_ms", policy.RunningLeaseTTLMS},
		{"reaper_interval_ms", policy.ReaperIntervalMS},
		{"failover_budget_ms", policy.FailoverBudgetMS},
		{"self_fence_margin_ms", policy.SelfFenceMarginMS},
		{"node_jwt_max_ttl_sec", policy.NodeJWTMaxTTLSec},
	} {
		if field.value <= 0 {
			return fmt.Errorf("offline contract %s must be positive, got %d", field.name, field.value)
		}
	}
	if policy.HeartbeatIntervalMS > (math.MaxInt64-policy.FailoverBudgetMS)/3 {
		return fmt.Errorf("offline contract heartbeat/failover values overflow running lease lower bound")
	}
	requiredRunning := 3*policy.HeartbeatIntervalMS + policy.FailoverBudgetMS
	if policy.RunningLeaseTTLMS < requiredRunning {
		return fmt.Errorf("offline contract running_lease_ttl_ms (%d) must be >= 3*heartbeat_interval_ms + failover_budget_ms (%d)", policy.RunningLeaseTTLMS, requiredRunning)
	}
	if policy.FailoverBudgetMS > math.MaxInt64-policy.HeartbeatIntervalMS {
		return fmt.Errorf("offline contract heartbeat/failover values overflow accept TTL lower bound")
	}
	requiredAccept := policy.FailoverBudgetMS + policy.HeartbeatIntervalMS
	if policy.AcceptTTLMS < requiredAccept {
		return fmt.Errorf("offline contract accept_ttl_ms (%d) must be >= failover_budget_ms + heartbeat_interval_ms (%d)", policy.AcceptTTLMS, requiredAccept)
	}
	return nil
}
