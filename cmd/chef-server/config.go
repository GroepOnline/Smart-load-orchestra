package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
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

func (c offlineContract) policyOverrides() bootstrap.PolicyOverrides {
	return bootstrap.PolicyOverrides{
		HeartbeatIntervalMS: c.HeartbeatIntervalMS,
		AcceptTTLMS:         c.AcceptTTLMS,
		RunningLeaseTTLMS:   c.RunningLeaseTTLMS,
		ReaperIntervalMS:    c.ReaperIntervalMS,
		FailoverBudgetMS:    c.FailoverBudgetMS,
		SelfFenceMarginMS:   c.SelfFenceMarginMS,
		NodeJWTMaxTTLSec:    c.NodeJWTMaxTTLSec,
	}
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
	return loadOfflineContractWithContext(context.Background(), dir)
}

func loadOfflineContractWithContext(ctx context.Context, dir string) (offlineContract, error) {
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
		raw, err := os.ReadFile(path) //nolint:gosec // CLI/server reads operator-specified file path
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
	if err := finalizeOfflineContract(ctx, &policy); err != nil {
		return zero, err
	}
	return policy, nil
}

func finalizeOfflineContract(ctx context.Context, policy *offlineContract) error {
	if err := applyOfflineContractCentralConfig(ctx, policy); err != nil {
		return err
	}
	if err := applyOfflineContractEnv(policy); err != nil {
		return err
	}
	if err := parseOfflineValkeyCluster(policy); err != nil {
		return err
	}
	return validateOfflineContract(*policy)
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

func applyOfflineContractCentralConfig(ctx context.Context, policy *offlineContract) error {
	bindings, err := control.ParseCentralConfigBindings(os.Getenv)
	if err != nil {
		return err
	}
	if !bindings.Enabled {
		return nil
	}
	syncer, err := control.NewCentralConfigSync(bindings, nil)
	if err != nil {
		return err
	}
	patch, err := syncer.ResolvePatch(ctx)
	if err != nil {
		return err
	}
	return applyCentralConfigPatch(policy, patch)
}

func applyCentralConfigPatch(policy *offlineContract, patch control.CentralConfigPolicyPatch) error {
	for _, field := range []struct {
		name  string
		value int64
		dst   *int64
	}{
		{"heartbeat_interval_ms", patch.HeartbeatIntervalMS, &policy.HeartbeatIntervalMS},
		{"accept_ttl_ms", patch.AcceptTTLMS, &policy.AcceptTTLMS},
		{"running_lease_ttl_ms", patch.RunningLeaseTTLMS, &policy.RunningLeaseTTLMS},
		{"reaper_interval_ms", patch.ReaperIntervalMS, &policy.ReaperIntervalMS},
		{"failover_budget_ms", patch.FailoverBudgetMS, &policy.FailoverBudgetMS},
		{"self_fence_margin_ms", patch.SelfFenceMarginMS, &policy.SelfFenceMarginMS},
		{"node_jwt_max_ttl_sec", patch.NodeJWTMaxTTLSec, &policy.NodeJWTMaxTTLSec},
	} {
		if field.value < 0 {
			return fmt.Errorf("central config %s must be positive, got %d", field.name, field.value)
		}
		if field.value > 0 {
			*field.dst = field.value
		}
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

// snapshotPushConfig holds the opt-in, disabled-by-default configuration for
// pushing signed Orchestra fleet snapshots to ChefStatus.
type snapshotPushConfig struct {
	Enabled               bool
	Endpoint              string
	Project               string
	ScopeKey              string
	SecretFiles           []string
	Secrets               []string
	Headers               map[string]string
	HeaderFiles           map[string]string
	OAuth                 *webhook.SnapshotPushOAuthConfig
	Interval              time.Duration
	Timeout               time.Duration
	FreshnessSeconds      int
	MaxItems              int
	MaxAttempts           int
	RetryPolicy           webhook.RetryPolicy
	AllowInsecureLoopback bool
	OwnerPlane            string
}

// loadSnapshotPushConfigFromEnv reads the opt-in snapshot push configuration
// from Class-B/C environment variables. When CHEF_STATUS_PUSH_ENABLED is unset
// or false, pushing stays disabled so existing deployments without push
// credentials continue to boot cleanly.
func loadSnapshotPushConfigFromEnv() (snapshotPushConfig, error) {
	var cfg snapshotPushConfig
	enabled, err := parseOptionalEnvBool("CHEF_STATUS_PUSH_ENABLED")
	if err != nil {
		return cfg, err
	}
	if !enabled {
		return cfg, nil
	}
	cfg.Enabled = true
	cfg.Project = strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_PROJECT"))
	cfg.ScopeKey = strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_SCOPE_KEY"))
	cfg.OwnerPlane = strings.ToLower(strings.TrimSpace(os.Getenv("CHEF_STATUS_PUSH_OWNER_PLANE")))
	cfg.AllowInsecureLoopback, err = parseOptionalEnvBool("CHEF_STATUS_PUSH_ALLOW_INSECURE_LOOPBACK")
	if err != nil {
		return cfg, err
	}
	cfg.Endpoint, err = resolveSnapshotPushEndpoint(os.Getenv("CHEF_STATUS_PUSH_URL"), cfg.Project)
	if err != nil {
		return cfg, err
	}
	cfg.SecretFiles, cfg.Secrets, err = webhook.LoadSnapshotPushSecretsFromEnv()
	if err != nil {
		return cfg, err
	}
	cfg.Headers, cfg.HeaderFiles, err = webhook.LoadSnapshotPushHeadersFromEnv()
	if err != nil {
		return cfg, err
	}
	cfg.OAuth, err = webhook.LoadSnapshotPushOAuthFromEnv()
	if err != nil {
		return cfg, err
	}
	cfg.Interval, err = valkeyboot.ParseEnvMillis("CHEF_STATUS_PUSH_INTERVAL_MS")
	if err != nil {
		return cfg, err
	}
	cfg.Timeout, err = valkeyboot.ParseEnvMillis("CHEF_STATUS_PUSH_TIMEOUT_MS")
	if err != nil {
		return cfg, err
	}
	cfg.FreshnessSeconds, err = envInt("CHEF_STATUS_PUSH_FRESHNESS_SEC")
	if err != nil {
		return cfg, err
	}
	cfg.MaxItems, err = envInt("CHEF_STATUS_PUSH_MAX_ITEMS")
	if err != nil {
		return cfg, err
	}
	cfg.MaxAttempts, err = envInt("CHEF_STATUS_PUSH_MAX_ATTEMPTS")
	if err != nil {
		return cfg, err
	}
	cfg.RetryPolicy, err = loadSnapshotPushRetryPolicyFromEnv()
	if err != nil {
		return cfg, err
	}
	if err := validateSnapshotPushConfig(cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func loadSnapshotPushRetryPolicyFromEnv() (webhook.RetryPolicy, error) {
	var policy webhook.RetryPolicy
	var err error
	policy.InitialBackoff, err = valkeyboot.ParseEnvMillis("CHEF_STATUS_PUSH_RETRY_INITIAL_BACKOFF_MS")
	if err != nil {
		return policy, err
	}
	policy.MaxBackoff, err = valkeyboot.ParseEnvMillis("CHEF_STATUS_PUSH_RETRY_MAX_BACKOFF_MS")
	if err != nil {
		return policy, err
	}
	policy.MaxRetryAfter, err = valkeyboot.ParseEnvMillis("CHEF_STATUS_PUSH_RETRY_MAX_RETRY_AFTER_MS")
	if err != nil {
		return policy, err
	}
	return policy, nil
}

func parseOptionalEnvBool(name string) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: expected boolean", name, raw)
	}
	return value, nil
}

func resolveSnapshotPushEndpoint(rawURL, project string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", fmt.Errorf("CHEF_STATUS_PUSH_URL is required when CHEF_STATUS_PUSH_ENABLED is true")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("invalid CHEF_STATUS_PUSH_URL %q", rawURL)
	}
	if project != "" {
		if strings.ContainsAny(project, "/\\\r\n") || project == "." || project == ".." {
			return "", fmt.Errorf("invalid CHEF_STATUS_PUSH_PROJECT %q", project)
		}
		const suffix = "/provider-snapshots"
		trimmedPath := strings.TrimRight(u.Path, "/")
		if strings.HasSuffix(trimmedPath, suffix) {
			expectedPath := "/v1/projects/" + project + suffix
			escapedExpected := "/v1/projects/" + url.PathEscape(project) + suffix
			escapedPath := strings.TrimRight(u.EscapedPath(), "/")
			if !strings.HasSuffix(trimmedPath, expectedPath) && !strings.HasSuffix(escapedPath, escapedExpected) {
				return "", fmt.Errorf("CHEF_STATUS_PUSH_URL project does not match CHEF_STATUS_PUSH_PROJECT %q", project)
			}
		} else {
			u.Path = trimmedPath + "/v1/projects/" + project + suffix
			u.RawPath = ""
		}
	}
	return u.String(), nil
}

func validateSnapshotPushConfig(cfg snapshotPushConfig) error {
	if !cfg.Enabled {
		return nil
	}
	if cfg.ScopeKey == "" || strings.ContainsAny(cfg.ScopeKey, "\r\n") {
		return fmt.Errorf("CHEF_STATUS_PUSH_SCOPE_KEY must be a non-empty single-line string when CHEF_STATUS_PUSH_ENABLED is true")
	}
	if len(cfg.SecretFiles) == 0 && len(cfg.Secrets) == 0 {
		return fmt.Errorf("snapshot push requires CHEF_STATUS_PUSH_SECRET_FILE, CHEF_STATUS_PUSH_SECRET_FILES, CHEF_STATUS_PUSH_SECRET, or CHEF_STATUS_PUSH_SECRETS")
	}
	if cfg.Interval <= 0 {
		return fmt.Errorf("CHEF_STATUS_PUSH_INTERVAL_MS must be positive when CHEF_STATUS_PUSH_ENABLED is true")
	}
	if cfg.Timeout <= 0 {
		return fmt.Errorf("CHEF_STATUS_PUSH_TIMEOUT_MS must be positive when CHEF_STATUS_PUSH_ENABLED is true")
	}
	if cfg.FreshnessSeconds < 0 {
		return fmt.Errorf("CHEF_STATUS_PUSH_FRESHNESS_SEC must be non-negative")
	}
	if cfg.MaxItems < 0 {
		return fmt.Errorf("CHEF_STATUS_PUSH_MAX_ITEMS must be non-negative")
	}
	if cfg.MaxAttempts < 0 {
		return fmt.Errorf("CHEF_STATUS_PUSH_MAX_ATTEMPTS must be non-negative")
	}
	if cfg.OwnerPlane != "" {
		if err := domain.ValidatePlanes([]string{cfg.OwnerPlane}); err != nil {
			return fmt.Errorf("invalid CHEF_STATUS_PUSH_OWNER_PLANE %q: %w", cfg.OwnerPlane, err)
		}
	}
	if err := validateSnapshotPushRetryPolicy(cfg); err != nil {
		return err
	}
	if _, err := newSnapshotEmitterFromConfig(cfg); err != nil {
		return err
	}
	return nil
}

func validateSnapshotPushRetryPolicy(cfg snapshotPushConfig) error {
	retryConfigured := cfg.RetryPolicy.InitialBackoff != 0 ||
		cfg.RetryPolicy.MaxBackoff != 0 ||
		cfg.RetryPolicy.MaxRetryAfter != 0
	if cfg.MaxAttempts > 1 || retryConfigured {
		if err := cfg.RetryPolicy.Validate(); err != nil {
			return fmt.Errorf("CHEF_STATUS_PUSH_MAX_ATTEMPTS > 1 requires valid CHEF_STATUS_PUSH_RETRY_* policy: %w", err)
		}
	}
	return nil
}
