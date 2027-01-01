package direct

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// EnvBridgeConfig names the optional environment variable pointing to a
// Class-C JSON configuration file for `chef-bridge serve-webhook`.
const EnvBridgeConfig = "CHEF_BRIDGE_CONFIG"

// ServeWebhookConfig is the Class-C JSON configuration document accepted by
// `chef-bridge serve-webhook --config <path>` (or CHEF_BRIDGE_CONFIG).
type ServeWebhookConfig struct {
	SchemaVersion     int    `json:"schema_version"`
	Listen            string `json:"listen"`
	Path              string `json:"path"`
	Policy            string `json:"policy"`
	WebhookSecretFile string `json:"webhook_secret_file"`
	Endpoint          string `json:"endpoint,omitempty"`
	ReadTimeoutMs     int64  `json:"read_timeout_ms"`
	WriteTimeoutMs    int64  `json:"write_timeout_ms"`
	IdleTimeoutMs     int64  `json:"idle_timeout_ms"`
	ControlTimeoutMs  int64  `json:"control_timeout_ms"`
	ShutdownTimeoutMs int64  `json:"shutdown_timeout_ms"`
	DirectTrigger     bool   `json:"direct_trigger,omitempty"`
	GitHubAPIURL      string `json:"github_api_url,omitempty"`
	GitHubTokenFile   string `json:"github_token_file,omitempty"`
	RouteInventory    string `json:"route_inventory,omitempty"`
	ClassifierCommand string `json:"classifier_command,omitempty"`
}

func loadServeWebhookConfig(path string) (ServeWebhookConfig, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads operator-configured Class-C config file
	if err != nil {
		return ServeWebhookConfig{}, fmt.Errorf("read --config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cfg ServeWebhookConfig
	if err := dec.Decode(&cfg); err != nil {
		return ServeWebhookConfig{}, fmt.Errorf("parse --config %s: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return ServeWebhookConfig{}, fmt.Errorf("parse --config %s: trailing data after JSON document", path)
		}
		return ServeWebhookConfig{}, fmt.Errorf("parse --config %s: %w", path, err)
	}
	if cfg.SchemaVersion != 1 {
		return ServeWebhookConfig{}, fmt.Errorf("invalid --config %s: schema_version %d must be 1", path, cfg.SchemaVersion)
	}
	return cfg, nil
}

func applyServeWebhookConfig(opts *serveWebhookOptions, cfg ServeWebhookConfig) {
	opts.listen = strings.TrimSpace(cfg.Listen)
	opts.path = strings.TrimSpace(cfg.Path)
	opts.policyPath = strings.TrimSpace(cfg.Policy)
	opts.secretFile = strings.TrimSpace(cfg.WebhookSecretFile)
	if cfg.ReadTimeoutMs > 0 {
		opts.readTimeout = time.Duration(cfg.ReadTimeoutMs) * time.Millisecond
	}
	if cfg.WriteTimeoutMs > 0 {
		opts.writeTimeout = time.Duration(cfg.WriteTimeoutMs) * time.Millisecond
	}
	if cfg.IdleTimeoutMs > 0 {
		opts.idleTimeout = time.Duration(cfg.IdleTimeoutMs) * time.Millisecond
	}
	if cfg.ControlTimeoutMs > 0 {
		opts.controlTimeout = time.Duration(cfg.ControlTimeoutMs) * time.Millisecond
	}
	if cfg.ShutdownTimeoutMs > 0 {
		opts.shutdownTimeout = time.Duration(cfg.ShutdownTimeoutMs) * time.Millisecond
	}
	opts.directTrigger = cfg.DirectTrigger
	opts.githubAPIURL = strings.TrimSpace(cfg.GitHubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(cfg.GitHubTokenFile)
	opts.routeInventory = strings.TrimSpace(cfg.RouteInventory)
	opts.classifierCommand = strings.TrimSpace(cfg.ClassifierCommand)
}

type serveWebhookFlagValues struct {
	listen            string
	path              string
	policyPath        string
	secretFile        string
	readTimeout       time.Duration
	writeTimeout      time.Duration
	idleTimeout       time.Duration
	controlTimeout    time.Duration
	shutdownTimeout   time.Duration
	directTrigger     bool
	githubAPIURL      string
	githubTokenFile   string
	routeInventory    string
	classifierCommand string
}

func applyFlagOverrides(opts *serveWebhookOptions, setFlags map[string]bool, vals serveWebhookFlagValues) {
	if setFlags["listen"] {
		opts.listen = strings.TrimSpace(vals.listen)
	}
	if setFlags["path"] {
		opts.path = strings.TrimSpace(vals.path)
	}
	if setFlags["policy"] {
		opts.policyPath = strings.TrimSpace(vals.policyPath)
	}
	if setFlags["webhook-secret-file"] {
		opts.secretFile = strings.TrimSpace(vals.secretFile)
	}
	if setFlags["read-timeout"] {
		opts.readTimeout = vals.readTimeout
	}
	if setFlags["write-timeout"] {
		opts.writeTimeout = vals.writeTimeout
	}
	if setFlags["idle-timeout"] {
		opts.idleTimeout = vals.idleTimeout
	}
	if setFlags["control-timeout"] {
		opts.controlTimeout = vals.controlTimeout
	}
	if setFlags["shutdown-timeout"] {
		opts.shutdownTimeout = vals.shutdownTimeout
	}
	if setFlags["direct-trigger"] {
		opts.directTrigger = vals.directTrigger
	}
	if setFlags["github-api-url"] {
		opts.githubAPIURL = strings.TrimSpace(vals.githubAPIURL)
	}
	if setFlags["github-token-file"] {
		opts.githubTokenFile = strings.TrimSpace(vals.githubTokenFile)
	}
	if setFlags["route-inventory"] {
		opts.routeInventory = strings.TrimSpace(vals.routeInventory)
	}
	if setFlags["classifier-command"] {
		opts.classifierCommand = strings.TrimSpace(vals.classifierCommand)
	}
}
