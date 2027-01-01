package direct

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// EnvBridgeConfig is the optional environment variable pointing to a versioned
// Class-C JSON webhook ingress configuration file.
const EnvBridgeConfig = "CHEF_BRIDGE_CONFIG"

const (
	webhookConfigSchemaVersion = 1
	maxDurationMillis          = math.MaxInt64 / int64(time.Millisecond)
)

// WebhookFileConfig is the versioned Class-C JSON configuration for
// `chef-bridge serve-webhook` (matching the configs/relay.json pattern).
type WebhookFileConfig struct {
	SchemaVersion     int    `json:"schema_version"`
	Listen            string `json:"listen"`
	Path              string `json:"path"`
	PolicyPath        string `json:"policy_path"`
	WebhookSecretFile string `json:"webhook_secret_file,omitempty"`
	Endpoint          string `json:"endpoint,omitempty"`
	ReadTimeoutMS     int64  `json:"read_timeout_ms"`
	WriteTimeoutMS    int64  `json:"write_timeout_ms"`
	IdleTimeoutMS     int64  `json:"idle_timeout_ms"`
	ControlTimeoutMS  int64  `json:"control_timeout_ms"`
	ShutdownTimeoutMS int64  `json:"shutdown_timeout_ms"`
}

// LoadWebhookFileConfig reads, strictly decodes, and validates a versioned
// Class-C JSON webhook config file. Relative policy_path and
// webhook_secret_file entries are resolved against the config file directory.
func LoadWebhookFileConfig(path string) (WebhookFileConfig, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-configured bridge config path
	if err != nil {
		return WebhookFileConfig{}, fmt.Errorf("read bridge config %s: %w", path, err)
	}
	cfg, err := decodeWebhookFileConfig(raw)
	if err != nil {
		return WebhookFileConfig{}, fmt.Errorf("parse bridge config %s: %w", path, err)
	}
	if err := cfg.validate(); err != nil {
		return WebhookFileConfig{}, fmt.Errorf("invalid bridge config %s: %w", path, err)
	}
	baseDir := filepath.Dir(path)
	if cfg.PolicyPath != "" && !filepath.IsAbs(cfg.PolicyPath) {
		cfg.PolicyPath = filepath.Join(baseDir, cfg.PolicyPath)
	}
	if cfg.WebhookSecretFile != "" && !filepath.IsAbs(cfg.WebhookSecretFile) {
		cfg.WebhookSecretFile = filepath.Join(baseDir, cfg.WebhookSecretFile)
	}
	return cfg, nil
}

func decodeWebhookFileConfig(raw []byte) (WebhookFileConfig, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cfg WebhookFileConfig
	if err := dec.Decode(&cfg); err != nil {
		return WebhookFileConfig{}, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return WebhookFileConfig{}, errors.New("trailing data after JSON document")
		}
		return WebhookFileConfig{}, err
	}
	cfg.Listen = strings.TrimSpace(cfg.Listen)
	cfg.Path = strings.TrimSpace(cfg.Path)
	cfg.PolicyPath = strings.TrimSpace(cfg.PolicyPath)
	cfg.WebhookSecretFile = strings.TrimSpace(cfg.WebhookSecretFile)
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	return cfg, nil
}

func (c WebhookFileConfig) validate() error {
	if c.SchemaVersion != webhookConfigSchemaVersion {
		return fmt.Errorf("schema_version %d is not supported (want %d)", c.SchemaVersion, webhookConfigSchemaVersion)
	}
	if c.Listen == "" || c.Path == "" || c.PolicyPath == "" {
		return errors.New("listen, path and policy_path must be non-empty")
	}
	if !validIngressPath(c.Path) {
		return errors.New("path must be a clean exact non-root slash path without whitespace, wildcard braces, query or fragment")
	}
	for _, entry := range []struct {
		name string
		ms   int64
	}{
		{"read_timeout_ms", c.ReadTimeoutMS},
		{"write_timeout_ms", c.WriteTimeoutMS},
		{"idle_timeout_ms", c.IdleTimeoutMS},
		{"control_timeout_ms", c.ControlTimeoutMS},
		{"shutdown_timeout_ms", c.ShutdownTimeoutMS},
	} {
		if entry.ms <= 0 || entry.ms > maxDurationMillis {
			return fmt.Errorf("%s must be between 1 and %d", entry.name, maxDurationMillis)
		}
	}
	return nil
}

func (c WebhookFileConfig) applyDefaults(opts *serveWebhookOptions, endpoint *string) {
	opts.listen = c.Listen
	opts.path = c.Path
	opts.policyPath = c.PolicyPath
	opts.secretFile = c.WebhookSecretFile
	opts.readTimeout = time.Duration(c.ReadTimeoutMS) * time.Millisecond
	opts.writeTimeout = time.Duration(c.WriteTimeoutMS) * time.Millisecond
	opts.idleTimeout = time.Duration(c.IdleTimeoutMS) * time.Millisecond
	opts.controlTimeout = time.Duration(c.ControlTimeoutMS) * time.Millisecond
	opts.shutdownTimeout = time.Duration(c.ShutdownTimeoutMS) * time.Millisecond
	if c.Endpoint != "" {
		*endpoint = c.Endpoint
	}
}
