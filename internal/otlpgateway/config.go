// Package otlpgateway implements a stdlib Go OTLP/HTTP fan-out gateway that
// centralizes EU vendor routing, PII scrubbing, canonical attribute stamping,
// credential management, and 15-pair live parity tracking for core ChefGroep
// services.
package otlpgateway

import (
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

const (
	defaultDatadogSite           = "datadoghq.eu"
	defaultPostHogHost           = "https://eu.i.posthog.com"
	defaultQueueSize             = 2048
	defaultWorkers               = 4
	maxWorkers                   = 64
	defaultExportTimeout         = 5 * time.Second
	defaultMaxBodyBytes          = 2 << 20 // 2 MiB
	defaultSpilloverBytes        = 16 << 20
	defaultSpilloverSegmentBytes = 1 << 20 // 1 MiB
)

// AuthConfig configures mutual/authenticated gateway ingress. At least one
// authentication method (BearerTokens or CFAccessClientID+CFAccessClientSecret)
// must be configured so unauthenticated traffic is always rejected.
type AuthConfig struct {
	BearerTokens         []string
	CFAccessClientID     string
	CFAccessClientSecret string
}

// DatadogConfig configures centralized Datadog EU Logs intake.
// Site defaults exclusively to datadoghq.eu.
type DatadogConfig struct {
	APIKey    string
	Site      string
	IntakeURL string
}

// PostHogConfig configures isolated dev and prod PostHog EU projects.
type PostHogConfig struct {
	ProdAPIKey string
	DevAPIKey  string
	Host       string
}

// OTLPForwardConfig configures optional generic authenticated OTLP forwarding.
type OTLPForwardConfig struct {
	Endpoint   string
	RawHeaders string
	Headers    map[string]string
}

// SentryConfig maps per-service Sentry project slugs (cg-status, cg-orchestra,
// cg-spoor, cg-chef-hub, cg-api-auth) to their respective DSNs.
type SentryConfig struct {
	ProjectDSNs map[string]string
}

// Config configures a Gateway instance.
type Config struct {
	Auth                     AuthConfig
	Datadog                  DatadogConfig
	PostHog                  PostHogConfig
	OTLPForward              OTLPForwardConfig
	Sentry                   SentryConfig
	Client                   observability.Doer
	QueueSize                int
	Workers                  int
	ExportTimeout            time.Duration
	MaxBodyBytes             int64
	SpilloverDir             string
	SpilloverMaxBytes        int64
	SpilloverSegmentMaxBytes int64
}

// Validate checks configuration invariants and applies safe EU defaults.
func (c *Config) Validate() error {
	if !c.Auth.hasCredentials() {
		return fmt.Errorf("otlpgateway: at least one auth credential (bearer token or CF Access service token) is required")
	}
	if c.Client == nil {
		return fmt.Errorf("otlpgateway: HTTP client is required")
	}
	if c.QueueSize <= 0 {
		c.QueueSize = defaultQueueSize
	}
	if c.Workers < 0 || c.Workers > maxWorkers {
		return fmt.Errorf("otlpgateway: workers %d out of bounds (1..%d)", c.Workers, maxWorkers)
	}
	if c.Workers == 0 {
		c.Workers = defaultWorkers
	}
	if c.ExportTimeout <= 0 {
		c.ExportTimeout = defaultExportTimeout
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	}
	if err := c.validateSpillover(); err != nil {
		return err
	}
	if err := c.validateDatadog(); err != nil {
		return err
	}
	if err := c.validatePostHog(); err != nil {
		return err
	}
	if err := c.validateOTLPForward(); err != nil {
		return err
	}
	return c.validateSentry()
}

func (c *Config) validateSpillover() error {
	if c.SpilloverMaxBytes <= 0 {
		c.SpilloverMaxBytes = defaultSpilloverBytes
	}
	if c.SpilloverSegmentMaxBytes < 0 {
		return fmt.Errorf("otlpgateway: invalid spillover segment max bytes %d", c.SpilloverSegmentMaxBytes)
	}
	if c.SpilloverSegmentMaxBytes == 0 {
		c.SpilloverSegmentMaxBytes = defaultSpilloverSegmentBytes
	}
	if c.SpilloverSegmentMaxBytes > c.SpilloverMaxBytes {
		c.SpilloverSegmentMaxBytes = c.SpilloverMaxBytes
	}
	return nil
}

func (c *Config) validateDatadog() error {
	c.Datadog.APIKey = strings.TrimSpace(c.Datadog.APIKey)
	c.Datadog.IntakeURL = strings.TrimSpace(c.Datadog.IntakeURL)
	site := strings.ToLower(strings.TrimSpace(c.Datadog.Site))
	if site == "" {
		site = defaultDatadogSite
	}
	if site != defaultDatadogSite {
		return fmt.Errorf("otlpgateway: unsupported Datadog site %q (only %s is permitted)", site, defaultDatadogSite)
	}
	c.Datadog.Site = site
	if c.Datadog.IntakeURL != "" {
		if err := validateHTTPURL(c.Datadog.IntakeURL); err != nil {
			return fmt.Errorf("otlpgateway: invalid Datadog intake URL: %w", err)
		}
	}
	return nil
}

func (c *Config) validatePostHog() error {
	c.PostHog.ProdAPIKey = strings.TrimSpace(c.PostHog.ProdAPIKey)
	c.PostHog.DevAPIKey = strings.TrimSpace(c.PostHog.DevAPIKey)
	host := strings.TrimRight(strings.TrimSpace(c.PostHog.Host), "/")
	if host == "" {
		host = defaultPostHogHost
	}
	if err := validateHTTPURL(host); err != nil {
		return fmt.Errorf("otlpgateway: invalid PostHog host: %w", err)
	}
	c.PostHog.Host = host
	return nil
}

func (c *Config) validateOTLPForward() error {
	c.OTLPForward.Endpoint = strings.TrimRight(strings.TrimSpace(c.OTLPForward.Endpoint), "/")
	if c.OTLPForward.Endpoint == "" {
		return nil
	}
	if err := validateHTTPURL(c.OTLPForward.Endpoint); err != nil {
		return fmt.Errorf("otlpgateway: invalid downstream OTLP endpoint: %w", err)
	}
	if strings.TrimSpace(c.OTLPForward.RawHeaders) != "" {
		parsed, err := observability.ParseOTLPHeaders(c.OTLPForward.RawHeaders)
		if err != nil {
			return fmt.Errorf("otlpgateway: invalid downstream OTLP headers: %w", err)
		}
		if c.OTLPForward.Headers == nil {
			c.OTLPForward.Headers = parsed
		} else {
			for k, v := range parsed {
				if _, exists := c.OTLPForward.Headers[k]; !exists {
					c.OTLPForward.Headers[k] = v
				}
			}
		}
	}
	return nil
}

func (c *Config) validateSentry() error {
	for slug, rawDSN := range c.Sentry.ProjectDSNs {
		dsn := strings.TrimSpace(rawDSN)
		if dsn == "" {
			continue
		}
		if _, err := parseSentryDSN(dsn); err != nil {
			return fmt.Errorf("otlpgateway: invalid Sentry DSN for project %q: %w", slug, err)
		}
	}
	return nil
}

func validateHTTPURL(raw string) error {
	if raw == "" || strings.ContainsAny(raw, " \t\r\n") {
		return fmt.Errorf("empty or contains whitespace")
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" {
		return fmt.Errorf("must be http or https URL with host")
	}
	return nil
}

// ConfigFromEnv loads gateway configuration from environment variables.
func ConfigFromEnv(client observability.Doer) (Config, error) {
	cfg := Config{
		Client: client,
		Auth: AuthConfig{
			BearerTokens:         splitCSV(os.Getenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN")),
			CFAccessClientID:     strings.TrimSpace(os.Getenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_ID")),
			CFAccessClientSecret: strings.TrimSpace(os.Getenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_SECRET")),
		},
		Datadog: DatadogConfig{
			APIKey:    strings.TrimSpace(os.Getenv("DD_API_KEY")),
			Site:      strings.TrimSpace(os.Getenv("DD_SITE")),
			IntakeURL: strings.TrimSpace(os.Getenv("DD_LOGS_INTAKE_URL")),
		},
		PostHog: PostHogConfig{
			ProdAPIKey: firstEnv("POSTHOG_PROD_API_KEY", "POSTHOG_API_KEY"),
			DevAPIKey:  strings.TrimSpace(os.Getenv("POSTHOG_DEV_API_KEY")),
			Host:       firstEnv("POSTHOG_HOST", "POSTHOG_INGEST_HOST"),
		},
		OTLPForward: OTLPForwardConfig{
			Endpoint:   strings.TrimSpace(os.Getenv("DOWNSTREAM_OTLP_ENDPOINT")),
			RawHeaders: os.Getenv("DOWNSTREAM_OTLP_HEADERS"),
		},
		Sentry: SentryConfig{
			ProjectDSNs: map[string]string{
				"cg-status":    strings.TrimSpace(os.Getenv("SENTRY_DSN_CG_STATUS")),
				"cg-orchestra": strings.TrimSpace(os.Getenv("SENTRY_DSN_CG_ORCHESTRA")),
				"cg-spoor":     strings.TrimSpace(os.Getenv("SENTRY_DSN_CG_SPOOR")),
				"cg-chef-hub":  strings.TrimSpace(os.Getenv("SENTRY_DSN_CG_CHEF_HUB")),
				"cg-api-auth":  strings.TrimSpace(os.Getenv("SENTRY_DSN_CG_API_AUTH")),
			},
		},
		SpilloverDir: strings.TrimSpace(os.Getenv("CHEF_OTLP_GATEWAY_SPILLOVER_DIR")),
	}
	var err error
	if cfg.QueueSize, err = parseOptionalInt("CHEF_OTLP_GATEWAY_QUEUE_SIZE"); err != nil {
		return cfg, err
	}
	if cfg.Workers, err = parseOptionalInt("CHEF_OTLP_GATEWAY_WORKERS"); err != nil {
		return cfg, err
	}
	if cfg.ExportTimeout, err = parseOptionalMillis("CHEF_OTLP_GATEWAY_EXPORT_TIMEOUT_MS"); err != nil {
		return cfg, err
	}
	if cfg.SpilloverMaxBytes, err = parseOptionalInt64("CHEF_OTLP_GATEWAY_SPILLOVER_MAX_BYTES"); err != nil {
		return cfg, err
	}
	if cfg.SpilloverSegmentMaxBytes, err = parseOptionalInt64("CHEF_OTLP_GATEWAY_SPILLOVER_SEGMENT_MAX_BYTES"); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func splitCSV(raw string) []string {
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func parseOptionalInt(name string) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("otlpgateway: invalid %s %q", name, raw)
	}
	return v, nil
}

func parseOptionalInt64(name string) (int64, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("otlpgateway: invalid %s %q", name, raw)
	}
	return v, nil
}

func parseOptionalMillis(name string) (time.Duration, error) {
	ms, err := parseOptionalInt64(name)
	if err != nil || ms == 0 {
		return 0, err
	}
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("otlpgateway: %s %d overflows duration", name, ms)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
