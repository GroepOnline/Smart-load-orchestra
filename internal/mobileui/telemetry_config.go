package mobileui

import (
	"net/url"
	"os"
	"strconv"
	"strings"
)

const (
	// EnvTelemetrySentryDSN configures the opt-in EU Sentry DSN for the mobile PWA.
	EnvTelemetrySentryDSN = "CHEF_MOBILE_UI_SENTRY_DSN"
	// EnvTelemetryPostHogKey configures the opt-in PostHog EU project API key for the mobile PWA.
	EnvTelemetryPostHogKey = "CHEF_MOBILE_UI_POSTHOG_KEY"
	// EnvTelemetryPostHogHost configures the opt-in PostHog EU ingest host (defaults to https://eu.i.posthog.com).
	EnvTelemetryPostHogHost = "CHEF_MOBILE_UI_POSTHOG_HOST"

	defaultMobilePostHogEUHost = "https://eu.i.posthog.com"
)

var allowedMobilePostHogEUHosts = map[string]struct{}{
	"https://eu.i.posthog.com":   {},
	"https://k.chefgroep.online": {},
}

// TelemetryConfig configures opt-in, EU-only browser telemetry for the mobile PWA.
// Leaving SentryDSN and PostHogKey empty disables browser telemetry cleanly.
type TelemetryConfig struct {
	SentryDSN   string
	PostHogKey  string
	PostHogHost string
	Environment string
	Release     string
}

type telemetryConfigDocument struct {
	SentryDSN   string `json:"sentry_dsn,omitempty"`
	PostHogKey  string `json:"posthog_key,omitempty"`
	PostHogHost string `json:"posthog_host,omitempty"`
	Environment string `json:"environment,omitempty"`
	Release     string `json:"release,omitempty"`
}

// ResolveTelemetryConfig loads opt-in mobile PWA EU telemetry settings from environment variables.
func ResolveTelemetryConfig(environment, release string) TelemetryConfig {
	return TelemetryConfig{
		SentryDSN:   strings.TrimSpace(os.Getenv(EnvTelemetrySentryDSN)),
		PostHogKey:  strings.TrimSpace(os.Getenv(EnvTelemetryPostHogKey)),
		PostHogHost: strings.TrimSpace(os.Getenv(EnvTelemetryPostHogHost)),
		Environment: strings.TrimSpace(environment),
		Release:     strings.TrimSpace(release),
	}
}

// BuildContentSecurityPolicyWithTelemetry returns the strict Content-Security-Policy header
// for /app/* responses, appending only validated OAuth issuer and EU telemetry origins to connect-src.
func BuildContentSecurityPolicyWithTelemetry(issuer string, telemetry TelemetryConfig) string {
	connectOrigins := []string{"'self'", "ws:", "wss:"}
	seen := map[string]struct{}{}
	appendConnect := func(origin string) {
		if origin == "" {
			return
		}
		if _, dup := seen[origin]; dup {
			return
		}
		seen[origin] = struct{}{}
		connectOrigins = append(connectOrigins, origin)
	}

	formAction := "'self'"
	if origin, ok := validateIssuerOrigin(issuer); ok {
		appendConnect(origin)
		formAction += " " + origin
	}
	if _, sentryOrigin, ok := validateEUSentryDSN(telemetry.SentryDSN); ok {
		appendConnect(sentryOrigin)
	}
	if postHogOrigin, ok := resolveEUPostHogOrigin(telemetry); ok {
		appendConnect(postHogOrigin)
	}
	return "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; " +
		"connect-src " + strings.Join(connectOrigins, " ") + "; manifest-src 'self'; worker-src 'self'; base-uri 'self'; " +
		"form-action " + formAction + "; frame-ancestors 'none'"
}

func buildTelemetryConfigDocument(cfg TelemetryConfig) *telemetryConfigDocument {
	doc := &telemetryConfigDocument{
		Environment: strings.TrimSpace(cfg.Environment),
		Release:     strings.TrimSpace(cfg.Release),
	}
	if dsn, _, ok := validateEUSentryDSN(cfg.SentryDSN); ok {
		doc.SentryDSN = dsn
	}
	if postHogOrigin, ok := resolveEUPostHogOrigin(cfg); ok {
		doc.PostHogKey = strings.TrimSpace(cfg.PostHogKey)
		doc.PostHogHost = postHogOrigin
	}
	if doc.SentryDSN == "" && doc.PostHogKey == "" {
		return nil
	}
	return doc
}

func resolveEUPostHogOrigin(cfg TelemetryConfig) (string, bool) {
	key := strings.TrimSpace(cfg.PostHogKey)
	if key == "" || strings.ContainsAny(key, " \t\r\n") {
		return "", false
	}
	rawHost := strings.TrimSpace(cfg.PostHogHost)
	if rawHost == "" {
		rawHost = defaultMobilePostHogEUHost
	}
	return validateEUPostHogOrigin(rawHost)
}

func validateEUPostHogOrigin(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n;,*") {
		return "", false
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User != nil || parsed.Host == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", false
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return "", false
	}
	scheme := strings.ToLower(parsed.Scheme)
	origin := scheme + "://" + parsed.Host
	if scheme == "http" && isLoopbackHost(parsed.Hostname()) {
		return origin, true
	}
	if scheme != "https" {
		return "", false
	}
	_, allowed := allowedMobilePostHogEUHosts[strings.ToLower(origin)]
	return strings.ToLower(origin), allowed
}

func validateEUSentryDSN(raw string) (string, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n;,*") {
		return "", "", false
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", "", false
	}
	if !hasValidSentryDSNUser(parsed.User) || !isValidSentryProjectPath(parsed.Path) {
		return "", "", false
	}
	scheme := strings.ToLower(parsed.Scheme)
	hostname := strings.ToLower(parsed.Hostname())
	if !isAllowedSentrySchemeHost(scheme, hostname) {
		return "", "", false
	}
	return trimmed, scheme + "://" + parsed.Host, true
}

func hasValidSentryDSNUser(user *url.Userinfo) bool {
	if user == nil || user.Username() == "" {
		return false
	}
	_, hasPassword := user.Password()
	return !hasPassword
}

func isValidSentryProjectPath(path string) bool {
	projectID := strings.Trim(path, "/")
	if projectID == "" || strings.Contains(projectID, "/") {
		return false
	}
	_, err := strconv.ParseUint(projectID, 10, 64)
	return err == nil
}

func isAllowedSentrySchemeHost(scheme, hostname string) bool {
	if scheme == "http" && isLoopbackHost(hostname) {
		return true
	}
	return scheme == "https" && isEUSentryHost(hostname)
}

func isEUSentryHost(hostname string) bool {
	return hostname == "ingest.de.sentry.io" ||
		strings.HasSuffix(hostname, ".ingest.de.sentry.io") ||
		strings.HasSuffix(hostname, ".de.sentry.io")
}
