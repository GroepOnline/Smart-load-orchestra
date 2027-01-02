package mobileui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTelemetryConfigEUValidationAndCSP(t *testing.T) {
	t.Run("valid EU Sentry DSN and PostHog EU host update connect-src and auth-config", func(t *testing.T) {
		mux := http.NewServeMux()
		Mount(mux, true, AuthConfig{
			Issuer:   "https://auth.chefgroep.online",
			ClientID: "orchestra-mobile-pwa",
			Telemetry: TelemetryConfig{
				SentryDSN:   "https://publickey@o450000000.ingest.de.sentry.io/450000001",
				PostHogKey:  "phc_eu_mobile_key",
				Environment: "production",
				Release:     "0.1.0",
			},
		})

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/auth-config.json", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /app/auth-config.json = %d, want 200", rec.Code)
		}

		csp := rec.Header().Get("Content-Security-Policy")
		wantConnect := "connect-src 'self' ws: wss: https://auth.chefgroep.online https://o450000000.ingest.de.sentry.io https://eu.i.posthog.com;"
		if !strings.Contains(csp, wantConnect) {
			t.Errorf("CSP connect-src = %q; want %q", csp, wantConnect)
		}
		if !strings.Contains(csp, "script-src 'self';") {
			t.Errorf("CSP must keep script-src 'self': %q", csp)
		}
		if strings.Contains(csp, "form-action 'self' https://auth.chefgroep.online https://") {
			t.Errorf("telemetry origins must not leak into form-action: %q", csp)
		}

		var doc authConfigDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("decode auth-config.json: %v", err)
		}
		if doc.Telemetry == nil {
			t.Fatal("expected telemetry object in auth-config.json")
		}
		if doc.Telemetry.SentryDSN != "https://publickey@o450000000.ingest.de.sentry.io/450000001" {
			t.Errorf("telemetry.sentry_dsn = %q", doc.Telemetry.SentryDSN)
		}
		if doc.Telemetry.PostHogKey != "phc_eu_mobile_key" || doc.Telemetry.PostHogHost != "https://eu.i.posthog.com" {
			t.Errorf("unexpected PostHog config: %+v", doc.Telemetry)
		}
		if doc.Telemetry.Environment != "production" || doc.Telemetry.Release != "0.1.0" {
			t.Errorf("unexpected env/release: %+v", doc.Telemetry)
		}
	})

	t.Run("non-EU Sentry and PostHog endpoints are rejected fail-closed", func(t *testing.T) {
		mux := http.NewServeMux()
		Mount(mux, true, AuthConfig{
			Telemetry: TelemetryConfig{
				SentryDSN:   "https://publickey@o450000000.ingest.us.sentry.io/450000001",
				PostHogKey:  "phc_us_key",
				PostHogHost: "https://us.i.posthog.com",
			},
		})

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/auth-config.json", nil))
		csp := rec.Header().Get("Content-Security-Policy")
		if !strings.Contains(csp, "connect-src 'self' ws: wss:;") {
			t.Errorf("non-EU telemetry endpoints leaked into CSP: %q", csp)
		}
		var doc authConfigDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("decode auth-config.json: %v", err)
		}
		if doc.Telemetry != nil {
			t.Errorf("expected nil telemetry for non-EU config, got %+v", doc.Telemetry)
		}
	})

	t.Run("ResolveTelemetryConfig reads env vars", func(t *testing.T) {
		t.Setenv(EnvTelemetrySentryDSN, "https://pub@ingest.de.sentry.io/42")
		t.Setenv(EnvTelemetryPostHogKey, "phc_test")
		t.Setenv(EnvTelemetryPostHogHost, "https://k.chefgroep.online")

		cfg := ResolveTelemetryConfig("staging", "1.2.3")
		if cfg.SentryDSN != "https://pub@ingest.de.sentry.io/42" ||
			cfg.PostHogKey != "phc_test" ||
			cfg.PostHogHost != "https://k.chefgroep.online" ||
			cfg.Environment != "staging" ||
			cfg.Release != "1.2.3" {
			t.Errorf("ResolveTelemetryConfig = %+v", cfg)
		}
	})
}
