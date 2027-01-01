package cors

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestNormalizeAndParseOrigins(t *testing.T) {
	got, err := ParseAllowedOrigins("HTTPS://App.Example.com:443, http://localhost:5173, https://app.example.com", false)
	if err != nil {
		t.Fatalf("ParseAllowedOrigins error: %v", err)
	}
	want := []string{"https://app.example.com", "http://localhost:5173"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ParseAllowedOrigins = %v, want %v", got, want)
	}

	if gotEmpty, err := ParseAllowedOrigins("  ", false); err != nil || len(gotEmpty) != 0 {
		t.Fatalf("empty input = (%v, %v), want (nil, nil)", gotEmpty, err)
	}

	for _, bad := range []string{"*", "https://*.example.com", "https://example.com/path", "https://user:pass@example.com", "ftp://example.com", "https://example.com:70000"} {
		if _, err := NormalizeOrigin(bad, false); err == nil {
			t.Fatalf("NormalizeOrigin(%q) = nil, want error", bad)
		}
	}

	if gotWildcard, err := NormalizeOrigin("*", true); err != nil || gotWildcard != "*" {
		t.Fatalf("NormalizeOrigin(*, true) = (%q, %v), want (*, nil)", gotWildcard, err)
	}
}

func TestResolveConfigFromEnv(t *testing.T) {
	t.Setenv(EnvAllowedOrigins, "")
	cfg, err := ResolveConfigFromEnv(Config{}, EnvAllowedOrigins)
	if err != nil {
		t.Fatalf("empty env error: %v", err)
	}
	if len(cfg.AllowedOrigins) != 0 {
		t.Fatalf("AllowedOrigins = %v, want empty", cfg.AllowedOrigins)
	}

	t.Setenv(EnvAllowedOrigins, "https://console.example.com, http://127.0.0.1:4173")
	cfg, err = ResolveConfigFromEnv(Config{}, EnvAllowedOrigins)
	if err != nil {
		t.Fatalf("valid env error: %v", err)
	}
	want := []string{"https://console.example.com", "http://127.0.0.1:4173"}
	if !reflect.DeepEqual(cfg.AllowedOrigins, want) {
		t.Fatalf("AllowedOrigins = %v, want %v", cfg.AllowedOrigins, want)
	}

	t.Setenv(EnvAllowedOrigins, "*")
	if _, err := ResolveConfigFromEnv(Config{}, EnvAllowedOrigins); err == nil || !strings.Contains(err.Error(), EnvAllowedOrigins) {
		t.Fatalf("wildcard env error = %v, want %s in error", err, EnvAllowedOrigins)
	}

	if err := ValidateConfig(Config{MaxAgeSeconds: -1}); err == nil {
		t.Fatal("negative max_age_seconds = nil, want error")
	}
}

func TestMiddlewarePreflightAndResponseHeaders(t *testing.T) {
	nextCalled := false
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		nextCalled = true
		w.Header().Set("DPoP-Nonce", "nonce-1")
		w.Header().Set("ETag", `"rev-1"`)
		w.WriteHeader(http.StatusOK)
	})

	mw, err := NewMiddleware(Config{
		AllowedOrigins: []string{"https://console.example.com"},
	})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	handler := mw(next)

	t.Run("allowed OPTIONS preflight returns 204 with required methods and headers", func(t *testing.T) {
		nextCalled = false
		req := httptest.NewRequest(http.MethodOptions, "/v1/control/jobs", nil)
		req.Header.Set("Origin", "https://console.example.com")
		req.Header.Set("Access-Control-Request-Method", "POST")
		req.Header.Set("Access-Control-Request-Headers", "Authorization, DPoP, Idempotency-Key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
		if nextCalled {
			t.Fatal("preflight should not invoke downstream handler")
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://console.example.com" {
			t.Fatalf("Access-Control-Allow-Origin = %q", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Methods"); got != AllowMethods {
			t.Fatalf("Access-Control-Allow-Methods = %q, want %q", got, AllowMethods)
		}
		if got := rec.Header().Get("Access-Control-Allow-Headers"); got != AllowHeaders {
			t.Fatalf("Access-Control-Allow-Headers = %q, want %q", got, AllowHeaders)
		}
		if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
			t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
		}
	})

	t.Run("unlisted OPTIONS preflight fails closed with 403 cors_origin_forbidden", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/v1/control/jobs", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("unmarshal problem: %v", err)
		}
		if body["code"] != "cors_origin_forbidden" {
			t.Fatalf("code = %v, want cors_origin_forbidden", body["code"])
		}
	})

	t.Run("allowed GET request sets ACAO and exposed headers", func(t *testing.T) {
		nextCalled = false
		req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events", nil)
		req.Header.Set("Origin", "https://console.example.com")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || !nextCalled {
			t.Fatalf("status=%d nextCalled=%v, want 200/true", rec.Code, nextCalled)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://console.example.com" {
			t.Fatalf("Access-Control-Allow-Origin = %q", got)
		}
		if got := rec.Header().Get("Access-Control-Expose-Headers"); got != ExposeHeaders {
			t.Fatalf("Access-Control-Expose-Headers = %q, want %q", got, ExposeHeaders)
		}
		if got := rec.Header().Get("Vary"); !strings.Contains(got, "Origin") {
			t.Fatalf("Vary = %q, want Origin", got)
		}
	})

	t.Run("unlisted GET request emits no Access-Control-Allow-Origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/telemetry/events", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
		}
	})
}
