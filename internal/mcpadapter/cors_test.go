package mcpadapter

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestNormalizeCORSOrigin(t *testing.T) {
	valid := []struct {
		raw           string
		allowWildcard bool
		want          string
	}{
		{raw: "https://inspector.example.com", want: "https://inspector.example.com"},
		{raw: "https://inspector.example.com:443", want: "https://inspector.example.com"},
		{raw: "HTTPS://Inspector.Example.COM:443", want: "https://inspector.example.com"},
		{raw: "http://example.com:80", want: "http://example.com"},
		{raw: "http://[::1]:80", want: "http://[::1]"},
		{raw: "https://[::1]:443", want: "https://[::1]"},
		{raw: "https://example.com:80", want: "https://example.com:80"},
		{raw: "http://example.com:443", want: "http://example.com:443"},
		{raw: "  HTTPS://App.Example.COM:8443  ", want: "https://app.example.com:8443"},
		{raw: "http://localhost:6274", want: "http://localhost:6274"},
		{raw: "http://127.0.0.1:3000", want: "http://127.0.0.1:3000"},
		{raw: "http://[::1]:3000", want: "http://[::1]:3000"},
		{raw: "*", allowWildcard: true, want: "*"},
	}
	for _, tc := range valid {
		got, err := NormalizeCORSOrigin(tc.raw, tc.allowWildcard)
		if err != nil {
			t.Fatalf("NormalizeCORSOrigin(%q, %v) unexpected error: %v", tc.raw, tc.allowWildcard, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeCORSOrigin(%q, %v) = %q, want %q", tc.raw, tc.allowWildcard, got, tc.want)
		}
	}

	invalid := []struct {
		raw           string
		allowWildcard bool
	}{
		{raw: ""},
		{raw: "   "},
		{raw: "*"},
		{raw: "null"},
		{raw: "https://*.example.com"},
		{raw: "https://*.example.com", allowWildcard: true},
		{raw: "https://example.com/"},
		{raw: "https://example.com/mcp"},
		{raw: "https://example.com?a=1"},
		{raw: "https://example.com#frag"},
		{raw: "https://user:pass@example.com"},
		{raw: "ftp://example.com"},
		{raw: "javascript:alert(1)"},
		{raw: "example.com"},
		{raw: "https://"},
		{raw: "https://example.com:"},
		{raw: "https://example.com:0"},
		{raw: "https://example.com:70000"},
		{raw: "https://example.com:abc"},
		{raw: "https://exa mple.com"},
	}
	for _, tc := range invalid {
		if got, err := NormalizeCORSOrigin(tc.raw, tc.allowWildcard); err == nil {
			t.Fatalf("NormalizeCORSOrigin(%q, %v) = %q, want error", tc.raw, tc.allowWildcard, got)
		}
	}
}

func TestParseCORSAllowedOrigins(t *testing.T) {
	got, err := ParseCORSAllowedOrigins("  ", false)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty input = (%v, %v), want (nil, nil)", got, err)
	}

	got, err = ParseCORSAllowedOrigins("HTTPS://App.Example.com, http://localhost:6274, https://app.example.com", false)
	if err != nil {
		t.Fatalf("ParseCORSAllowedOrigins valid error: %v", err)
	}
	want := []string{"https://app.example.com", "http://localhost:6274"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ParseCORSAllowedOrigins = %v, want %v", got, want)
	}

	for _, bad := range []string{"*", "https://app.example.com,", "https://app.example.com/mcp"} {
		if _, err := ParseCORSAllowedOrigins(bad, false); err == nil {
			t.Fatalf("ParseCORSAllowedOrigins(%q) = nil, want error", bad)
		}
	}
}

func TestValidateCORSConfig(t *testing.T) {
	if err := ValidateCORSConfig(CORSConfig{}); err != nil {
		t.Fatalf("empty CORSConfig error: %v", err)
	}
	if err := ValidateCORSConfig(CORSConfig{
		AllowedOrigins: []string{"https://inspector.example.com"},
		MaxAgeSeconds:  300,
	}); err != nil {
		t.Fatalf("valid CORSConfig error: %v", err)
	}
	if err := ValidateCORSConfig(CORSConfig{MaxAgeSeconds: -1}); err == nil || !strings.Contains(err.Error(), "max_age_seconds") {
		t.Fatalf("negative max_age_seconds error = %v", err)
	}
	if err := ValidateCORSConfig(CORSConfig{AllowedOrigins: []string{"*"}}); err == nil || !strings.Contains(err.Error(), "wildcard") {
		t.Fatalf("wildcard error = %v", err)
	}
	if err := ValidateCORSConfig(CORSConfig{AllowedOrigins: []string{"*"}, AllowWildcardTest: true}); err != nil {
		t.Fatalf("explicit wildcard test opt-in error = %v", err)
	}
}

func TestResolveCORSConfigFromEnv(t *testing.T) {
	base := CORSConfig{AllowedOrigins: []string{"https://base.example.com"}, MaxAgeSeconds: 300}
	got, err := ResolveCORSConfigFromEnv(base, "TEST_MCP_CORS_ORIGINS")
	if err != nil {
		t.Fatalf("unset env error: %v", err)
	}
	if !reflect.DeepEqual(got, base) {
		t.Fatalf("unset env = %+v, want %+v", got, base)
	}

	t.Setenv("TEST_MCP_CORS_ORIGINS", "https://override.example.com, http://localhost:6274")
	got, err = ResolveCORSConfigFromEnv(base, "TEST_MCP_CORS_ORIGINS")
	if err != nil {
		t.Fatalf("valid env override error: %v", err)
	}
	want := []string{"https://override.example.com", "http://localhost:6274"}
	if !reflect.DeepEqual(got.AllowedOrigins, want) || got.MaxAgeSeconds != 300 {
		t.Fatalf("override = %+v, want origins=%v maxAge=300", got, want)
	}

	t.Setenv("TEST_MCP_CORS_ORIGINS", "*")
	if _, err := ResolveCORSConfigFromEnv(base, "TEST_MCP_CORS_ORIGINS"); err == nil || !strings.Contains(err.Error(), "TEST_MCP_CORS_ORIGINS") {
		t.Fatalf("wildcard env error = %v, want env name in error", err)
	}

	t.Setenv("TEST_MCP_CORS_ORIGINS", "")
	if _, err := ResolveCORSConfigFromEnv(CORSConfig{MaxAgeSeconds: -1}, "TEST_MCP_CORS_ORIGINS"); err == nil {
		t.Fatal("invalid base config = nil error")
	}
}

func TestCORSPolicyMatchesExplicitDefaultPorts(t *testing.T) {
	policy, err := newCORSPolicy(CORSConfig{
		AllowedOrigins: []string{
			"https://inspector.example.com:443",
			"http://local.example.test:80",
		},
	})
	if err != nil {
		t.Fatalf("newCORSPolicy: %v", err)
	}

	cases := []struct {
		origin string
		want   string
	}{
		{origin: "https://inspector.example.com", want: "https://inspector.example.com"},
		{origin: "https://inspector.example.com:443", want: "https://inspector.example.com"},
		{origin: "http://local.example.test", want: "http://local.example.test"},
		{origin: "http://local.example.test:80", want: "http://local.example.test"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", nil)
		req.Header.Set("Origin", tc.origin)
		got, ok := policy.matchOrigin(req)
		if !ok || got != tc.want {
			t.Fatalf("matchOrigin(%q) = (%q, %v), want (%q, true)", tc.origin, got, ok, tc.want)
		}
	}
}

func TestCORSPolicyPreservesExistingVaryHeaders(t *testing.T) {
	policy, err := newCORSPolicy(CORSConfig{
		AllowedOrigins: []string{"https://inspector.example.com"},
		MaxAgeSeconds:  300,
	})
	if err != nil {
		t.Fatalf("newCORSPolicy: %v", err)
	}

	t.Run("applyResponseHeaders preserves earlier Vary values without duplicates", func(t *testing.T) {
		rec := httptest.NewRecorder()
		rec.Header().Add("Vary", "Accept-Encoding")
		rec.Header().Add("Vary", "Authorization")
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", nil)
		req.Header.Set("Origin", "https://inspector.example.com")

		policy.applyResponseHeaders(rec, req)

		want := "Accept-Encoding, Authorization, Origin"
		if got := rec.Header().Get("Vary"); got != want {
			t.Fatalf("Vary = %q, want %q", got, want)
		}
	})

	t.Run("allowed preflight preserves earlier Vary values without duplicating Origin", func(t *testing.T) {
		rec := httptest.NewRecorder()
		rec.Header().Set("Vary", "Accept-Encoding, Origin")
		req := httptest.NewRequest(http.MethodOptions, "https://orchestra.chefgroep.online/mcp", nil)
		req.Header.Set("Origin", "https://inspector.example.com")

		policy.handlePreflight(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
		want := "Accept-Encoding, Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
		if got := rec.Header().Get("Vary"); got != want {
			t.Fatalf("Vary = %q, want %q", got, want)
		}
	})

	t.Run("rejected preflight preserves earlier Vary values", func(t *testing.T) {
		rec := httptest.NewRecorder()
		rec.Header().Set("Vary", "Accept-Encoding")
		req := httptest.NewRequest(http.MethodOptions, "https://orchestra.chefgroep.online/mcp", nil)
		req.Header.Set("Origin", "https://evil.example.com")

		policy.handlePreflight(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		want := "Accept-Encoding, Origin"
		if got := rec.Header().Get("Vary"); got != want {
			t.Fatalf("Vary = %q, want %q", got, want)
		}
	})
}
