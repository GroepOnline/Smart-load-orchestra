package mobileui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

func TestEnabled(t *testing.T) {
	t.Setenv(EnvEnabled, "")
	got, err := Enabled(false)
	if err != nil || got {
		t.Fatalf("Enabled(false) with empty env = (%v, %v), want (false, nil)", got, err)
	}

	got, err = Enabled(true)
	if err != nil || !got {
		t.Fatalf("Enabled(true) = (%v, %v), want (true, nil)", got, err)
	}

	t.Setenv(EnvEnabled, "true")
	got, err = Enabled(false)
	if err != nil || !got {
		t.Fatalf("Enabled(false) with env=true = (%v, %v), want (true, nil)", got, err)
	}

	t.Setenv(EnvEnabled, "not-a-bool")
	if _, err := Enabled(false); err == nil {
		t.Fatal("Enabled(false) with invalid env succeeded, want error")
	}
}

func TestMountDisabledReturns404(t *testing.T) {
	mux := http.NewServeMux()
	Mount(mux, false)

	for _, target := range []string{"/app", "/app/", "/app/manifest.webmanifest", "/app/sw.js"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s with disabled mobileui = %d, want 404", target, rec.Code)
		}
	}
}

func TestMountEnabledServesPWAAssetsAndStrictCSP(t *testing.T) {
	mux := http.NewServeMux()
	Mount(mux, true)

	t.Run("root index and SPA fallback", func(t *testing.T) {
		for _, target := range []string{"/app", "/app/", "/app/runners", "/app/approvals"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", target, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
				t.Errorf("GET %s Content-Type = %q, want text/html", target, ct)
			}
			if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") {
				t.Errorf("GET %s CSP = %q, want script-src 'self'", target, csp)
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
				t.Errorf("GET %s Cache-Control = %q, want no-store", target, cc)
			}
			if !strings.Contains(rec.Body.String(), "viewport-fit=cover") {
				t.Errorf("GET %s HTML missing viewport-fit=cover", target)
			}
		}
	})

	t.Run("manifest and service worker headers", func(t *testing.T) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/manifest.webmanifest", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET manifest status = %d, want 200", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/manifest+json") {
			t.Errorf("manifest Content-Type = %q", ct)
		}
		if !strings.Contains(rec.Body.String(), `"start_url": "/app"`) {
			t.Errorf("manifest missing start_url /app")
		}

		swRec := httptest.NewRecorder()
		mux.ServeHTTP(swRec, httptest.NewRequest(http.MethodGet, "/app/sw.js", nil))
		if swRec.Code != http.StatusOK {
			t.Fatalf("GET sw.js status = %d, want 200", swRec.Code)
		}
		if ct := swRec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/javascript") {
			t.Errorf("sw.js Content-Type = %q", ct)
		}
		if scope := swRec.Header().Get("Service-Worker-Allowed"); scope != "/app/" {
			t.Errorf("sw.js Service-Worker-Allowed = %q, want /app/", scope)
		}
	})

	t.Run("icons, HEAD, 405, and missing asset 404", func(t *testing.T) {
		iconRec := httptest.NewRecorder()
		mux.ServeHTTP(iconRec, httptest.NewRequest(http.MethodGet, "/app/apple-touch-icon.png", nil))
		if iconRec.Code != http.StatusOK || iconRec.Header().Get("Content-Type") != "image/png" {
			t.Errorf("apple-touch-icon.png = %d / %q", iconRec.Code, iconRec.Header().Get("Content-Type"))
		}

		headRec := httptest.NewRecorder()
		mux.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, "/app", nil))
		if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
			t.Errorf("HEAD /app = %d, body len %d", headRec.Code, headRec.Body.Len())
		}

		postRec := httptest.NewRecorder()
		mux.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/app", nil))
		if postRec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST /app = %d, want 405", postRec.Code)
		}

		missRec := httptest.NewRecorder()
		mux.ServeHTTP(missRec, httptest.NewRequest(http.MethodGet, "/app/assets/missing.js", nil))
		if missRec.Code != http.StatusNotFound {
			t.Errorf("GET missing asset = %d, want 404", missRec.Code)
		}
	})
}

func TestDynamicCSPAndAuthConfig(t *testing.T) {
	t.Run("no issuer stays self-only and oauth disabled", func(t *testing.T) {
		mux := http.NewServeMux()
		Mount(mux, true)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/auth-config.json", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /app/auth-config.json = %d, want 200", rec.Code)
		}
		csp := rec.Header().Get("Content-Security-Policy")
		if !strings.Contains(csp, "connect-src 'self' ws: wss:;") {
			t.Errorf("CSP connect-src = %q, want self-only", csp)
		}
		if !strings.Contains(csp, "form-action 'self';") {
			t.Errorf("CSP form-action = %q, want self-only", csp)
		}
		if strings.Contains(csp, "*") {
			t.Errorf("CSP must never contain wildcard: %q", csp)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Errorf("Cache-Control = %q, want no-store", cc)
		}
		var doc authConfigDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("decode auth-config.json: %v", err)
		}
		if doc.OAuthEnabled || doc.RedirectPath != CallbackPath {
			t.Errorf("auth-config = %+v, want oauth_enabled=false redirect_path=%s", doc, CallbackPath)
		}
	})

	t.Run("https issuer appends only origin to connect-src and form-action", func(t *testing.T) {
		mux := http.NewServeMux()
		Mount(mux, true, AuthConfig{
			Issuer:   "https://auth.chefgroep.online/realms/prod/",
			ClientID: "orchestra-mobile-pwa",
			Resource: "https://api.chefgroep.online",
			Scopes:   []string{"orchestra:read", "orchestra:write"},
		})

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/auth-config.json", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /app/auth-config.json = %d, want 200", rec.Code)
		}
		csp := rec.Header().Get("Content-Security-Policy")
		if !strings.Contains(csp, "connect-src 'self' ws: wss: https://auth.chefgroep.online;") {
			t.Errorf("CSP connect-src missing issuer origin: %q", csp)
		}
		if !strings.Contains(csp, "form-action 'self' https://auth.chefgroep.online;") {
			t.Errorf("CSP form-action missing issuer origin: %q", csp)
		}
		if strings.Contains(csp, "/realms/prod") {
			t.Errorf("CSP must only include origin, not path: %q", csp)
		}
		var doc authConfigDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("decode auth-config.json: %v", err)
		}
		if !doc.OAuthEnabled || doc.Issuer != "https://auth.chefgroep.online/realms/prod" || doc.ClientID != "orchestra-mobile-pwa" {
			t.Errorf("unexpected auth-config: %+v", doc)
		}
		if doc.Resource != "https://api.chefgroep.online" || !reflect.DeepEqual(doc.Scopes, []string{"orchestra:read", "orchestra:write"}) {
			t.Errorf("unexpected resource/scopes: %+v", doc)
		}

		// /app/auth/callback serves SPA index.html with the same dynamic CSP.
		cbRec := httptest.NewRecorder()
		mux.ServeHTTP(cbRec, httptest.NewRequest(http.MethodGet, "/app/auth/callback?code=abc&state=xyz", nil))
		if cbRec.Code != http.StatusOK {
			t.Fatalf("GET /app/auth/callback = %d, want 200", cbRec.Code)
		}
		if !strings.Contains(cbRec.Header().Get("Content-Security-Policy"), "https://auth.chefgroep.online") {
			t.Errorf("callback CSP missing issuer origin: %q", cbRec.Header().Get("Content-Security-Policy"))
		}

		// HEAD /app/auth-config.json returns empty body.
		headRec := httptest.NewRecorder()
		mux.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, "/app/auth-config.json", nil))
		if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
			t.Errorf("HEAD /app/auth-config.json = %d len %d", headRec.Code, headRec.Body.Len())
		}
	})

	t.Run("loopback http allowed and unsafe issuers rejected", func(t *testing.T) {
		loopbackCSP := BuildContentSecurityPolicyWithTelemetry("http://127.0.0.1:9000/oidc", TelemetryConfig{})
		if !strings.Contains(loopbackCSP, "connect-src 'self' ws: wss: http://127.0.0.1:9000;") {
			t.Errorf("loopback http issuer not allowed: %q", loopbackCSP)
		}
		localhostCSP := BuildContentSecurityPolicyWithTelemetry("http://localhost:8081", TelemetryConfig{})
		if !strings.Contains(localhostCSP, "form-action 'self' http://localhost:8081;") {
			t.Errorf("localhost http issuer not allowed: %q", localhostCSP)
		}

		baseCSP := BuildContentSecurityPolicyWithTelemetry("", TelemetryConfig{})
		for _, bad := range []string{
			"http://auth.example.com",
			"https://*.example.com",
			"https://user:pass@auth.example.com",
			"https://auth.example.com; script-src *",
			"javascript:alert(1)",
			"ftp://auth.example.com",
		} {
			if got := BuildContentSecurityPolicyWithTelemetry(bad, TelemetryConfig{}); got != baseCSP {
				t.Errorf("BuildContentSecurityPolicyWithTelemetry(%q) = %q, want base CSP", bad, got)
			}
		}
	})
}

func TestResolveClientIDAndScopesFromPolicy(t *testing.T) {
	t.Setenv(EnvClientID, "env-client")
	if got := ResolveClientID(""); got != "env-client" {
		t.Errorf("ResolveClientID('') = %q, want env-client", got)
	}
	if got := ResolveClientID("  flag-client  "); got != "flag-client" {
		t.Errorf("ResolveClientID('flag-client') = %q, want flag-client", got)
	}

	gotScopes := ScopesFromPolicy(authz.ScopePolicy{
		Read:        []string{"control:read", " "},
		Write:       []string{"control:write", "control:read"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:deploy"},
		WorkerLease: []string{"control:lease:worker"},
	})
	wantScopes := []string{
		"control:read",
		"control:write",
		"control:approve",
		"control:lease:deploy",
	}
	if !reflect.DeepEqual(gotScopes, wantScopes) {
		t.Errorf("ScopesFromPolicy = %v, want %v", gotScopes, wantScopes)
	}
	for _, s := range gotScopes {
		if s == "control:lease:worker" {
			t.Errorf("ScopesFromPolicy must exclude worker-only scope %q", s)
		}
	}
}
