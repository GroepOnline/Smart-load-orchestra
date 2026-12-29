package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func TestProtectedResourceMetadataHandler(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}

	handler := mcpadapter.NewProtectedResourceMetadata(cfg.Auth.Audience, "https://auth.chefgroep.online", cfg.Scopes)
	if handler == nil {
		t.Fatal("expected non-nil protected resource metadata handler")
	}

	t.Run("GET returns RFC 9728 JSON matching control-plane config", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, mcpadapter.ProtectedResourceMetadataPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q, want application/json; charset=utf-8", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want *", got)
		}

		var doc mcpadapter.ProtectedResourceMetadataDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if doc.Resource != "https://orchestra.chefgroep.online" {
			t.Errorf("resource = %q, want https://orchestra.chefgroep.online", doc.Resource)
		}
		wantServers := []string{"https://auth.chefgroep.online"}
		if !reflect.DeepEqual(doc.AuthorizationServers, wantServers) {
			t.Errorf("authorization_servers = %v, want %v", doc.AuthorizationServers, wantServers)
		}
		wantBearer := []string{"header"}
		if !reflect.DeepEqual(doc.BearerMethodsSupported, wantBearer) {
			t.Errorf("bearer_methods_supported = %v, want %v", doc.BearerMethodsSupported, wantBearer)
		}
		wantDPoPAlgs := []string{"ES256", "EdDSA"}
		if !reflect.DeepEqual(doc.DPoPSigningAlgValuesSupported, wantDPoPAlgs) {
			t.Errorf("dpop_signing_alg_values_supported = %v, want %v", doc.DPoPSigningAlgValuesSupported, wantDPoPAlgs)
		}
		wantScopes := []string{
			"control:read",
			"control:write",
			"control:approve",
			"control:lease:deploy",
			"control:lease:worker",
		}
		if !reflect.DeepEqual(doc.ScopesSupported, wantScopes) {
			t.Errorf("scopes_supported = %v, want %v", doc.ScopesSupported, wantScopes)
		}
	})

	t.Run("preserves configured trailing slashes on resource and issuer URLs", func(t *testing.T) {
		slashed := mcpadapter.NewProtectedResourceMetadata(
			" https://orchestra.chefgroep.online/ ",
			" https://auth.chefgroep.online/ ",
			cfg.Scopes,
		)
		if slashed == nil {
			t.Fatal("expected non-nil handler for slash-suffixed URLs")
		}
		req := httptest.NewRequest(http.MethodGet, mcpadapter.ProtectedResourceMetadataPath, nil)
		rec := httptest.NewRecorder()
		slashed.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var doc mcpadapter.ProtectedResourceMetadataDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if doc.Resource != "https://orchestra.chefgroep.online/" {
			t.Errorf("resource = %q, want https://orchestra.chefgroep.online/", doc.Resource)
		}
		wantServers := []string{"https://auth.chefgroep.online/"}
		if !reflect.DeepEqual(doc.AuthorizationServers, wantServers) {
			t.Errorf("authorization_servers = %v, want %v", doc.AuthorizationServers, wantServers)
		}
	})

	t.Run("mounts RFC 9728 path-specific well-known URL for path-bearing resources", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			resource    string
			wantPaths   []string
			rejectPaths []string
		}{
			{
				name:      "path without trailing slash",
				resource:  "https://orchestra.chefgroep.online/api/v1",
				wantPaths: []string{mcpadapter.ProtectedResourceMetadataPath + "/api/v1", mcpadapter.ProtectedResourceMetadataPath},
				rejectPaths: []string{
					mcpadapter.ProtectedResourceMetadataPath + "/api/v1/extra",
					mcpadapter.ProtectedResourceMetadataPath + "/other",
				},
			},
			{
				name:      "path with trailing slash",
				resource:  "https://orchestra.chefgroep.online/api/v1/",
				wantPaths: []string{mcpadapter.ProtectedResourceMetadataPath + "/api/v1/", mcpadapter.ProtectedResourceMetadataPath + "/api/v1", mcpadapter.ProtectedResourceMetadataPath},
				rejectPaths: []string{
					mcpadapter.ProtectedResourceMetadataPath + "/api/v1/extra",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pathHandler := mcpadapter.NewProtectedResourceMetadata(tc.resource, "https://auth.chefgroep.online", cfg.Scopes)
				if pathHandler == nil {
					t.Fatal("expected non-nil handler")
				}
				mux := http.NewServeMux()
				if err := mountPlanes(mux, []string{"control"}, planeHandlers{protectedResource: pathHandler}); err != nil {
					t.Fatalf("mountPlanes: %v", err)
				}
				for _, p := range tc.wantPaths {
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
					if rec.Code != http.StatusOK {
						t.Fatalf("GET %s status = %d, want 200", p, rec.Code)
					}
					var doc mcpadapter.ProtectedResourceMetadataDocument
					if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
						t.Fatalf("GET %s unmarshal: %v", p, err)
					}
					if doc.Resource != tc.resource {
						t.Errorf("GET %s resource = %q, want %q", p, doc.Resource, tc.resource)
					}

					optRec := httptest.NewRecorder()
					mux.ServeHTTP(optRec, httptest.NewRequest(http.MethodOptions, p, nil))
					if optRec.Code != http.StatusNoContent {
						t.Fatalf("OPTIONS %s status = %d, want 204", p, optRec.Code)
					}
				}
				for _, p := range tc.rejectPaths {
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
					if rec.Code != http.StatusNotFound {
						t.Fatalf("GET %s status = %d, want 404", p, rec.Code)
					}
				}
			})
		}
	})

	t.Run("HEAD returns headers with empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, mcpadapter.ProtectedResourceMetadataPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("HEAD status = %d, want 200", rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("HEAD body len = %d, want 0", rec.Body.Len())
		}
		if rec.Header().Get("Content-Length") == "" {
			t.Fatal("HEAD missing Content-Length header")
		}
	})

	t.Run("OPTIONS returns 204 CORS preflight", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, mcpadapter.ProtectedResourceMetadataPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("OPTIONS status = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD, OPTIONS" {
			t.Fatalf("Allow = %q, want GET, HEAD, OPTIONS", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Headers"); got != "Accept, Authorization, DPoP" {
			t.Fatalf("Access-Control-Allow-Headers = %q, want Accept, Authorization, DPoP", got)
		}
	})

	t.Run("rejects query string and unsupported methods", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, mcpadapter.ProtectedResourceMetadataPath+"?foo=bar", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("query status = %d, want 400", rec.Code)
		}

		postReq := httptest.NewRequest(http.MethodPost, mcpadapter.ProtectedResourceMetadataPath, nil)
		postRec := httptest.NewRecorder()
		handler.ServeHTTP(postRec, postReq)
		if postRec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST status = %d, want 405", postRec.Code)
		}
	})
}

func TestProtectedResourceMetadataNilWhenIncomplete(t *testing.T) {
	scopes := controlhttp.ScopePolicy{Read: []string{"control:read"}}
	if h := mcpadapter.NewProtectedResourceMetadata("", "https://auth.chefgroep.online", scopes); h != nil {
		t.Fatal("expected nil handler when resource is empty")
	}
	if h := mcpadapter.NewProtectedResourceMetadata("https://orchestra.chefgroep.online", "", scopes); h != nil {
		t.Fatal("expected nil handler when issuer is empty")
	}
	if h := mcpadapter.NewProtectedResourceMetadata("https://orchestra.chefgroep.online", "https://auth.chefgroep.online", controlhttp.ScopePolicy{}); h != nil {
		t.Fatal("expected nil handler when scopes are empty")
	}
}

func TestRunServesProtectedResourceMetadata(t *testing.T) {
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	t.Setenv("CHEF_REDIS_ACL_USER", "")
	t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
	t.Setenv("CHEF_LOG_LEVEL", "error")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth-dev.chefgroep.online")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"--planes=control,node,telemetry", "--listen", addr}) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("run returned %v; want nil", err)
		}
	})

	healthRes := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = healthRes.Body.Close()

	res, err := http.Get("http://" + addr + mcpadapter.ProtectedResourceMetadataPath)
	if err != nil {
		t.Fatalf("GET %s: %v", mcpadapter.ProtectedResourceMetadataPath, err)
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	var doc mcpadapter.ProtectedResourceMetadataDocument
	if err := json.NewDecoder(res.Body).Decode(&doc); err != nil {
		t.Fatalf("decode metadata: %v", err)
	}
	if doc.Resource != "https://orchestra.chefgroep.online" {
		t.Errorf("resource = %q, want https://orchestra.chefgroep.online", doc.Resource)
	}
	if len(doc.AuthorizationServers) != 1 || doc.AuthorizationServers[0] != "https://auth-dev.chefgroep.online" {
		t.Errorf("authorization_servers = %v, want [https://auth-dev.chefgroep.online]", doc.AuthorizationServers)
	}
	if len(doc.ScopesSupported) != 5 {
		t.Errorf("scopes_supported = %v, want 5 control:* scopes", doc.ScopesSupported)
	}
}
