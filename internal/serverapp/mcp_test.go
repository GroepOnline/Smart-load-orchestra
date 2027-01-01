package serverapp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func TestProtectedResourceMetadataMCPPath(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	prm := mcpadapter.NewProtectedResourceMetadata(cfg.Auth.Audience, "https://auth.chefgroep.online", cfg.Scopes)
	if prm == nil {
		t.Fatal("expected non-nil PRM handler")
	}

	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, planeHandlers{protectedResource: prm}); err != nil {
		t.Fatalf("mountPlanes: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, mcpadapter.ProtectedResourceMetadataMCPPath, nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", mcpadapter.ProtectedResourceMetadataMCPPath, rec.Code)
	}
	var doc mcpadapter.ProtectedResourceMetadataDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("unmarshal MCP PRM: %v", err)
	}
	if doc.Resource != "https://orchestra.chefgroep.online/mcp" {
		t.Errorf("resource = %q, want https://orchestra.chefgroep.online/mcp", doc.Resource)
	}
	if !reflect.DeepEqual(doc.AuthorizationServers, []string{"https://auth.chefgroep.online"}) {
		t.Errorf("authorization_servers = %v", doc.AuthorizationServers)
	}
	if !reflect.DeepEqual(doc.DPoPSigningAlgValuesSupported, []string{"ES256", "EdDSA"}) {
		t.Errorf("dpop_signing_alg_values_supported = %v", doc.DPoPSigningAlgValuesSupported)
	}
	wantScopes := []string{"control:read", "control:write", "control:approve", "control:lease:deploy", "control:lease:worker"}
	if !reflect.DeepEqual(doc.ScopesSupported, wantScopes) {
		t.Errorf("scopes_supported = %v, want %v", doc.ScopesSupported, wantScopes)
	}

	optReq := httptest.NewRequest(http.MethodOptions, mcpadapter.ProtectedResourceMetadataMCPPath, nil)
	optRec := httptest.NewRecorder()
	mux.ServeHTTP(optRec, optReq)
	if optRec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS %s status = %d, want 204", mcpadapter.ProtectedResourceMetadataMCPPath, optRec.Code)
	}
}

func TestMountPlanesControlMCPOnlyWhenControlActive(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}

	controlScoped := http.NewServeMux()
	controlScoped.HandleFunc("GET /v1/control/whoami", func(w http.ResponseWriter, r *http.Request) {
		p, _ := auth.PrincipalFromContext(r.Context())
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"` + p.Subject + `"}`))
	})
	handlers := planeHandlers{
		control:       http.NewServeMux(),
		controlScoped: controlScoped,
		controlMCPAuth: auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
			if token != "valid-tok" {
				return nil, auth.ErrToken
			}
			return &auth.Principal{Subject: "op-1", Scopes: []string{"control:read"}, Method: auth.MethodLocalJWT}, nil
		}),
		controlScopes:   cfg.Scopes,
		controlAudience: cfg.Auth.Audience,
	}
	if err := attachControlMCPHandler(&handlers); err != nil {
		t.Fatalf("attachControlMCPHandler: %v", err)
	}

	t.Run("mounted when control plane is active", func(t *testing.T) {
		mux := http.NewServeMux()
		if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
			t.Fatalf("mountPlanes: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"whoami"}}`))
		req.Header.Set("Authorization", "Bearer valid-tok")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /mcp status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"op-1"`) {
			t.Fatalf("expected subject op-1 in response, got %s", rec.Body.String())
		}
	})

	t.Run("not mounted when control plane is inactive", func(t *testing.T) {
		mux := http.NewServeMux()
		if err := mountPlanes(mux, []string{"telemetry"}, handlers); err != nil {
			t.Fatalf("mountPlanes: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("POST /mcp without control plane status = %d, want 404", rec.Code)
		}
	})
}

func TestMountPlanesControlMCPCORSAndEnvOverride(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	baseHandlers := func() planeHandlers {
		return planeHandlers{
			control:       http.NewServeMux(),
			controlScoped: http.NewServeMux(),
			controlMCPAuth: auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
				return nil, auth.ErrToken
			}),
			controlMCPCORS:  cfg.MCP.CORS,
			controlScopes:   cfg.Scopes,
			controlAudience: cfg.Auth.Audience,
		}
	}

	t.Run("env override enables allowlisted preflight and 401 exposed headers", func(t *testing.T) {
		t.Setenv("CHEF_MCP_CORS_ALLOWED_ORIGINS", "https://inspector.example.com, http://localhost:6274")
		h := baseHandlers()
		if err := attachControlMCPHandler(&h); err != nil {
			t.Fatalf("attachControlMCPHandler: %v", err)
		}
		mux := http.NewServeMux()
		if err := mountPlanes(mux, []string{"control"}, h); err != nil {
			t.Fatalf("mountPlanes: %v", err)
		}

		optReq := httptest.NewRequest(http.MethodOptions, "/mcp", nil)
		optReq.Header.Set("Origin", "http://localhost:6274")
		optRec := httptest.NewRecorder()
		mux.ServeHTTP(optRec, optReq)
		if optRec.Code != http.StatusNoContent {
			t.Fatalf("OPTIONS /mcp status = %d, want 204", optRec.Code)
		}
		if got := optRec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:6274" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:6274", got)
		}
		if got := optRec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
			t.Fatalf("Access-Control-Allow-Credentials = %q, want empty", got)
		}

		badOptReq := httptest.NewRequest(http.MethodOptions, "/mcp", nil)
		badOptReq.Header.Set("Origin", "https://evil.example.com")
		badOptRec := httptest.NewRecorder()
		mux.ServeHTTP(badOptRec, badOptReq)
		if badOptRec.Code != http.StatusForbidden {
			t.Fatalf("unlisted OPTIONS /mcp status = %d, want 403", badOptRec.Code)
		}
		if got := badOptRec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("unlisted Access-Control-Allow-Origin = %q, want empty", got)
		}

		postReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`))
		postReq.Header.Set("Origin", "https://inspector.example.com")
		postRec := httptest.NewRecorder()
		mux.ServeHTTP(postRec, postReq)
		if postRec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth POST /mcp status = %d, want 401", postRec.Code)
		}
		expose := postRec.Header().Get("Access-Control-Expose-Headers")
		for _, hdr := range []string{"WWW-Authenticate", "DPoP-Nonce", "Mcp-Session-Id", "Retry-After"} {
			if !strings.Contains(expose, hdr) {
				t.Fatalf("Access-Control-Expose-Headers = %q, missing %q", expose, hdr)
			}
		}
	})

	t.Run("invalid env override fails startup", func(t *testing.T) {
		t.Setenv("CHEF_MCP_CORS_ALLOWED_ORIGINS", "*")
		h := baseHandlers()
		if err := attachControlMCPHandler(&h); err == nil || !strings.Contains(err.Error(), "CHEF_MCP_CORS_ALLOWED_ORIGINS") {
			t.Fatalf("attachControlMCPHandler error = %v, want CHEF_MCP_CORS_ALLOWED_ORIGINS validation error", err)
		}
	})
}
