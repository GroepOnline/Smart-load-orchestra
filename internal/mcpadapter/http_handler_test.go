package mcpadapter

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

func TestHTTPHandlerSecurityAndDPoP(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	jkt, err := auth.JWKThumbprint(priv.Public())
	if err != nil {
		t.Fatalf("JWKThumbprint: %v", err)
	}

	replayCache, err := auth.NewDPoPReplayCache(128, time.Minute, nil)
	if err != nil {
		t.Fatalf("NewDPoPReplayCache: %v", err)
	}
	dpopVerifier, err := auth.NewDPoPVerifier(auth.DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: replayCache,
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	const validToken = "dpop-bound-access-token"
	const unboundToken = "bearer-no-scope-token"

	authenticator := auth.AuthenticatorFunc(func(_ context.Context, r *http.Request, token string) (*auth.Principal, error) {
		switch token {
		case validToken:
			p := &auth.Principal{
				Subject:         "agent-1",
				Scopes:          []string{"control:read"},
				ConfirmationJKT: jkt,
				Method:          auth.MethodLocalJWT,
			}
			proof := r.Header.Get("DPoP")
			if proof != "" {
				if err := dpopVerifier.VerifyProof(r, proof, token, jkt); err != nil {
					return nil, err
				}
			}
			return p, nil
		case unboundToken:
			return &auth.Principal{
				Subject: "other-user",
				Scopes:  []string{"other:scope"},
				Method:  auth.MethodLocalJWT,
			}, nil
		default:
			return nil, auth.ErrToken
		}
	})

	controlMux := http.NewServeMux()
	controlMux.HandleFunc("GET /v1/control/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("DPoP") != "" {
			t.Errorf("inner handler must not receive Authorization or DPoP headers")
		}
		p, ok := auth.PrincipalFromContext(r.Context())
		if !ok || p.Subject != "agent-1" {
			t.Errorf("inner handler missing verified principal")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-1"`)
		_, _ = w.Write([]byte(`{"id":"` + r.PathValue("id") + `","tenant_id":"t1","state":"succeeded","depends_on":[{"job_id":"job_up","allow_failure":false}]}`))
	})
	controlMux.HandleFunc("GET /v1/control/jobs", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	})

	scopes := defaultScopePolicy()
	srv := NewServer(ServerConfig{Version: "test", Scopes: scopes})
	prmURL := "https://orchestra.chefgroep.online/.well-known/oauth-protected-resource/mcp"
	handler, err := NewHTTPHandler(HTTPConfig{
		Server:              srv,
		Authenticator:       authenticator,
		ControlHandler:      controlMux,
		Scopes:              scopes,
		ResourceMetadataURL: prmURL,
		MaxRequestBytes:     4096,
		MaxResponseBytes:    65536,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}

	t.Run("GET is rejected with 405 and no-store", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "https://orchestra.chefgroep.online/mcp", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
		}
	})

	t.Run("browser cookies are rejected fail-closed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{}`))
		req.Header.Set("Cookie", "session=abc")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})

	t.Run("unauthenticated request gets 401 with MCP PRM WWW-Authenticate", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
		www := strings.Join(rec.Header().Values("WWW-Authenticate"), " | ")
		if !strings.Contains(www, `resource_metadata="`+prmURL+`"`) {
			t.Fatalf("WWW-Authenticate = %q, want resource_metadata=%q", www, prmURL)
		}
		if !strings.Contains(www, `DPoP algs="ES256 EdDSA"`) {
			t.Fatalf("WWW-Authenticate = %q, want DPoP algs", www)
		}
	})

	t.Run("insufficient scope gets 403 with PRM challenge", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+unboundToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		www := rec.Header().Get("WWW-Authenticate")
		if !strings.Contains(www, `insufficient_scope`) || !strings.Contains(www, prmURL) {
			t.Fatalf("WWW-Authenticate = %q, want insufficient_scope and PRM URL", www)
		}
	})

	t.Run("DPoP-bound token presented as Bearer fails with 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("DPoP POST /mcp succeeds for multi-call DAG tool without replaying DPoP, and replay fails closed", func(t *testing.T) {
		targetURL := "https://orchestra.chefgroep.online/mcp"
		proof, err := auth.SignDPoPProof(priv, http.MethodPost, targetURL, validToken, "", time.Now().UTC(), rand.Reader)
		if err != nil {
			t.Fatalf("SignDPoPProof: %v", err)
		}
		body := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"get_job_dependencies","arguments":{"job_id":"job_1"}}}`
		req := httptest.NewRequest(http.MethodPost, targetURL, strings.NewReader(body))
		req.Header.Set("Authorization", "DPoP "+validToken)
		req.Header.Set("DPoP", proof)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		resp := decodeJSONMap(t, rec.Body.Bytes())
		if resp["result"].(map[string]any)["isError"] != false {
			t.Fatalf("expected isError=false, got %v", resp)
		}

		// Replay of the same DPoP proof must fail closed with 401.
		replayReq := httptest.NewRequest(http.MethodPost, targetURL, strings.NewReader(body))
		replayReq.Header.Set("Authorization", "DPoP "+validToken)
		replayReq.Header.Set("DPoP", proof)
		replayRec := httptest.NewRecorder()
		handler.ServeHTTP(replayRec, replayReq)
		if replayRec.Code != http.StatusUnauthorized {
			t.Fatalf("replay status = %d, want 401", replayRec.Code)
		}
	})

	t.Run("oversize request returns 413", func(t *testing.T) {
		targetURL := "https://orchestra.chefgroep.online/mcp"
		proof, err := auth.SignDPoPProof(priv, http.MethodPost, targetURL, validToken, "", time.Now().UTC(), rand.Reader)
		if err != nil {
			t.Fatalf("SignDPoPProof: %v", err)
		}
		big := bytes.Repeat([]byte("a"), 5000)
		req := httptest.NewRequest(http.MethodPost, targetURL, bytes.NewReader(big))
		req.Header.Set("Authorization", "DPoP "+validToken)
		req.Header.Set("DPoP", proof)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})

	t.Run("telemetry tool returns clean 503 when telemetry plane is not mounted", func(t *testing.T) {
		targetURL := "https://orchestra.chefgroep.online/mcp"
		proof, err := auth.SignDPoPProof(priv, http.MethodPost, targetURL, validToken, "", time.Now().UTC(), rand.Reader)
		if err != nil {
			t.Fatalf("SignDPoPProof: %v", err)
		}
		body := `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`
		req := httptest.NewRequest(http.MethodPost, targetURL, strings.NewReader(body))
		req.Header.Set("Authorization", "DPoP "+validToken)
		req.Header.Set("DPoP", proof)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		sc := out["result"].(map[string]any)["structuredContent"].(map[string]any)
		if sc["code"] != "telemetry_unavailable" {
			t.Fatalf("code = %v, want telemetry_unavailable", sc["code"])
		}
	})
}

func TestHTTPHandlerResponseOverflow(t *testing.T) {
	controlMux := http.NewServeMux()
	controlMux.HandleFunc("GET /v1/control/whoami", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte("x"), 2048))
	})
	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "agent-1", Scopes: []string{"control:read"}, Method: auth.MethodLocalJWT}, nil
	})
	scopes := defaultScopePolicy()
	handler, err := NewHTTPHandler(HTTPConfig{
		Server:           NewServer(ServerConfig{Version: "test", Scopes: scopes}),
		Authenticator:    authenticator,
		ControlHandler:   controlMux,
		Scopes:           scopes,
		MaxResponseBytes: 1024,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	for _, tc := range []struct {
		name     string
		tool     string
		wantCode string
	}{
		{"response overflow", "whoami", errCodeResponseTooLarge},
		{"unmounted telemetry", "get_telemetry_overview", errCodeTelemetryUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"`+tc.tool+`"}}`))
			req.Header.Set("Authorization", "Bearer tok-1")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			sc := decodeJSONMap(t, rec.Body.Bytes())["result"].(map[string]any)["structuredContent"].(map[string]any)
			if sc["code"] != tc.wantCode || sc["retryable"] != false {
				t.Fatalf("unexpected payload: %v", sc)
			}
			if strings.TrimSpace(sc["hint"].(string)) == "" {
				t.Fatalf("expected recovery hint: %v", sc)
			}
		})
	}
}

func TestNewHTTPHandlerValidation(t *testing.T) {
	srv := NewServer(ServerConfig{})
	authFn := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) { return nil, nil })
	ctrl := http.NewServeMux()
	if _, err := NewHTTPHandler(HTTPConfig{}); err == nil {
		t.Fatal("expected error for missing server")
	}
	if _, err := NewHTTPHandler(HTTPConfig{Server: srv}); err == nil {
		t.Fatal("expected error for missing authenticator")
	}
	if _, err := NewHTTPHandler(HTTPConfig{Server: srv, Authenticator: authFn}); err == nil {
		t.Fatal("expected error for missing control handler")
	}
	if _, err := NewHTTPHandler(HTTPConfig{Server: srv, Authenticator: authFn, ControlHandler: ctrl, Scopes: authz.ScopePolicy{Read: []string{"control:read"}}}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
