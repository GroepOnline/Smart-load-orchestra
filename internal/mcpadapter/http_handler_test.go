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
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type httpHandlerTestFixture struct {
	priv         *ecdsa.PrivateKey
	handler      http.Handler
	validToken   string
	unboundToken string
	prmURL       string
}

func newHTTPHandlerTestFixture(t *testing.T) *httpHandlerTestFixture {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	jkt, err := pkgauth.JWKThumbprint(priv.Public())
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
	controlMux.HandleFunc("GET /v1/control/jobs/{id}/graph", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("DPoP") != "" {
			t.Errorf("inner handler must not receive Authorization or DPoP headers")
		}
		p, ok := auth.PrincipalFromContext(r.Context())
		if !ok || p.Subject != "agent-1" {
			t.Errorf("inner handler missing verified principal")
		}
		id := r.PathValue("id")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"root_job_id":"` + id + `","direction":"both","max_depth":4,"max_nodes":100,"include_terminal":true,"nodes":[{"id":"job_up","tenant_id":"t1","kind":"workload","state":"succeeded","depth":-1},{"id":"` + id + `","tenant_id":"t1","kind":"workload","state":"succeeded","depth":0}],"edges":[{"from_job_id":"job_up","to_job_id":"` + id + `","allow_failure":false,"status":"satisfied"}],"truncated":false}`))
	})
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
	controlMux.HandleFunc("GET /v1/control/systems", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte("x"), 70000))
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
	return &httpHandlerTestFixture{
		priv:         priv,
		handler:      handler,
		validToken:   validToken,
		unboundToken: unboundToken,
		prmURL:       prmURL,
	}
}

func (f *httpHandlerTestFixture) postDPoP(t *testing.T, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	targetURL := "https://orchestra.chefgroep.online/mcp"
	proof, err := pkgauth.SignDPoPProof(f.priv, http.MethodPost, targetURL, f.validToken, "", time.Now().UTC(), rand.Reader)
	if err != nil {
		t.Fatalf("SignDPoPProof: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, targetURL, bytes.NewReader(body))
	req.Header.Set("Authorization", "DPoP "+f.validToken)
	req.Header.Set("DPoP", proof)
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

func TestHTTPHandlerSecurityAndDPoP(t *testing.T) {
	f := newHTTPHandlerTestFixture(t)
	handler := f.handler
	prmURL := f.prmURL
	validToken := f.validToken
	unboundToken := f.unboundToken
	priv := f.priv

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
		proof, err := pkgauth.SignDPoPProof(priv, http.MethodPost, targetURL, validToken, "", time.Now().UTC(), rand.Reader)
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
		rec := f.postDPoP(t, bytes.Repeat([]byte("a"), 5000))
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})
}

func TestHTTPHandlerTypedErrors(t *testing.T) {
	f := newHTTPHandlerTestFixture(t)

	t.Run("telemetry tool returns clean 503 when telemetry plane is not mounted", func(t *testing.T) {
		rec := f.postDPoP(t, []byte(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`))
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
		if sc["retryable"] != false || sc["hint"] == "" {
			t.Fatalf("expected retryable=false and non-empty hint, got %v", sc)
		}
	})

	t.Run("oversize in-process backend response returns typed response_too_large", func(t *testing.T) {
		rec := f.postDPoP(t, []byte(`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"list_systems"}}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		res := out["result"].(map[string]any)
		if res["isError"] != true {
			t.Fatalf("expected isError=true, got %v", res)
		}
		sc := res["structuredContent"].(map[string]any)
		if sc["code"] != "response_too_large" || sc["retryable"] != false || sc["hint"] == "" {
			t.Fatalf("unexpected response_too_large payload: %v", sc)
		}
	})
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
	if _, err := NewHTTPHandler(HTTPConfig{
		Server:         srv,
		Authenticator:  authFn,
		ControlHandler: ctrl,
		CORS:           CORSConfig{AllowedOrigins: []string{"*"}},
	}); err == nil {
		t.Fatal("expected error for wildcard CORS origin without explicit opt-in")
	}
}

func assertExposedCORSHeaders(t *testing.T, rec *httptest.ResponseRecorder, wantOrigin string) {
	t.Helper()
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != wantOrigin {
		t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, wantOrigin)
	}
	if got := rec.Header().Get("Vary"); !strings.Contains(got, "Origin") {
		t.Fatalf("Vary = %q, want Origin", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Fatalf("Access-Control-Allow-Credentials = %q, must never be set", got)
	}
	expose := rec.Header().Get("Access-Control-Expose-Headers")
	for _, hdr := range []string{"WWW-Authenticate", "DPoP-Nonce", "Mcp-Session-Id", "Retry-After"} {
		if !strings.Contains(expose, hdr) {
			t.Fatalf("Access-Control-Expose-Headers = %q, missing %q", expose, hdr)
		}
	}
}

func newCORSHTTPHandler(t *testing.T, authFn auth.Authenticator, corsCfg CORSConfig) *HTTPHandler {
	t.Helper()
	scopes := defaultScopePolicy()
	srv := NewServer(ServerConfig{Version: "test", Scopes: scopes})
	ctrl := http.NewServeMux()
	h, err := NewHTTPHandler(HTTPConfig{
		Server:              srv,
		Authenticator:       authFn,
		ControlHandler:      ctrl,
		Scopes:              scopes,
		ResourceMetadataURL: "https://orchestra.chefgroep.online/.well-known/oauth-protected-resource/mcp",
		CORS:                corsCfg,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	return h
}

func TestHTTPHandlerCORSPreflight(t *testing.T) {
	const allowedOrigin = "https://inspector.example.com"
	h := newCORSHTTPHandler(t, auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return nil, auth.ErrToken
	}), CORSConfig{
		AllowedOrigins: []string{"HTTPS://Inspector.Example.com"},
		MaxAgeSeconds:  300,
	})

	t.Run("allowlisted origin gets 204 and preflight headers without credentials", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "https://orchestra.chefgroep.online/mcp", nil)
		req.Header.Set("Origin", allowedOrigin)
		req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != allowedOrigin {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, allowedOrigin)
		}
		if got := rec.Header().Get("Access-Control-Allow-Methods"); got != "POST, OPTIONS" {
			t.Fatalf("Access-Control-Allow-Methods = %q, want POST, OPTIONS", got)
		}
		if got := rec.Header().Get("Access-Control-Max-Age"); got != "300" {
			t.Fatalf("Access-Control-Max-Age = %q, want 300", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
			t.Fatalf("Access-Control-Allow-Credentials = %q, must be empty", got)
		}
		allowHdrs := rec.Header().Get("Access-Control-Allow-Headers")
		for _, hdr := range []string{"Accept", "Authorization", "Content-Type", "DPoP", "MCP-Protocol-Version", "Mcp-Session-Id"} {
			if !strings.Contains(allowHdrs, hdr) {
				t.Fatalf("Access-Control-Allow-Headers = %q, missing %q", allowHdrs, hdr)
			}
		}
	})

	t.Run("unlisted or missing origin gets 403 without ACAO", func(t *testing.T) {
		for _, origin := range []string{"https://evil.example.com", "", "null"} {
			req := httptest.NewRequest(http.MethodOptions, "https://orchestra.chefgroep.online/mcp", nil)
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("origin %q: status = %d, want 403", origin, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("origin %q: Access-Control-Allow-Origin = %q, want empty", origin, got)
			}
		}
	})
}

func TestHTTPHandlerCORSExposedHeadersOnResponses(t *testing.T) {
	const allowedOrigin = "https://inspector.example.com"
	authFn := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
		switch token {
		case "ok-token":
			return &auth.Principal{Subject: "op-1", Scopes: []string{"control:read"}, Method: auth.MethodLocalJWT}, nil
		case "no-scope":
			return &auth.Principal{Subject: "op-2", Scopes: []string{"other:read"}, Method: auth.MethodLocalJWT}, nil
		case "replay-cap":
			return nil, auth.ErrDPoPReplayCapacityExceeded
		case "replay-unavail":
			return nil, auth.ErrDPoPReplayUnavailable
		default:
			return nil, auth.ErrToken
		}
	})
	h := newCORSHTTPHandler(t, authFn, CORSConfig{AllowedOrigins: []string{allowedOrigin}})

	cases := []struct {
		name       string
		method     string
		authHeader string
		cookie     string
		wantStatus int
	}{
		{name: "200 ping", method: http.MethodPost, authHeader: "Bearer ok-token", wantStatus: http.StatusOK},
		{name: "401 unauthenticated", method: http.MethodPost, wantStatus: http.StatusUnauthorized},
		{name: "403 insufficient scope", method: http.MethodPost, authHeader: "Bearer no-scope", wantStatus: http.StatusForbidden},
		{name: "403 browser cookie rejected", method: http.MethodPost, authHeader: "Bearer ok-token", cookie: "sid=1", wantStatus: http.StatusForbidden},
		{name: "405 method not allowed", method: http.MethodGet, wantStatus: http.StatusMethodNotAllowed},
		{name: "429 replay capacity", method: http.MethodPost, authHeader: "Bearer replay-cap", wantStatus: http.StatusTooManyRequests},
		{name: "503 replay unavailable", method: http.MethodPost, authHeader: "Bearer replay-unavail", wantStatus: http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
			req.Header.Set("Origin", allowedOrigin)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			if tc.cookie != "" {
				req.Header.Set("Cookie", tc.cookie)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			assertExposedCORSHeaders(t, rec, allowedOrigin)
		})
	}

	t.Run("disallowed origin omits ACAO and still rejects cookies", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/mcp", strings.NewReader(`{}`))
		req.Header.Set("Origin", "https://untrusted.example.com")
		req.Header.Set("Cookie", "sid=1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want empty", got)
		}
		if got := rec.Header().Get("Access-Control-Expose-Headers"); got != "" {
			t.Fatalf("Access-Control-Expose-Headers = %q, want empty", got)
		}
	})
}
