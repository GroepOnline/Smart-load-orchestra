package main

import (
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func signedNodeTestJWT(t *testing.T, priv ed25519.PrivateKey, subject string, ttl time.Duration) string {
	t.Helper()
	now := time.Now()
	return signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject(subject).
			Issuer("https://issuer.example.test").
			Audience([]string{"chefgroep-orchestrator"}).
			IssuedAt(now).
			Expiration(now.Add(ttl))
	})
}

func TestNodePlaneAuthenticatorIntrospection(t *testing.T) {
	setServingEnv(t)
	cfg, err := loadControlPlaneFile(os.Getenv("CHEF_CONTROL_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)

	contract := validTestContract()
	const nodeSub = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	validJWT := signedNodeTestJWT(t, priv, nodeSub, time.Duration(contract.NodeJWTMaxTTLSec-10)*time.Second)

	t.Run("active token authenticates via introspection without caching", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if err := r.ParseForm(); err != nil || r.PostForm.Get("token") != validJWT {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
			_, _ = w.Write([]byte(`{"active":true,"sub":"` + nodeSub + `","aud":"chefgroep-orchestrator","exp":` + exp + `}`))
		}))
		t.Cleanup(srv.Close)
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL)
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

		authn, err := nodePlaneAuthenticator(cfg, contract)
		if err != nil {
			t.Fatalf("nodePlaneAuthenticator: %v", err)
		}
		for i := 1; i <= 2; i++ {
			req := httptest.NewRequest(http.MethodPost, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials", nil)
			p, authErr := authn.Authenticate(t.Context(), req, validJWT)
			if authErr != nil {
				t.Fatalf("call %d Authenticate: %v", i, authErr)
			}
			if p.Subject != nodeSub || p.Method != auth.MethodIntrospection {
				t.Fatalf("call %d principal = %+v; want sub=%s method=%s", i, p, nodeSub, auth.MethodIntrospection)
			}
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("introspection calls = %d; want 2 (no active:true caching)", got)
		}
	})

	t.Run("revoked token fails with 401 token_inactive on protected node routes", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"active":false}`))
		}))
		t.Cleanup(srv.Close)
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL)
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

		nodeRT, err := buildNodePlaneRuntime(os.Getenv("CHEF_CONTROL_CONFIG"), failingControlSlotPin{}, contract, nil)
		if err != nil {
			t.Fatalf("buildNodePlaneRuntime: %v", err)
		}
		if nodeRT.closer != nil {
			t.Cleanup(func() { _ = nodeRT.closer.Close() })
		}

		routes := []struct {
			name   string
			method string
			path   string
			body   string
		}{
			{
				name:   "IssueAttemptCredentials",
				method: http.MethodPost,
				path:   "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials",
			},
			{
				name:   "PresignArtifact",
				method: http.MethodPost,
				path:   "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/presign",
				body:   `{"artifact_path":"out.tar.gz","method":"PUT"}`,
			},
			{
				name:   "IssueNodeTicket",
				method: http.MethodPost,
				path:   "/v1/node/" + nodeSub + "/ws-ticket",
			},
		}
		for i, tc := range routes {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+validJWT)
			req.Header.Set("Idempotency-Key", "idem-"+tc.name)
			req.Header.Set("X-Fence-Token", "1")
			rec := httptest.NewRecorder()
			nodeRT.handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("%s status = %d body=%s; want 401", tc.name, rec.Code, rec.Body.String())
			}
			var prob map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &prob); err != nil {
				t.Fatalf("%s decode problem: %v", tc.name, err)
			}
			if prob["code"] != "token_inactive" {
				t.Fatalf("%s problem code = %v; want token_inactive", tc.name, prob["code"])
			}
			if got := calls.Load(); got != int32(i+1) {
				t.Fatalf("%s introspection calls = %d; want %d", tc.name, got, i+1)
			}
		}

		// WebSocket channel route remains ticket-authenticated and bypasses bearer introspection.
		wsReq := httptest.NewRequest(http.MethodGet, "/v1/node/"+nodeSub+"/channel", nil)
		wsRec := httptest.NewRecorder()
		nodeRT.handler.ServeHTTP(wsRec, wsReq)
		if wsRec.Code != http.StatusBadRequest {
			t.Fatalf("channel without ticket status = %d body=%s; want 400", wsRec.Code, wsRec.Body.String())
		}
		if got := calls.Load(); got != int32(len(routes)) {
			t.Fatalf("channel route triggered introspection: calls = %d; want %d", got, len(routes))
		}
	})

	t.Run("active token still enforces requireSubject on node routes", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
			_, _ = w.Write([]byte(`{"active":true,"sub":"sys_other_runner","aud":"chefgroep-orchestrator","exp":` + exp + `}`))
		}))
		t.Cleanup(srv.Close)
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL)
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

		nodeRT, err := buildNodePlaneRuntime(os.Getenv("CHEF_CONTROL_CONFIG"), failingControlSlotPin{}, contract, nil)
		if err != nil {
			t.Fatalf("buildNodePlaneRuntime: %v", err)
		}
		if nodeRT.closer != nil {
			t.Cleanup(func() { _ = nodeRT.closer.Close() })
		}

		req := httptest.NewRequest(http.MethodPost, "/v1/node/"+nodeSub+"/ws-ticket", nil)
		req.Header.Set("Authorization", "Bearer "+validJWT)
		req.Header.Set("Idempotency-Key", "idem-subject-mismatch")
		rec := httptest.NewRecorder()
		nodeRT.handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "ERR_SUBJECT_MISMATCH") {
			t.Fatalf("subject mismatch status = %d body=%s; want 403 ERR_SUBJECT_MISMATCH", rec.Code, rec.Body.String())
		}
	})

	t.Run("unreachable introspection fails closed with 503 on mutating node routes and falls back on read-only", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(srv.Close)
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL)
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

		nodeRT, err := buildNodePlaneRuntime(os.Getenv("CHEF_CONTROL_CONFIG"), failingControlSlotPin{}, contract, nil)
		if err != nil {
			t.Fatalf("buildNodePlaneRuntime: %v", err)
		}
		if nodeRT.closer != nil {
			t.Cleanup(func() { _ = nodeRT.closer.Close() })
		}

		for _, path := range []string{
			"/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials",
			"/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/presign",
			"/v1/node/" + nodeSub + "/ws-ticket",
		} {
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"artifact_path":"a","method":"PUT"}`))
			req.Header.Set("Authorization", "Bearer "+validJWT)
			req.Header.Set("Idempotency-Key", "idem-outage")
			req.Header.Set("X-Fence-Token", "1")
			rec := httptest.NewRecorder()
			nodeRT.handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "introspection_unavailable") {
				t.Fatalf("POST %s during outage status = %d body=%s; want 503 introspection_unavailable", path, rec.Code, rec.Body.String())
			}
		}

		// Read-only request falls back to local JWKS verification (which enforces NodeJWTMaxTTLSec).
		authn, err := nodePlaneAuthenticator(cfg, contract)
		if err != nil {
			t.Fatalf("nodePlaneAuthenticator: %v", err)
		}
		getReq := httptest.NewRequest(http.MethodGet, "/v1/node/enroll/enr_1/status", nil)
		p, err := authn.Authenticate(t.Context(), getReq, validJWT)
		if err != nil || p.Subject != nodeSub {
			t.Fatalf("read-only fallback = (%+v, %v); want sub=%s", p, err, nodeSub)
		}
		longJWT := signedNodeTestJWT(t, priv, nodeSub, time.Duration(contract.NodeJWTMaxTTLSec+60)*time.Second)
		if _, err := authn.Authenticate(t.Context(), getReq, longJWT); err == nil {
			t.Fatal("read-only fallback accepted JWT exceeding contract.NodeJWTMaxTTLSec")
		}
	})

	t.Run("unset CHEF_AUTH_INTROSPECT_URL preserves offline JWKS and NodeJWTMaxTTLSec", func(t *testing.T) {
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

		authn, err := nodePlaneAuthenticator(cfg, contract)
		if err != nil {
			t.Fatalf("nodePlaneAuthenticator: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials", nil)
		p, err := authn.Authenticate(t.Context(), req, validJWT)
		if err != nil || p.Subject != nodeSub || p.Method != auth.MethodNodeJWT {
			t.Fatalf("offline Authenticate = (%+v, %v); want sub=%s method=%s", p, err, nodeSub, auth.MethodNodeJWT)
		}
		longJWT := signedNodeTestJWT(t, priv, nodeSub, time.Duration(contract.NodeJWTMaxTTLSec+60)*time.Second)
		if _, err := authn.Authenticate(t.Context(), req, longJWT); err == nil {
			t.Fatal("offline node authenticator accepted JWT exceeding contract.NodeJWTMaxTTLSec")
		}
	})

	t.Run("invalid introspection env fails closed for node plane", func(t *testing.T) {
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", "http://127.0.0.1:1/introspect")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "svc-node")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", filepath.Join(t.TempDir(), "missing.secret"))
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
		if _, err := nodePlaneAuthenticator(cfg, contract); err == nil {
			t.Fatal("expected nodePlaneAuthenticator error for missing CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")
		}
	})
}
