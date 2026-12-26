package main

import (
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

func TestNodePlaneAuthenticatorIgnoresIntrospection(t *testing.T) {
	setServingEnv(t)
	cfg, err := loadControlPlaneFile(os.Getenv("CHEF_CONTROL_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active":false}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL+"/introspect")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

	contract := validTestContract()
	const nodeSub = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	validJWT := signedNodeTestJWT(t, priv, nodeSub, time.Duration(contract.NodeJWTMaxTTLSec-10)*time.Second)
	longJWT := signedNodeTestJWT(t, priv, nodeSub, time.Duration(contract.NodeJWTMaxTTLSec+60)*time.Second)

	authn, err := nodePlaneAuthenticator(cfg, contract, nil)
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		req := httptest.NewRequest(method, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials", nil)
		p, authErr := authn.Authenticate(t.Context(), req, validJWT)
		if authErr != nil || p.Subject != nodeSub || p.Method != auth.MethodNodeJWT {
			t.Fatalf("%s Authenticate = (%+v, %v); want sub=%s method=%s", method, p, authErr, nodeSub, auth.MethodNodeJWT)
		}
		if _, authErr := authn.Authenticate(t.Context(), req, longJWT); authErr == nil {
			t.Fatalf("%s accepted JWT exceeding contract.NodeJWTMaxTTLSec", method)
		}
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("node plane called introspection %d times; want 0", got)
	}
}

func TestNodePlaneAuthenticatorRemainsLocalJWKSOnly(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)

	var introspectCalls atomic.Int32
	introSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		introspectCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(introSrv.Close)

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	// Even when CHEF_AUTH_INTROSPECT_URL is configured for planes 1/3,
	// plane 2 (node) must stay local JWKS JWT only per SPEC.md:15 and
	// api/openapi/node-v1.yaml:5.
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	contract := validTestContract()
	authn, err := nodePlaneAuthenticator(cfg, contract, nil)
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}
	handler := auth.RequireAuthentication(authn, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	now := time.Now().UTC()
	runnerJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
	})

	for _, path := range []string{
		"/v1/node/sys_01JTEST/heartbeat",
		"/v1/node/attempts/att_01JTEST/credentials",
		"/v1/node/attempts/att_01JTEST/artifacts/presign",
		"/v1/node/sys_01JTEST/ws-ticket",
	} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.Header.Set("Authorization", "Bearer "+runnerJWT)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s: status = %d; want 200 (%s)", path, rec.Code, rec.Body.String())
		}
	}
	if got := introspectCalls.Load(); got != 0 {
		t.Fatalf("node plane must not call RFC 7662 introspection; got %d calls", got)
	}

	// NodeJWTMaxTTLSec is enforced locally via JWKS.
	tooLongJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(time.Duration(contract.NodeJWTMaxTTLSec+120) * time.Second))
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat", nil)
	req.Header.Set("Authorization", "Bearer "+tooLongJWT)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("excessive TTL status = %d; want 401 (%s)", rec.Code, rec.Body.String())
	}
}
