package main

import (
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func signedRunnerJWT(t *testing.T, priv ed25519.PrivateKey, subject string, ttl time.Duration) string {
	t.Helper()
	now := time.Now()
	return signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject(subject).
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(ttl))
	})
}

func TestNodePlaneAuthenticatorAlwaysUsesLocalJWKS(t *testing.T) {
	const sysID = "sys_01JTESTNODE00000000000002"
	setServingEnv(t)
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)
	var calls atomic.Int32
	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(introspection.Close)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introspection.URL)

	cfg, err := loadControlPlaneFile(os.Getenv("CHEF_CONTROL_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	authn, err := nodePlaneAuthenticator(cfg, validTestContract())
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}

	runnerJWT := signedRunnerJWT(t, priv, sysID, 5*time.Minute)
	req := httptest.NewRequest(http.MethodPost, "/v1/node/"+sysID+"/heartbeat", nil)
	principal, err := authn.Authenticate(t.Context(), req, runnerJWT)
	if err != nil {
		t.Fatalf("local JWKS authenticate err = %v", err)
	}
	if principal.Subject != sysID || principal.Method != auth.MethodNodeJWT {
		t.Fatalf("principal = %+v; want sub=%s method=%s", principal, sysID, auth.MethodNodeJWT)
	}

	if _, err := authn.Authenticate(t.Context(), req, "opaque-token"); err == nil {
		t.Fatal("accepted opaque token on the node plane")
	}
	overTTL := signedRunnerJWT(t, priv, sysID, time.Hour)
	if _, err := authn.Authenticate(t.Context(), req, overTTL); err == nil {
		t.Fatal("accepted node token exceeding maximum TTL")
	}
	if calls.Load() != 0 {
		t.Fatal("node credentials sent to introspection endpoint")
	}
}
