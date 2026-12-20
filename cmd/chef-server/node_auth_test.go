package main

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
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

func mountNodePlaneForAuthTest(t *testing.T, introspectURL string) (*http.ServeMux, ed25519.PrivateKey) {
	t.Helper()
	setServingEnv(t)
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introspectURL)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"node"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil, validTestContract())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(handlers.Close)
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"node"}, handlers); err != nil {
		t.Fatal(err)
	}
	return mux, priv
}

func TestNodePlaneIntrospectionActiveAndRevokedRunnerJWT(t *testing.T) {
	const sysID = "sys_01JTESTNODE00000000000000"
	var revoked atomic.Bool

	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if revoked.Load() {
			_, _ = w.Write([]byte(`{"active":false}`))
			return
		}
		exp := strconv.FormatInt(time.Now().Add(5*time.Minute).Unix(), 10)
		_, _ = w.Write([]byte(`{"active":true,"sub":"` + sysID + `","aud":"https://orchestra.chefgroep.online","exp":` + exp + `}`))
	}))
	t.Cleanup(introspection.Close)

	mux, priv := mountNodePlaneForAuthTest(t, introspection.URL)
	runnerJWT := signedRunnerJWT(t, priv, sysID, 5*time.Minute)

	endpoints := []struct {
		name           string
		path           string
		body           string
		headers        map[string]string
		wantActiveCode int
	}{
		{
			name:           "Heartbeat",
			path:           "/v1/node/" + sysID + "/heartbeat",
			body:           `{"available_slots":1,"capacity":{"cpu_millis":4000,"memory_bytes":4096}}`,
			wantActiveCode: http.StatusBadRequest, // missing Idempotency-Key proves auth succeeded and handler ran
		},
		{
			name:           "ClaimLease",
			path:           "/v1/node/" + sysID + "/leases/claim",
			body:           `{"attempt_id":"att_01JTEST000000000000000000"}`,
			wantActiveCode: http.StatusBadRequest, // missing Idempotency-Key proves auth succeeded and handler ran
		},
		{
			name:           "IssueAttemptCredentials",
			path:           "/v1/node/attempts/att_01JTEST000000000000000000/credentials",
			body:           `{}`,
			headers:        map[string]string{"Idempotency-Key": "idem-cred", "X-Fence-Token": "1"},
			wantActiveCode: http.StatusNotImplemented, // unconfigured broker proves auth succeeded and handler ran
		},
		{
			name:           "PresignArtifact",
			path:           "/v1/node/attempts/att_01JTEST000000000000000000/artifacts/presign",
			body:           `{}`,
			headers:        map[string]string{"Idempotency-Key": "idem-presign", "X-Fence-Token": "1"},
			wantActiveCode: http.StatusNotImplemented, // unconfigured presigner proves auth succeeded and handler ran
		},
	}

	t.Run("active runner JWT passes node plane authentication", func(t *testing.T) {
		revoked.Store(false)
		for _, ep := range endpoints {
			t.Run(ep.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.body))
				req.Header.Set("Authorization", "Bearer "+runnerJWT)
				req.Header.Set("Content-Type", "application/json")
				for k, v := range ep.headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != ep.wantActiveCode {
					t.Fatalf("%s active JWT status = %d body=%s; want %d", ep.name, rec.Code, rec.Body.String(), ep.wantActiveCode)
				}
			})
		}

		// Subject from introspection is still enforced against {sysId} path binding.
		req := httptest.NewRequest(http.MethodPost, "/v1/node/sys_OTHER/heartbeat", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+runnerJWT)
		req.Header.Set("Idempotency-Key", "idem-mismatch")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("mismatched sysId status = %d body=%s; want 403", rec.Code, rec.Body.String())
		}
	})

	t.Run("revoked runner JWT is rejected with 401 before reaching node handlers", func(t *testing.T) {
		revoked.Store(true)
		for _, ep := range endpoints {
			t.Run(ep.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.body))
				req.Header.Set("Authorization", "Bearer "+runnerJWT)
				req.Header.Set("Content-Type", "application/json")
				for k, v := range ep.headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusUnauthorized {
					t.Fatalf("%s revoked JWT status = %d body=%s; want 401", ep.name, rec.Code, rec.Body.String())
				}
				var problem map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
					t.Fatalf("%s problem JSON: %v (%s)", ep.name, err, rec.Body.String())
				}
				if problem["code"] != "token_inactive" {
					t.Fatalf("%s problem code = %v; want token_inactive", ep.name, problem["code"])
				}
				if got := rec.Header().Get("WWW-Authenticate"); got != `Bearer error="invalid_token"` {
					t.Fatalf("%s WWW-Authenticate = %q; want Bearer error=\"invalid_token\"", ep.name, got)
				}
			})
		}
	})
}

func TestNodePlaneIntrospectionFailClosedAndFallback(t *testing.T) {
	const sysID = "sys_01JTESTNODE00000000000001"
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(down.Close)

	setServingEnv(t)
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", down.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")

	cfg, err := loadControlPlaneFile(os.Getenv("CHEF_CONTROL_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	authn, err := nodePlaneAuthenticator(cfg, validTestContract())
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}
	runnerJWT := signedRunnerJWT(t, priv, sysID, 5*time.Minute)

	// Mutating request fails closed with 503 when introspection is unavailable.
	postReq := httptest.NewRequest(http.MethodPost, "/v1/node/"+sysID+"/heartbeat", nil)
	if _, err := authn.Authenticate(t.Context(), postReq, runnerJWT); !errors.Is(err, auth.ErrIntrospectionUnavailable) {
		t.Fatalf("mutating authenticate err = %v; want ErrIntrospectionUnavailable", err)
	}

	// Read-only request falls back to local JWKS verifier when introspection is unavailable.
	getReq := httptest.NewRequest(http.MethodGet, "/v1/node/enroll/reg_1/status", nil)
	principal, err := authn.Authenticate(t.Context(), getReq, runnerJWT)
	if err != nil {
		t.Fatalf("read-only fallback err = %v", err)
	}
	if principal.Subject != sysID {
		t.Fatalf("fallback subject = %q; want %q", principal.Subject, sysID)
	}
}

func TestNodePlaneAuthenticatorWithoutIntrospectURLUsesLocalJWKS(t *testing.T) {
	const sysID = "sys_01JTESTNODE00000000000002"
	setServingEnv(t)
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")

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

	// Partial introspection credentials fail closed at startup when URL is set.
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "http://127.0.0.1:1/introspect")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "node-client-only")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	if _, err := nodePlaneAuthenticator(cfg, validTestContract()); err == nil {
		t.Fatal("expected error for partial introspection credentials in nodePlaneAuthenticator")
	}
}
