package serverapp

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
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

func TestServerPlaneAuthenticatorsEnforceDPoP(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "")

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	replayStore, err := dpopReplayStoreFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctrlAuth, err := controlAuthenticator(cfg, nil, dpopReplayOptions{plane: "control", store: replayStore})
	if err != nil {
		t.Fatalf("controlAuthenticator: %v", err)
	}
	nodeAuth, err := nodePlaneAuthenticator(cfg, validTestContract(), nil, dpopReplayOptions{plane: "node", store: replayStore})
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}

	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	boundJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5*time.Minute)).
			Claim("cnf", map[string]any{"jkt": jkt})
	})

	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	ctrlHandler := auth.RequireAuthentication(ctrlAuth, ok)
	nodeHandler := auth.RequireAuthentication(nodeAuth, ok)

	// Valid DPoP succeeds on control plane, then replay fails.
	const ctrlURL = "https://orchestra.chefgroep.online/v1/control/pools"
	ctrlProof, err := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, ctrlURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	req.Header.Set("Authorization", "DPoP "+boundJWT)
	req.Header.Set("DPoP", ctrlProof)
	rec := httptest.NewRecorder()
	ctrlHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("control DPoP status = %d; want 200 (%s)", rec.Code, rec.Body.String())
	}

	recReplay := httptest.NewRecorder()
	ctrlHandler.ServeHTTP(recReplay, req)
	if recReplay.Code != http.StatusUnauthorized {
		t.Fatalf("control DPoP replay status = %d; want 401", recReplay.Code)
	}

	// Valid DPoP succeeds on node plane, Bearer fails with 401.
	const nodeURL = "https://orchestra.chefgroep.online/v1/node/sys_01JTEST/heartbeat"
	nodeProof, err := pkgauth.SignDPoPProof(dpopKey, http.MethodPost, nodeURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nodeReq := httptest.NewRequest(http.MethodPost, nodeURL, nil)
	nodeReq.Header.Set("Authorization", "DPoP "+boundJWT)
	nodeReq.Header.Set("DPoP", nodeProof)
	nodeRec := httptest.NewRecorder()
	nodeHandler.ServeHTTP(nodeRec, nodeReq)
	if nodeRec.Code != http.StatusOK {
		t.Fatalf("node DPoP status = %d; want 200 (%s)", nodeRec.Code, nodeRec.Body.String())
	}

	bearerNodeReq := httptest.NewRequest(http.MethodPost, nodeURL, nil)
	bearerNodeReq.Header.Set("Authorization", "Bearer "+boundJWT)
	bearerRec := httptest.NewRecorder()
	nodeHandler.ServeHTTP(bearerRec, bearerNodeReq)
	if bearerRec.Code != http.StatusUnauthorized {
		t.Fatalf("bound token as Bearer status = %d; want 401", bearerRec.Code)
	}
}

func TestDPoPVerifierTrustProxyHeadersEnvOverride(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	const accessTok = "proxy-override-token"
	makeProxiedReq := func(t *testing.T, remoteAddr string) (*http.Request, string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "http://10.0.0.5:8080/v1/control/pools", nil)
		req.RemoteAddr = remoteAddr
		req.Header.Set("X-Forwarded-Proto", "https")
		req.Header.Set("X-Forwarded-Host", "orchestra.chefgroep.online")
		proof, signErr := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
		if signErr != nil {
			t.Fatal(signErr)
		}
		return req, proof
	}

	// Explicit "false" env var overrides cfg.Auth.DPoPTrustProxyHeaders = true.
	t.Run("env false overrides config true", func(t *testing.T) {
		c := cfg
		c.Auth.DPoPTrustProxyHeaders = true
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "false")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "")
		v, err := dpopVerifierFromConfig(c)
		if err != nil {
			t.Fatalf("dpopVerifierFromConfig: %v", err)
		}
		req, proof := makeProxiedReq(t, "127.0.0.1:54321")
		if err := v.VerifyProof(req, proof, accessTok, jkt); err == nil {
			t.Fatal("VerifyProof accepted forwarded headers when CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS=false")
		}
	})

	// Explicit "true" env var overrides cfg.Auth.DPoPTrustProxyHeaders = false (loopback peer only by default).
	t.Run("env true overrides config false", func(t *testing.T) {
		c := cfg
		c.Auth.DPoPTrustProxyHeaders = false
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "true")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "")
		v, err := dpopVerifierFromConfig(c)
		if err != nil {
			t.Fatalf("dpopVerifierFromConfig: %v", err)
		}
		req, proof := makeProxiedReq(t, "127.0.0.1:54321")
		if err := v.VerifyProof(req, proof, accessTok, jkt); err != nil {
			t.Fatalf("VerifyProof rejected forwarded headers when CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS=true: %v", err)
		}
		untrustedReq, untrustedProof := makeProxiedReq(t, "198.51.100.10:54321")
		if err := v.VerifyProof(untrustedReq, untrustedProof, accessTok, jkt); err == nil {
			t.Fatal("VerifyProof accepted forwarded headers from non-loopback peer without TrustedProxyCIDRs")
		}
	})

	// Empty env var preserves cfg.Auth.DPoPTrustProxyHeaders = true.
	t.Run("empty env falls back to config true", func(t *testing.T) {
		c := cfg
		c.Auth.DPoPTrustProxyHeaders = true
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "")
		v, err := dpopVerifierFromConfig(c)
		if err != nil {
			t.Fatalf("dpopVerifierFromConfig: %v", err)
		}
		req, proof := makeProxiedReq(t, "127.0.0.1:54321")
		if err := v.VerifyProof(req, proof, accessTok, jkt); err != nil {
			t.Fatalf("VerifyProof rejected forwarded headers with config true and empty env: %v", err)
		}
	})

	// CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS env override authorizes configured proxy subnet.
	t.Run("trusted proxy CIDRs env override", func(t *testing.T) {
		c := cfg
		c.Auth.DPoPTrustProxyHeaders = true
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "true")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "10.20.0.0/16, 127.0.0.1/32")
		v, err := dpopVerifierFromConfig(c)
		if err != nil {
			t.Fatalf("dpopVerifierFromConfig: %v", err)
		}
		req, proof := makeProxiedReq(t, "10.20.1.9:54321")
		if err := v.VerifyProof(req, proof, accessTok, jkt); err != nil {
			t.Fatalf("VerifyProof rejected trusted CIDR peer: %v", err)
		}
	})

	// Invalid CIDR fails closed.
	t.Run("invalid trusted proxy CIDR fails closed", func(t *testing.T) {
		c := cfg
		c.Auth.DPoPTrustProxyHeaders = true
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "true")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "not-a-cidr")
		if _, err := dpopVerifierFromConfig(c); err == nil {
			t.Fatal("dpopVerifierFromConfig accepted invalid CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS")
		}
	})

	// Invalid boolean fails closed.
	t.Run("invalid env fails closed", func(t *testing.T) {
		t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
		t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "not-a-bool")
		t.Setenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS", "")
		if _, err := dpopVerifierFromConfig(cfg); err == nil {
			t.Fatal("dpopVerifierFromConfig accepted invalid CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS")
		}
	})
}
