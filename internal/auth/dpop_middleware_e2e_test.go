package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func signBoundJWT(t *testing.T, c claimSet, jkt string) string {
	t.Helper()
	b := jwt.NewBuilder().
		Subject(c.sub).
		Issuer(c.iss).
		Audience(c.aud).
		IssuedAt(c.iat).
		Expiration(c.exp)
	if c.scope != nil {
		b = b.Claim("scope", c.scope)
	}
	if jkt != "" {
		b = b.Claim("cnf", map[string]any{"jkt": jkt})
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), testSigner, jws.WithProtectedHeaders(protectedKID(t, testKID))))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

func TestMiddlewareDPoPChallengesAndErrors(t *testing.T) {
	ecKey, edKey := generateTestDPoPKeys(t)
	ecJKT, _ := pkgauth.JWKThumbprint(ecKey.Public())

	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	cache, err := NewDPoPReplayCache(32, 5*time.Minute, func() time.Time { return testNow })
	if err != nil {
		t.Fatal(err)
	}
	dpopV, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: cache,
		Now:         func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	authn, err := NewIntrospectingAuthenticator(nil, v, WithDPoPVerifier(dpopV))
	if err != nil {
		t.Fatal(err)
	}

	boundTok := signBoundJWT(t, validClaims(), ecJKT)
	unboundTok := signToken(t, validClaims())
	const targetURL = "https://orchestra.chefgroep.online/v1/control/pools"

	validProof, err := pkgauth.SignDPoPProof(ecKey, http.MethodGet, targetURL, boundTok, "", testNow, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongKeyProof, err := pkgauth.SignDPoPProof(edKey, http.MethodGet, targetURL, boundTok, "", testNow, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	unboundProof, err := pkgauth.SignDPoPProof(ecKey, http.MethodGet, targetURL, unboundTok, "", testNow, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Missing Authorization advertises both Bearer and DPoP algs="ES256 EdDSA".
	rec := serveAuthed(t, authn, httptest.NewRequest(http.MethodGet, targetURL, nil), func(*Principal) {})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing status = %d; want 401", rec.Code)
	}
	challenges := rec.Header().Values("WWW-Authenticate")
	if !slices.Contains(challenges, `DPoP algs="ES256 EdDSA"`) || !slices.Contains(challenges, "Bearer") {
		t.Fatalf("missing WWW-Authenticate = %v", challenges)
	}

	// 2. Unbound Bearer token still succeeds with no regression.
	bearerReq := httptest.NewRequest(http.MethodGet, targetURL, nil)
	bearerReq.Header.Set("Authorization", "Bearer "+unboundTok)
	rec = serveAuthed(t, authn, bearerReq, func(*Principal) {})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("unbound Bearer status = %d; want 204 (%s)", rec.Code, rec.Body.String())
	}

	// 3. Valid DPoP request succeeds (case-insensitive scheme), then replay fails.
	dpopReq := httptest.NewRequest(http.MethodGet, targetURL, nil)
	dpopReq.Header.Set("Authorization", "dpop "+boundTok)
	dpopReq.Header.Set("DPoP", validProof)
	rec = serveAuthed(t, authn, dpopReq, func(p *Principal) {
		if p.ConfirmationJKT != ecJKT {
			t.Errorf("ConfirmationJKT = %q; want %q", p.ConfirmationJKT, ecJKT)
		}
	})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("valid DPoP status = %d; want 204 (%s)", rec.Code, rec.Body.String())
	}

	cases := []struct {
		name          string
		setup         func(*http.Request)
		wantCode      string
		wantChallenge string
	}{
		{
			name: "missing DPoP header",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+boundTok)
			},
			wantCode:      "missing_dpop_proof",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_request"`,
		},
		{
			name: "duplicate DPoP header",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+boundTok)
				r.Header.Add("DPoP", validProof)
				r.Header.Add("DPoP", validProof)
			},
			wantCode:      "duplicate_dpop_proof",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_request"`,
		},
		{
			name: "bound token sent as Bearer",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer "+boundTok)
			},
			wantCode:      "dpop_required",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_token"`,
		},
		{
			name: "unbound token sent as DPoP",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+unboundTok)
				r.Header.Set("DPoP", unboundProof)
			},
			wantCode:      "dpop_unbound_token",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_token"`,
		},
		{
			name: "wrong proof key thumbprint",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+boundTok)
				r.Header.Set("DPoP", wrongKeyProof)
			},
			wantCode:      "dpop_binding_mismatch",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_token"`,
		},
		{
			name: "replayed proof jti",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+boundTok)
				r.Header.Set("DPoP", validProof)
			},
			wantCode:      "dpop_proof_replayed",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_dpop_proof"`,
		},
		{
			name: "malformed proof JWS",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "DPoP "+boundTok)
				r.Header.Set("DPoP", "not-a-valid-jws")
			},
			wantCode:      "invalid_dpop_proof",
			wantChallenge: `DPoP algs="ES256 EdDSA", error="invalid_dpop_proof"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, targetURL, nil)
			tc.setup(req)
			rec := serveAuthed(t, authn, req, func(*Principal) {
				t.Error("next handler must not run on rejected DPoP request")
			})
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d; want 401", rec.Code)
			}
			body := decodeProblem(t, rec)
			if body["code"] != tc.wantCode {
				t.Errorf("code = %v; want %s", body["code"], tc.wantCode)
			}
			rawBody := rec.Body.String()
			if strings.Contains(rawBody, boundTok) || strings.Contains(rawBody, validProof) {
				t.Errorf("problem body leaked raw token or proof: %s", rawBody)
			}
			if !slices.Contains(rec.Header().Values("WWW-Authenticate"), tc.wantChallenge) {
				t.Errorf("WWW-Authenticate = %v; want %q", rec.Header().Values("WWW-Authenticate"), tc.wantChallenge)
			}
		})
	}
}

func TestDoWithAuthRetryEndToEndAcrossPlanes(t *testing.T) {
	ecKey, edKey := generateTestDPoPKeys(t)
	now := time.Now().UTC().Truncate(time.Second)

	for name, signer := range map[string]crypto.Signer{
		"ES256": ecKey,
		"EdDSA": edKey,
	} {
		t.Run(name, func(t *testing.T) {
			jkt, err := pkgauth.JWKThumbprint(signer.Public())
			if err != nil {
				t.Fatal(err)
			}

			jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
			verifier, err := NewVerifier(newSource(t, jwks.URL), VerifierConfig{
				Audience:           testAudience,
				Issuer:             testIssuer,
				MaxTokenTTL:        testMaxTTL,
				KeyRefresh:         time.Hour,
				MinRefreshInterval: 30 * time.Second,
				Now:                func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}
			replayCache, err := NewDPoPReplayCache(64, 5*time.Minute, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			dpopVerifier, err := NewDPoPVerifier(DPoPVerifierConfig{
				ClockSkew:   time.Minute,
				ReplayStore: replayCache,
				Now:         func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			boundJWT := signBoundJWT(t, claimSet{
				sub:   "sys_01JTEST",
				iss:   testIssuer,
				aud:   []string{testAudience},
				iat:   now.Add(-time.Second),
				exp:   now.Add(5 * time.Minute),
				scope: "control:read control:write",
			}, jkt)

			// Mock OAuth token endpoint issuing DPoP-bound token.
			tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("DPoP") == "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token": boundJWT,
					"token_type":   "DPoP",
					"expires_in":   300,
				})
			}))
			t.Cleanup(tokenSrv.Close)

			ts, err := pkgauth.NewOAuthTokenSource(pkgauth.OAuthTokenSourceConfig{
				TokenURL:     tokenSrv.URL,
				ClientID:     "client-1",
				ClientSecret: "secret-1",
				DPoPKey:      signer,
				Client:       agentClient(t),
				Timeout:      2 * time.Second,
				MaxBodyBytes: 1 << 20,
				RefreshSkew:  30 * time.Second,
				Clock:        func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			// Introspection endpoint (toggleable to test read-only local JWT fallback).
			var introDown atomic.Bool
			introSrv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
				if introDown.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"active": true,
					"sub":    "sys_01JTEST",
					"scope":  "control:read control:write",
					"aud":    []string{testAudience},
					"exp":    now.Add(5 * time.Minute).Unix(),
					"cnf":    map[string]any{"jkt": jkt},
				})
			})
			introspector, err := NewIntrospector(IntrospectorConfig{
				URL:          introSrv.URL,
				Client:       agentClient(t),
				Timeout:      2 * time.Second,
				MaxBodyBytes: 1 << 20,
				Audience:     testAudience,
				Now:          func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			controlAuth, err := NewIntrospectingAuthenticator(introspector, verifier, WithDPoPVerifier(dpopVerifier))
			if err != nil {
				t.Fatal(err)
			}
			nodeAuth, err := NewNodeAuthenticator(verifier, PathValueSubject("sysId"))
			if err != nil {
				t.Fatal(err)
			}
			nodeAuth.DPoP = dpopVerifier

			proxyDPoP, err := NewDPoPVerifier(DPoPVerifierConfig{
				ClockSkew:         time.Minute,
				ReplayStore:       replayCache,
				TrustProxyHeaders: true,
				Now:               func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}
			telemetryAuth, err := NewIntrospectingAuthenticator(introspector, verifier, WithDPoPVerifier(proxyDPoP))
			if err != nil {
				t.Fatal(err)
			}

			mux := http.NewServeMux()
			okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				p, ok := PrincipalFromContext(r.Context())
				if !ok || p.ConfirmationJKT != jkt {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusOK)
			})
			mux.Handle("POST /v1/control/pools", RequireAuthentication(controlAuth, okHandler))
			mux.Handle("GET /v1/control/pools", RequireAuthentication(controlAuth, okHandler))
			mux.Handle("POST /v1/node/{sysId}/heartbeat", RequireAuthentication(nodeAuth, okHandler))
			mux.Handle("GET /v1/telemetry/events", RequireAuthentication(telemetryAuth, okHandler))

			apiSrv := httptest.NewServer(mux)
			t.Cleanup(apiSrv.Close)
			client := agentClient(t)

			call := func(method, rawURL string) *http.Response {
				t.Helper()
				res, _, err := pkgauth.DoWithAuthRetry(context.Background(), ts, func(token string) (*http.Request, error) {
					req, err := http.NewRequestWithContext(context.Background(), method, rawURL, nil)
					if err != nil {
						return nil, err
					}
					req.Header.Set("Authorization", "Bearer "+token)
					return req, nil
				}, client.Do)
				if err != nil {
					t.Fatalf("DoWithAuthRetry(%s %s): %v", method, rawURL, err)
				}
				return res
			}

			// Control Plane (introspection active)
			res := call(http.MethodPost, apiSrv.URL+"/v1/control/pools")
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatalf("control POST status = %d; want 200", res.StatusCode)
			}

			// Control Plane read-only local JWT fallback while introspection is down
			introDown.Store(true)
			res = call(http.MethodGet, apiSrv.URL+"/v1/control/pools")
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatalf("control GET fallback status = %d; want 200", res.StatusCode)
			}
			introDown.Store(false)

			// Node Plane (local JWKS + path subject binding)
			res = call(http.MethodPost, apiSrv.URL+"/v1/node/sys_01JTEST/heartbeat")
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatalf("node POST status = %d; want 200", res.StatusCode)
			}

			// Telemetry Plane behind simulated reverse proxy
			res, _, err = pkgauth.DoWithAuthRetry(context.Background(), ts, func(token string) (*http.Request, error) {
				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://orchestra.chefgroep.online/v1/telemetry/events?limit=5", nil)
				if err != nil {
					return nil, err
				}
				req.Header.Set("Authorization", "Bearer "+token)
				return req, nil
			}, func(req *http.Request) (*http.Response, error) {
				// Simulate reverse proxy forwarding to local HTTP backend with X-Forwarded-*.
				fwdReq, err := http.NewRequestWithContext(req.Context(), req.Method, apiSrv.URL+req.URL.RequestURI(), nil)
				if err != nil {
					return nil, err
				}
				fwdReq.Header = req.Header.Clone()
				fwdReq.Header.Set("X-Forwarded-Proto", "https")
				fwdReq.Header.Set("X-Forwarded-Host", "orchestra.chefgroep.online")
				return client.Do(fwdReq)
			})
			if err != nil {
				t.Fatalf("telemetry proxied pkgauth.DoWithAuthRetry: %v", err)
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatalf("telemetry proxied GET status = %d; want 200", res.StatusCode)
			}
		})
	}
}

func TestMiddlewareRejectsMalformedAndUnsupportedCNFClaimsAcrossPlanes(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	verifier := newTestVerifier(t, newSource(t, jwks.URL))
	dpopV, _ := NewDPoPVerifier(DPoPVerifierConfig{ClockSkew: time.Minute, Now: func() time.Time { return testNow }})

	var introCNF string
	var introDown atomic.Bool
	introSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if introDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active":true,"sub":"sys_01JTEST","scope":"control:read","aud":["` + testAudience + `"],"cnf":` + introCNF + `}`))
	}))
	t.Cleanup(introSrv.Close)
	introspector, _ := NewIntrospector(IntrospectorConfig{
		URL: introSrv.URL, Client: agentClient(t), Timeout: 2 * time.Second, MaxBodyBytes: 1 << 20,
		Audience: testAudience, Now: func() time.Time { return testNow },
	})
	controlAuth, _ := NewIntrospectingAuthenticator(introspector, verifier, WithDPoPVerifier(dpopV))
	telemetryAuth, _ := NewIntrospectingAuthenticator(introspector, verifier, WithDPoPVerifier(dpopV))
	nodeAuth, _ := NewNodeAuthenticator(verifier, PathValueSubject("sysId"))
	nodeAuth.DPoP = dpopV

	mux := http.NewServeMux()
	forbid := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("handler must not execute for malformed or unsupported cnf")
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("POST /v1/control/pools", RequireAuthentication(controlAuth, forbid))
	mux.Handle("GET /v1/control/pools", RequireAuthentication(controlAuth, forbid))
	mux.Handle("POST /v1/node/{sysId}/heartbeat", RequireAuthentication(nodeAuth, forbid))
	mux.Handle("GET /v1/telemetry/events", RequireAuthentication(telemetryAuth, forbid))

	for _, cnfRaw := range []string{`null`, `{}`, `{"x5t#S256":"abc"}`, `{"jkt":"abc","x5t#S256":"def"}`} {
		introCNF = cnfRaw
		payload := []byte(`{"sub":"sys_01JTEST","iss":"` + testIssuer + `","aud":["` + testAudience + `"],"iat":` +
			jsonNumber(testNow.Add(-time.Second).Unix()) + `,"exp":` + jsonNumber(testNow.Add(5*time.Minute).Unix()) + `,"cnf":` + cnfRaw + `}`)
		signed, err := jws.Sign(payload, jws.WithKey(jwa.EdDSA(), testSigner, jws.WithProtectedHeaders(protectedKID(t, testKID))))
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name, method, path string
			down               bool
		}{
			{"control-introspect", http.MethodPost, "/v1/control/pools", false},
			{"control-local-fallback", http.MethodGet, "/v1/control/pools", true},
			{"node-local-jwt", http.MethodPost, "/v1/node/sys_01JTEST/heartbeat", false},
			{"telemetry-introspect", http.MethodGet, "/v1/telemetry/events", false},
		} {
			introDown.Store(tc.down)
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+string(signed))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized || !slices.Contains(rec.Header().Values("WWW-Authenticate"), `Bearer error="invalid_token"`) {
				t.Fatalf("%s cnf=%s: status=%d hdr=%v; want 401 Bearer invalid_token", tc.name, cnfRaw, rec.Code, rec.Header().Values("WWW-Authenticate"))
			}
		}
	}
}
