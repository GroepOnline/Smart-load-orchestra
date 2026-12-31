package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func generateTestES256Key(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func generateTestEd25519Key(t *testing.T) (ed25519.PrivateKey, []byte) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func TestIntrospectorPrivateKeyJWTES256AndEdDSA(t *testing.T) {
	t.Parallel()
	esKey, esPEM := generateTestES256Key(t)
	edKey, edPEM := generateTestEd25519Key(t)
	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name     string
		pemBytes []byte
		pubKey   crypto.PublicKey
		wantAlg  jwa.SignatureAlgorithm
		kid      string
		aud      string
	}{
		{
			name:     "ES256_default_aud",
			pemBytes: esPEM,
			pubKey:   &esKey.PublicKey,
			wantAlg:  jwa.ES256(),
			kid:      "kid-es256-1",
		},
		{
			name:     "EdDSA_explicit_aud",
			pemBytes: edPEM,
			pubKey:   edKey.Public(),
			wantAlg:  jwa.EdDSA(),
			kid:      "kid-eddsa-1",
			aud:      "https://auth.example",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			seenJTIs := map[string]bool{}
			var srvURL string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" {
					t.Errorf("unexpected Authorization header %q", r.Header.Get("Authorization"))
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read body: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				form, err := url.ParseQuery(string(body))
				if err != nil {
					t.Errorf("parse form: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if form.Get("client_secret") != "" {
					t.Errorf("unexpected client_secret in form")
				}
				if form.Get("client_id") != "orchestra-control" {
					t.Errorf("client_id = %q, want orchestra-control", form.Get("client_id"))
				}
				if form.Get("client_assertion_type") != pkgauth.JWTBearerAssertionType {
					t.Errorf("client_assertion_type = %q", form.Get("client_assertion_type"))
				}
				rawAssertion := form.Get("client_assertion")
				msg, err := jws.Parse([]byte(rawAssertion))
				if err != nil {
					t.Errorf("parse jws: %v", err)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				hdr := msg.Signatures()[0].ProtectedHeaders()
				typ, _ := hdr.Type()
				kid, _ := hdr.KeyID()
				alg, _ := hdr.Algorithm()
				if typ != "JWT" || kid != tc.kid || alg != tc.wantAlg {
					t.Errorf("unexpected JWS headers typ=%q kid=%q alg=%v", typ, kid, alg)
				}
				parsed, err := jwt.Parse(
					[]byte(rawAssertion),
					jwt.WithKey(tc.wantAlg, tc.pubKey),
					jwt.WithClock(jwt.ClockFunc(func() time.Time { return fixedNow })),
				)
				if err != nil {
					t.Errorf("verify assertion JWT: %v", err)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				iss, _ := parsed.Issuer()
				sub, _ := parsed.Subject()
				jti, _ := parsed.JwtID()
				auds, _ := parsed.Audience()
				iat, _ := parsed.IssuedAt()
				exp, _ := parsed.Expiration()
				wantAud := tc.aud
				if wantAud == "" {
					wantAud = srvURL + "/oauth/introspect"
				}
				if iss != "orchestra-control" || sub != "orchestra-control" {
					t.Errorf("iss=%q sub=%q, want orchestra-control", iss, sub)
				}
				if len(auds) != 1 || auds[0] != wantAud {
					t.Errorf("aud=%v, want [%q]", auds, wantAud)
				}
				if exp.Sub(iat) != 60*time.Second {
					t.Errorf("ttl=%v, want 60s", exp.Sub(iat))
				}
				if jti == "" || seenJTIs[jti] {
					t.Errorf("jti missing or reused: %q", jti)
				}
				seenJTIs[jti] = true
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"active":true,"sub":"user-1","scope":"jobs:write","exp":1893456000}`))
			}))
			t.Cleanup(srv.Close)
			srvURL = srv.URL

			intro, err := NewIntrospector(IntrospectorConfig{
				URL:               srv.URL + "/oauth/introspect",
				Client:            srv.Client(),
				Timeout:           2 * time.Second,
				MaxBodyBytes:      1 << 20,
				ClientID:          "orchestra-control",
				AuthMethod:        IntrospectAuthMethodPrivateKeyJWT,
				PrivateKeyPEM:     tc.pemBytes,
				KeyID:             tc.kid,
				AssertionAudience: tc.aud,
				Now:               func() time.Time { return fixedNow },
			})
			if err != nil {
				t.Fatalf("NewIntrospector: %v", err)
			}
			for range 2 {
				p, err := intro.Introspect(context.Background(), "opaque-tok-1")
				if err != nil || p.Subject != "user-1" {
					t.Fatalf("Introspect failed: p=%+v err=%v", p, err)
				}
			}
		})
	}
}

func TestIntrospectorPrivateKeyJWTValidationAndRedaction(t *testing.T) {
	t.Parallel()
	_, esPEM := generateTestES256Key(t)

	badConfigs := []struct {
		name   string
		mutate func(*IntrospectorConfig)
	}{
		{name: "missing_kid", mutate: func(c *IntrospectorConfig) { c.KeyID = "" }},
		{name: "kid_too_long", mutate: func(c *IntrospectorConfig) { c.KeyID = strings.Repeat("a", 129) }},
		{name: "mixed_client_secret", mutate: func(c *IntrospectorConfig) { c.ClientSecret = "secret" }},
		{name: "mixed_auth_header", mutate: func(c *IntrospectorConfig) { c.Headers = http.Header{"Authorization": {"Bearer x"}} }},
		{name: "legacy_v1_introspect", mutate: func(c *IntrospectorConfig) { c.URL = "https://auth.example/v1/introspect" }},
		{name: "ttl_exceeds_300s", mutate: func(c *IntrospectorConfig) { c.AssertionTTL = 301 * time.Second }},
		{name: "private_key_with_basic_method", mutate: func(c *IntrospectorConfig) {
			c.AuthMethod = IntrospectAuthMethodBasic
			c.ClientSecret = "secret"
		}},
		{name: "missing_signing_key", mutate: func(c *IntrospectorConfig) { c.PrivateKeyPEM = nil }},
	}

	for _, tc := range badConfigs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := IntrospectorConfig{
				URL:           "https://auth.example/oauth/introspect",
				Client:        http.DefaultClient,
				Timeout:       time.Second,
				MaxBodyBytes:  1 << 20,
				ClientID:      "orchestra-control",
				AuthMethod:    IntrospectAuthMethodPrivateKeyJWT,
				PrivateKeyPEM: esPEM,
				KeyID:         "kid-1",
			}
			tc.mutate(&cfg)
			if _, err := NewIntrospector(cfg); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// Verify generated client_assertion and PEM are redacted from transport errors.
	var capturedAssertion string
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:           "https://auth.example/oauth/introspect",
		Timeout:       time.Second,
		MaxBodyBytes:  1 << 20,
		ClientID:      "orchestra-control",
		AuthMethod:    IntrospectAuthMethodPrivateKeyJWT,
		PrivateKeyPEM: esPEM,
		KeyID:         "kid-1",
		Client: doerFunc(func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			form, _ := url.ParseQuery(string(body))
			capturedAssertion = form.Get("client_assertion")
			return nil, errors.New("dial failed with assertion=" + capturedAssertion + " pem=" + string(esPEM))
		}),
	})
	if err != nil {
		t.Fatalf("NewIntrospector: %v", err)
	}
	_, err = intro.Introspect(context.Background(), "opaque-tok")
	if err == nil {
		t.Fatal("expected error")
	}
	if capturedAssertion == "" {
		t.Fatal("expected assertion to be generated")
	}
	if strings.Contains(err.Error(), capturedAssertion) || strings.Contains(err.Error(), string(esPEM)) {
		t.Fatalf("sensitive assertion or PEM leaked in error: %v", err)
	}
}
