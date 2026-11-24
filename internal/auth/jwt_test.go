package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

const (
	testKID      = "test-key-1"
	testAudience = "plane-node-test"
	testIssuer   = "chef-test-issuer"
	testMaxTTL   = 10 * time.Minute
)

var (
	testNow    = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	testSigner ed25519.PrivateKey
	testPublic ed25519.PublicKey
)

func init() {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		panic(err)
	}
	testPublic, testSigner = pub, priv
}

// jwksServer serves a JWKS document over HTTP, counts fetches, and asserts
// the mandatory User-Agent on every request.
type jwksServer struct {
	*httptest.Server
	fetches *atomic.Int32
	set     atomic.Value // jwk.Set
}

func newJWKS(t *testing.T, set jwk.Set) *jwksServer {
	t.Helper()
	s := &jwksServer{fetches: &atomic.Int32{}}
	s.set.Store(set)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != "chefgroep-exec-auth/test" {
			t.Errorf("JWKS User-Agent = %q; want chefgroep-exec-auth/test", got)
		}
		s.fetches.Add(1)
		current := s.set.Load().(jwk.Set)
		if current == nil || current.Len() == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		data, err := json.Marshal(current)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	}))
	t.Cleanup(s.Server.Close)
	return s
}

func protectedKID(t *testing.T, kid string) jws.Headers {
	t.Helper()
	h := jws.NewHeaders()
	if err := h.Set("kid", kid); err != nil {
		t.Fatal(err)
	}
	return h
}

func makeSet(t *testing.T, key any, alg jwa.SignatureAlgorithm, kid string) jwk.Set {
	t.Helper()
	jwkKey, err := jwk.Import[jwk.Key](key)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, kid); err != nil {
		t.Fatal(err)
	}
	// jwx v4 requires the JWK alg field for verification.
	if err := jwkKey.Set(jwk.AlgorithmKey, alg); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}
	return set
}

func agentClient(t *testing.T) *http.Client {
	t.Helper()
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func newSource(t *testing.T, url string) *HTTPJWKSSource {
	t.Helper()
	src, err := NewHTTPJWKSSource(HTTPJWKSSource{
		URL:              url,
		Client:           agentClient(t),
		MaxDocumentBytes: 1 << 20,
		MaxKeys:          16,
	})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func newTestVerifier(t *testing.T, src KeySetSource) *Verifier {
	t.Helper()
	v, err := NewVerifier(src, VerifierConfig{
		Audience:    testAudience,
		Issuer:      testIssuer,
		MaxTokenTTL: testMaxTTL,
		KeyRefresh:  time.Hour,
		Now:         func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type claimSet struct {
	sub, iss string
	aud      []string
	iat, exp time.Time
	kid      string
	scope    string
}

func signToken(t *testing.T, c claimSet) string {
	t.Helper()
	b := jwt.NewBuilder()
	if c.sub != "" {
		b = b.Subject(c.sub)
	}
	if c.iss != "" {
		b = b.Issuer(c.iss)
	}
	if len(c.aud) != 0 {
		b = b.Audience(c.aud)
	}
	if !c.iat.IsZero() {
		b = b.IssuedAt(c.iat)
	}
	if !c.exp.IsZero() {
		b = b.Expiration(c.exp)
	}
	if c.scope != "" {
		b = b.Claim("scope", c.scope)
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	kid := c.kid
	if kid == "" {
		kid = testKID
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), testSigner, jws.WithProtectedHeaders(protectedKID(t, kid))))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

func validClaims() claimSet {
	return claimSet{
		sub: "sys_01JTEST",
		iss: testIssuer,
		aud: []string{testAudience},
		iat: testNow.Add(-time.Minute),
		exp: testNow.Add(5 * time.Minute),
	}
}

func TestVerifyValidToken(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, srv.URL))
	p, err := v.Verify(t.Context(), signToken(t, validClaims()), "sys_01JTEST")
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "sys_01JTEST" || p.Method != MethodLocalJWT {
		t.Errorf("principal = %+v", p)
	}
	if len(p.Audience) != 1 || p.Audience[0] != testAudience {
		t.Errorf("audience = %v", p.Audience)
	}
	if !p.ExpiresAt.Equal(testNow.Add(5 * time.Minute)) {
		t.Errorf("expires = %v", p.ExpiresAt)
	}
	if got := srv.fetches.Load(); got != 1 {
		t.Errorf("JWKS fetches = %d; want 1", got)
	}
}

func TestVerifySubjectBinding(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, srv.URL))
	raw := signToken(t, validClaims())
	if _, err := v.Verify(t.Context(), raw, "sys_OTHER"); !errors.Is(err, ErrSubjectMismatch) {
		t.Fatalf("sub mismatch err = %v; want ErrSubjectMismatch", err)
	}
	if StatusCode(ErrSubjectMismatch) != http.StatusForbidden {
		t.Error("subject mismatch must map to 403")
	}
}

func TestVerifyRejections(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, srv.URL))
	cases := map[string]struct {
		mutate func(*claimSet)
		want   error
	}{
		"expired":        {func(c *claimSet) { c.iat = testNow.Add(-2 * time.Minute); c.exp = testNow.Add(-time.Minute) }, ErrTokenExpired},
		"ttl too long":   {func(c *claimSet) { c.exp = c.iat.Add(testMaxTTL + time.Second) }, ErrTokenTTLExceeded},
		"wrong audience": {func(c *claimSet) { c.aud = []string{"other-aud"} }, ErrToken},
		"wrong issuer":   {func(c *claimSet) { c.iss = "evil" }, ErrToken},
		"missing iat":    {func(c *claimSet) { c.iat = time.Time{} }, ErrToken},
		"missing exp":    {func(c *claimSet) { c.exp = time.Time{} }, ErrToken},
		"missing sub":    {func(c *claimSet) { c.sub = "" }, ErrToken},
		"negative ttl":   {func(c *claimSet) { c.exp = c.iat.Add(-time.Second) }, ErrTokenExpired},
	}
	for name, tc := range cases {
		c := validClaims()
		tc.mutate(&c)
		if _, err := v.Verify(t.Context(), signToken(t, c), c.sub); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v; want %v", name, err, tc.want)
		}
	}
}

func TestVerifyAlgNoneAndGarbage(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, srv.URL))
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"sys_01JTEST","aud":["` + testAudience + `"],"iss":"` + testIssuer + `"}`))
	if _, err := v.Verify(t.Context(), header+"."+payload+".", ""); err == nil {
		t.Error("alg=none token accepted")
	}
	if _, err := v.Verify(t.Context(), "not.a.jwt", ""); err == nil {
		t.Error("garbage token accepted")
	}
	if _, err := v.Verify(t.Context(), "", ""); err == nil {
		t.Error("empty token accepted")
	}
}

func TestVerifyUnknownKIDRefetch(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), "rotated-out"))
	v := newTestVerifier(t, newSource(t, srv.URL))
	raw := signToken(t, validClaims())
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err == nil {
		t.Fatal("verification succeeded against wrong key set")
	}
	// Rotate the published set to include our kid; next verify must refetch.
	srv.set.Store(makeSet(t, testPublic, jwa.EdDSA(), testKID))
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatalf("Verify after rotation: %v", err)
	}
	if got := srv.fetches.Load(); got != 3 {
		t.Errorf("fetches = %d; want 3 (initial + refetch + cached)", got)
	}
}

func TestVerifyJWKSUnavailable(t *testing.T) {
	v := newTestVerifier(t, KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) {
		return nil, errors.New("dial refused")
	}))
	_, err := v.Verify(t.Context(), signToken(t, validClaims()), "sys_01JTEST")
	if !errors.Is(err, ErrJWKSUnavailable) {
		t.Fatalf("err = %v; want ErrJWKSUnavailable", err)
	}
	if StatusCode(err) != http.StatusServiceUnavailable {
		t.Error("JWKS outage must map to 503")
	}
}

func TestVerifyStaleSetOnOutage(t *testing.T) {
	var calls atomic.Int32
	good := makeSet(t, testPublic, jwa.EdDSA(), testKID)
	src := KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) {
		if calls.Add(1) == 1 {
			return good, nil
		}
		return nil, errors.New("outage")
	})
	v, err := NewVerifier(src, VerifierConfig{
		Audience: testAudience, Issuer: testIssuer, MaxTokenTTL: testMaxTTL,
		KeyRefresh: 0, Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := signToken(t, validClaims())
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatal(err)
	}
	// Second verify refetches, fails, but must reuse the stale set.
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatalf("stale-set fallback failed: %v", err)
	}
}

func TestVerifyRSAAndScope(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	srv := newJWKS(t, makeSet(t, rsaKey.Public(), jwa.RS256(), "rsa-kid"))
	v := newTestVerifier(t, newSource(t, srv.URL))
	tok, err := jwt.NewBuilder().
		Subject("sys_RSA").Issuer(testIssuer).Audience([]string{testAudience}).
		IssuedAt(testNow).Expiration(testNow.Add(time.Minute)).
		Claim("scope", "read write").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.RS256(), rsaKey, jws.WithProtectedHeaders(protectedKID(t, "rsa-kid"))))
	if err != nil {
		t.Fatal(err)
	}
	p, err := v.Verify(t.Context(), string(signed), "sys_RSA")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Scopes) != 2 || p.Scopes[0] != "read" || p.Scopes[1] != "write" {
		t.Errorf("scopes = %v", p.Scopes)
	}
}

func TestNewVerifierValidation(t *testing.T) {
	src := KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) { return jwk.NewSet(), nil })
	if _, err := NewVerifier(nil, VerifierConfig{Audience: "a", MaxTokenTTL: time.Minute}); err == nil {
		t.Error("nil source accepted")
	}
	if _, err := NewVerifier(src, VerifierConfig{MaxTokenTTL: time.Minute}); err == nil {
		t.Error("empty audience accepted")
	}
	if _, err := NewVerifier(src, VerifierConfig{Audience: "a"}); err == nil {
		t.Error("zero MaxTokenTTL accepted")
	}
}

func TestNewHTTPJWKSSourceValidation(t *testing.T) {
	base := HTTPJWKSSource{URL: "https://x", Client: agentClient(t), MaxDocumentBytes: 1, MaxKeys: 1}
	if _, err := NewHTTPJWKSSource(base); err != nil {
		t.Fatal(err)
	}
	bad := base
	bad.URL = ""
	if _, err := NewHTTPJWKSSource(bad); err == nil {
		t.Error("empty URL accepted")
	}
	bad = base
	bad.Client = nil
	if _, err := NewHTTPJWKSSource(bad); err == nil {
		t.Error("nil client accepted")
	}
	bad = base
	bad.MaxDocumentBytes = 0
	if _, err := NewHTTPJWKSSource(bad); err == nil {
		t.Error("zero MaxDocumentBytes accepted")
	}
	bad = base
	bad.MaxKeys = 0
	if _, err := NewHTTPJWKSSource(bad); err == nil {
		t.Error("zero MaxKeys accepted")
	}
}

func TestHTTPJWKSSourceErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	src := newSource(t, srv.URL)
	if _, err := src.Fetch(t.Context()); err == nil {
		t.Error("non-200 JWKS accepted")
	}
}
