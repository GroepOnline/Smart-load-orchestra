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
	"sync"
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
	t.Cleanup(s.Close)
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
		Timeout:          2 * time.Second,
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
		Audience:           testAudience,
		Issuer:             testIssuer,
		MaxTokenTTL:        testMaxTTL,
		KeyRefresh:         time.Hour,
		MinRefreshInterval: 30 * time.Second,
		Now:                func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type claimSet struct {
	sub, iss      string
	aud           []string
	iat, exp, nbf time.Time
	kid           string
	scope         any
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
	if !c.nbf.IsZero() {
		b = b.NotBefore(c.nbf)
	}
	if c.scope != nil {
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
		"future nbf":     {func(c *claimSet) { c.nbf = testNow.Add(time.Minute) }, ErrToken},
		"future iat":     {func(c *claimSet) { c.iat = testNow.Add(time.Minute); c.exp = testNow.Add(5 * time.Minute) }, ErrToken},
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

func TestVerifyUnknownKIDThrottlingAndRotation(t *testing.T) {
	var nowMu sync.Mutex
	now := testNow
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), "rotated-out"))
	v, err := NewVerifier(newSource(t, srv.URL), VerifierConfig{
		Audience:           testAudience,
		Issuer:             testIssuer,
		MaxTokenTTL:        testMaxTTL,
		KeyRefresh:         time.Hour,
		MinRefreshInterval: 30 * time.Second,
		Now:                clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Cold start with unknown kid triggers exactly 1 fetch (not 2) and fails verification.
	raw := signToken(t, validClaims())
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err == nil {
		t.Fatal("verification succeeded against wrong key set")
	}
	if got := srv.fetches.Load(); got != 1 {
		t.Fatalf("cold unknown-kid fetches = %d; want 1", got)
	}

	// Flood of distinct unknown kids within MinRefreshInterval triggers 0 additional fetches.
	advance(10 * time.Second)
	for i := range 20 {
		c := validClaims()
		c.kid = "attacker-kid-" + string(rune('a'+i))
		if _, err := v.Verify(t.Context(), signToken(t, c), "sys_01JTEST"); err == nil {
			t.Fatal("attacker unknown-kid token accepted")
		}
	}
	if got := srv.fetches.Load(); got != 1 {
		t.Fatalf("fetches during unknown-kid flood = %d; want 1", got)
	}

	// Rotate the published set and advance past cooldown; next verify refetches once and succeeds.
	srv.set.Store(makeSet(t, testPublic, jwa.EdDSA(), testKID))
	advance(25 * time.Second)
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatalf("Verify after rotation: %v", err)
	}
	if got := srv.fetches.Load(); got != 2 {
		t.Errorf("fetches = %d; want 2 (initial + single rotated refetch)", got)
	}
}

func TestVerifyConcurrentSingleflightAndNonBlockingHotPath(t *testing.T) {
	var nowMu sync.Mutex
	now := testNow
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	goodSet := makeSet(t, testPublic, jwa.EdDSA(), testKID)
	var fetches atomic.Int32
	fetchEntered := make(chan struct{})
	releaseFetch := make(chan struct{})
	var enterOnce sync.Once

	src := KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) {
		n := fetches.Add(1)
		if n == 1 {
			return goodSet, nil
		}
		enterOnce.Do(func() { close(fetchEntered) })
		select {
		case <-releaseFetch:
			return goodSet, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	v, err := NewVerifier(src, VerifierConfig{
		Audience:           testAudience,
		Issuer:             testIssuer,
		MaxTokenTTL:        testMaxTTL,
		KeyRefresh:         time.Hour,
		MinRefreshInterval: 30 * time.Second,
		Now:                clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	validTok := signToken(t, validClaims())
	if _, err := v.Verify(t.Context(), validTok, "sys_01JTEST"); err != nil {
		t.Fatalf("warm verify: %v", err)
	}
	advance(31 * time.Second)

	// Launch concurrent unknown-kid requests that trigger a singleflight fetch.
	const attackers = 16
	var wg sync.WaitGroup
	for i := range attackers {
		c := validClaims()
		c.kid = "flood-" + string(rune('A'+i))
		tok := signToken(t, c)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = v.Verify(t.Context(), tok, "sys_01JTEST")
		}()
	}

	// Wait until the single coalesced refresh is blocked inside Fetch.
	select {
	case <-fetchEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced JWKS fetch to start")
	}

	// While the attacker-triggered fetch is blocked, legitimate cached-kid
	// verifications MUST complete immediately without blocking on the fetch.
	hotDone := make(chan error, 4)
	for range 4 {
		go func() {
			_, err := v.Verify(t.Context(), validTok, "sys_01JTEST")
			hotDone <- err
		}()
	}
	for range 4 {
		select {
		case err := <-hotDone:
			if err != nil {
				t.Fatalf("hot-path verify failed while refresh in flight: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("legitimate verification blocked on in-flight JWKS refresh")
		}
	}

	close(releaseFetch)
	wg.Wait()

	if got := fetches.Load(); got != 2 {
		t.Errorf("total fetches = %d; want 2 (1 initial + 1 coalesced across %d concurrent unknown kids)", got, attackers)
	}
}

func TestVerifyRejectsHS256EvenWhenOctKeyInJWKS(t *testing.T) {
	secret := []byte("super-secret-symmetric-key-32-bytes!!")
	octKey, err := jwk.Import[jwk.Key](secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := octKey.Set(jwk.KeyIDKey, "sym-kid"); err != nil {
		t.Fatal(err)
	}
	if err := octKey.Set(jwk.AlgorithmKey, jwa.HS256()); err != nil {
		t.Fatal(err)
	}
	mixedSet := makeSet(t, testPublic, jwa.EdDSA(), testKID)
	if err := mixedSet.AddKey(octKey); err != nil {
		t.Fatal(err)
	}

	// HTTPJWKSSource.Fetch must strip the symmetric oct key while keeping EdDSA.
	srv := newJWKS(t, mixedSet)
	fetched, err := newSource(t, srv.URL).Fetch(t.Context())
	if err != nil {
		t.Fatalf("Fetch mixed JWKS: %v", err)
	}
	if _, found := fetched.LookupKeyID("sym-kid"); found {
		t.Fatal("HTTPJWKSSource.Fetch retained symmetric oct key")
	}
	if _, found := fetched.LookupKeyID(testKID); !found {
		t.Fatal("HTTPJWKSSource.Fetch dropped valid asymmetric key")
	}

	// Build a valid HS256 token signed with the exact secret injected into JWKS.
	tok, err := jwt.NewBuilder().
		Subject("sys_01JTEST").Issuer(testIssuer).Audience([]string{testAudience}).
		IssuedAt(testNow.Add(-time.Minute)).Expiration(testNow.Add(5 * time.Minute)).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	hsToken, err := jwt.Sign(tok, jwt.WithKey(jwa.HS256(), secret, jws.WithProtectedHeaders(protectedKID(t, "sym-kid"))))
	if err != nil {
		t.Fatal(err)
	}

	// Reject HS256 through HTTP source AND through a direct KeySetSourceFunc returning the oct key.
	for name, src := range map[string]KeySetSource{
		"http_source": newSource(t, srv.URL),
		"direct_oct":  KeySetSourceFunc(func(context.Context) (jwk.Set, error) { return mixedSet, nil }),
	} {
		v := newTestVerifier(t, src)
		if _, err := v.Verify(t.Context(), string(hsToken), "sys_01JTEST"); !errors.Is(err, ErrToken) {
			t.Errorf("%s: HS256 token err = %v; want ErrToken", name, err)
		}
		// Legitimate EdDSA token still passes against the same verifier.
		if _, err := v.Verify(t.Context(), signToken(t, validClaims()), "sys_01JTEST"); err != nil {
			t.Errorf("%s: valid EdDSA token rejected: %v", name, err)
		}
	}

	// Narrowing AllowedAlgorithms to EdDSA rejects RS256 even with a valid RSA key in JWKS.
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaSrv := newJWKS(t, makeSet(t, rsaKey.Public(), jwa.RS256(), "rsa-only"))
	edOnly, err := NewVerifier(newSource(t, rsaSrv.URL), VerifierConfig{
		Audience:           testAudience,
		Issuer:             testIssuer,
		MaxTokenTTL:        testMaxTTL,
		KeyRefresh:         time.Hour,
		MinRefreshInterval: 30 * time.Second,
		AllowedAlgorithms:  []jwa.SignatureAlgorithm{jwa.EdDSA()},
		Now:                func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	rsaSigned, err := jwt.Sign(tok, jwt.WithKey(jwa.RS256(), rsaKey, jws.WithProtectedHeaders(protectedKID(t, "rsa-only"))))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := edOnly.Verify(t.Context(), string(rsaSigned), "sys_01JTEST"); !errors.Is(err, ErrToken) {
		t.Errorf("disallowed RS256 err = %v; want ErrToken", err)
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

func TestVerifyStaleSetOnOutageBackoff(t *testing.T) {
	var nowMu sync.Mutex
	now := testNow
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	var calls atomic.Int32
	good := makeSet(t, testPublic, jwa.EdDSA(), testKID)
	src := KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) {
		if calls.Add(1) == 1 {
			return good, nil
		}
		return nil, errors.New("outage")
	})
	v, err := NewVerifier(src, VerifierConfig{
		Audience:           testAudience,
		Issuer:             testIssuer,
		MaxTokenTTL:        testMaxTTL,
		KeyRefresh:         time.Minute,
		MinRefreshInterval: 30 * time.Second,
		Now:                clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	c := validClaims()
	c.exp = testNow.Add(8 * time.Minute)
	raw := signToken(t, c)
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatal(err)
	}

	// Expire cache (past KeyRefresh) while JWKS is down: single probe fails and
	// reuses stale set; subsequent calls within MinRefreshInterval must NOT storm.
	advance(2 * time.Minute)
	for range 10 {
		if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
			t.Fatalf("stale-set fallback failed: %v", err)
		}
		advance(2 * time.Second)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("outage fetches during cooldown = %d; want 2 (1 initial + 1 probe)", got)
	}

	// Once MinRefreshInterval elapses since the failed probe, a single retry occurs.
	advance(15 * time.Second)
	if _, err := v.Verify(t.Context(), raw, "sys_01JTEST"); err != nil {
		t.Fatalf("stale-set fallback after cooldown failed: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("outage fetches after cooldown = %d; want 3", got)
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

	// JSON-decoded []any scope array is also extracted cleanly.
	edSrv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	edV := newTestVerifier(t, newSource(t, edSrv.URL))
	c := validClaims()
	c.scope = []any{"ci", "deploy"}
	p2, err := edV.Verify(t.Context(), signToken(t, c), "sys_01JTEST")
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Scopes) != 2 || p2.Scopes[0] != "ci" || p2.Scopes[1] != "deploy" {
		t.Errorf("array scopes = %v", p2.Scopes)
	}
}

func TestNewVerifierValidation(t *testing.T) {
	src := KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) { return jwk.NewSet(), nil })
	valid := VerifierConfig{
		Audience:           "a",
		Issuer:             "iss",
		MaxTokenTTL:        time.Minute,
		MinRefreshInterval: time.Second,
	}
	if _, err := NewVerifier(nil, valid); err == nil {
		t.Error("nil source accepted")
	}
	bad := valid
	bad.Audience = ""
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("empty audience accepted")
	}
	bad = valid
	bad.Issuer = ""
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("empty issuer accepted")
	}
	bad = valid
	bad.MaxTokenTTL = 0
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("zero MaxTokenTTL accepted")
	}
	bad = valid
	bad.MinRefreshInterval = 0
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("zero MinRefreshInterval accepted")
	}
	bad = valid
	bad.AllowedAlgorithms = []jwa.SignatureAlgorithm{jwa.HS256()}
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("HS256 AllowedAlgorithms accepted")
	}
	bad = valid
	bad.Audience = "*"
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("wildcard audience accepted")
	}
	bad = valid
	bad.CompatibilityAudiences = []string{""}
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("empty compatibility audience accepted")
	}
	bad = valid
	bad.CompatibilityAudiences = []string{"*"}
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("wildcard compatibility audience accepted")
	}
	bad = valid
	bad.AllowedAlgorithms = []jwa.SignatureAlgorithm{jwa.NoSignature()}
	if _, err := NewVerifier(src, bad); err == nil {
		t.Error("alg=none AllowedAlgorithms accepted")
	}
}

func TestVerifierDualAudiences(t *testing.T) {
	srv := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	const canonicalAud = "https://orchestra.chefgroep.online"
	const legacyAud = "chefgroep-orchestrator"

	v, err := NewVerifier(newSource(t, srv.URL), VerifierConfig{
		Audience:               canonicalAud,
		CompatibilityAudiences: []string{legacyAud},
		Issuer:                 testIssuer,
		MaxTokenTTL:            10 * time.Minute,
		MinRefreshInterval:     time.Second,
		Now:                    func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	for _, aud := range []string{canonicalAud, legacyAud} {
		c := validClaims()
		c.aud = []string{aud}
		p, err := v.Verify(t.Context(), signToken(t, c), "sys_01JTEST")
		if err != nil {
			t.Fatalf("Verify(aud=%q) error = %v; want nil", aud, err)
		}
		if len(p.Audience) != 1 || p.Audience[0] != aud {
			t.Errorf("Verify(aud=%q) principal audience = %v", aud, p.Audience)
		}
	}

	for _, rejected := range [][]string{{"https://unrelated.chefgroep.online"}, nil} {
		c := validClaims()
		c.aud = rejected
		if _, err := v.Verify(t.Context(), signToken(t, c), "sys_01JTEST"); !errors.Is(err, ErrToken) {
			t.Fatalf("Verify(aud=%v) error = %v; want ErrToken", rejected, err)
		}
	}
}

func TestNewHTTPJWKSSourceValidation(t *testing.T) {
	base := HTTPJWKSSource{URL: "https://x", Client: agentClient(t), Timeout: time.Second, MaxDocumentBytes: 1, MaxKeys: 1}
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
	bad.Timeout = 0
	if _, err := NewHTTPJWKSSource(bad); err == nil {
		t.Error("zero Timeout accepted")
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

func TestHTTPJWKSSourceErrorsAndTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	src := newSource(t, srv.URL)
	if _, err := src.Fetch(t.Context()); err == nil {
		t.Error("non-200 JWKS accepted")
	}

	// Slow JWKS server must be bounded by HTTPJWKSSource.Timeout.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer slow.Close()
	timedSrc, err := NewHTTPJWKSSource(HTTPJWKSSource{
		URL:              slow.URL,
		Client:           agentClient(t),
		Timeout:          50 * time.Millisecond,
		MaxDocumentBytes: 1 << 20,
		MaxKeys:          16,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := timedSrc.Fetch(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow JWKS err = %v; want DeadlineExceeded", err)
	}
	v := newTestVerifier(t, timedSrc)
	if _, err := v.Verify(t.Context(), signToken(t, validClaims()), "sys_01JTEST"); !errors.Is(err, ErrJWKSUnavailable) {
		t.Fatalf("slow JWKS verify err = %v; want ErrJWKSUnavailable", err)
	}
}
