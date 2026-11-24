package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

// KeySetSource retrieves the current JWK verification set. Implementations
// must be safe for concurrent use.
type KeySetSource interface {
	Fetch(ctx context.Context) (jwk.Set, error)
}

// KeySetSourceFunc adapts a function to KeySetSource.
type KeySetSourceFunc func(ctx context.Context) (jwk.Set, error)

// Fetch implements KeySetSource.
func (f KeySetSourceFunc) Fetch(ctx context.Context) (jwk.Set, error) {
	return f(ctx)
}

// Doer is the outbound HTTP contract this package consumes; callers must pass
// a client from internal/httpclient.New so every request carries the
// mandatory User-Agent header.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// HTTPJWKSSource fetches a JWKS document over HTTP(S).
type HTTPJWKSSource struct {
	// URL is the JWKS document endpoint (Class-B bootstrap config).
	URL string
	// Client is the instrumented HTTP client.
	Client Doer
	// MaxDocumentBytes caps the JWKS response body (Class-C policy, required > 0).
	MaxDocumentBytes int64
	// MaxKeys caps the number of keys parsed from the document (Class-C policy, required > 0).
	MaxKeys int
}

// NewHTTPJWKSSource validates the source configuration.
func NewHTTPJWKSSource(cfg HTTPJWKSSource) (*HTTPJWKSSource, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: JWKS URL is required")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("auth: JWKS HTTP client is required")
	}
	if cfg.MaxDocumentBytes <= 0 || cfg.MaxKeys <= 0 {
		return nil, fmt.Errorf("auth: JWKS document and key limits must be positive (Class-C policy)")
	}
	src := cfg
	return &src, nil
}

// Fetch downloads and parses the JWKS document.
func (s *HTTPJWKSSource) Fetch(ctx context.Context) (jwk.Set, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
	if err != nil {
		return nil, err
	}
	res, err := s.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: JWKS endpoint answered %s", res.Status)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, s.MaxDocumentBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > s.MaxDocumentBytes {
		return nil, fmt.Errorf("auth: JWKS document exceeds configured byte limit")
	}
	return jwk.Parse(body, jwk.WithMaxKeys(s.MaxKeys))
}

// VerifierConfig carries every tunable the verifier needs; thresholds are
// Class-C data injected by the caller, never defaulted in code.
type VerifierConfig struct {
	// Audience is the required aud value for tokens on this plane (Class-B/C config).
	Audience string
	// Issuer, when non-empty, is the required iss value.
	Issuer string
	// MaxTokenTTL bounds exp-iat (Class-C PlatformPolicy node_jwt_max_ttl_sec).
	MaxTokenTTL time.Duration
	// KeyRefresh is the maximum age of the cached key set before it is
	// refetched proactively. Zero forces a fetch per verification.
	KeyRefresh time.Duration
	// Now returns the current time; nil uses the system clock. Injected so
	// tests can pin verification time.
	Now func() time.Time
}

// Verifier verifies locally-issued JWTs against a remote JWKS document. It is
// safe for concurrent use.
type Verifier struct {
	cfg       VerifierConfig
	source    KeySetSource
	mu        sync.Mutex
	keys      jwk.Set
	fetchedAt time.Time
}

// NewVerifier validates the verifier configuration.
func NewVerifier(source KeySetSource, cfg VerifierConfig) (*Verifier, error) {
	if source == nil {
		return nil, fmt.Errorf("auth: key set source is required")
	}
	if cfg.Audience == "" {
		return nil, fmt.Errorf("auth: audience is required")
	}
	if cfg.MaxTokenTTL <= 0 {
		return nil, fmt.Errorf("auth: token TTL bound must be positive (Class-C policy)")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Verifier{cfg: cfg, source: source}, nil
}

// keySet returns a usable verification set: a fresh-enough cached set, or a
// refetched one. On fetch failure a previously fetched (stale) set is still
// usable — signatures remain cryptographically verifiable — but with no keys
// at all verification fails closed.
func (v *Verifier) keySet(ctx context.Context) (jwk.Set, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.keys != nil && (v.cfg.KeyRefresh > 0 && v.cfg.Now().Sub(v.fetchedAt) < v.cfg.KeyRefresh) {
		return v.keys, nil
	}
	return v.refreshLocked(ctx)
}

func (v *Verifier) refreshLocked(ctx context.Context) (jwk.Set, error) {
	set, err := v.source.Fetch(ctx)
	if err != nil {
		if v.keys != nil {
			return v.keys, nil
		}
		return nil, fmt.Errorf("%w: %w", ErrJWKSUnavailable, err)
	}
	v.keys = set
	v.fetchedAt = v.cfg.Now()
	return set, nil
}

// peekKeyID extracts the signing key ID from the token's protected JWS header
// without trusting any token content.
func peekKeyID(raw string) (string, bool) {
	msg, err := jws.ParseString(raw)
	if err != nil {
		return "", false
	}
	sigs := msg.Signatures()
	if len(sigs) == 0 {
		return "", false
	}
	return sigs[0].ProtectedHeaders().KeyID()
}

// Verify cryptographically verifies raw, validates standard claims against the
// configured audience/issuer and injected clock, bounds exp-iat to the Class-C
// maximum, and — when expectedSubject is non-empty — enforces that the token
// subject equals it (plane-2 jwt.sub == path.sysId). All failures are typed
// auth errors; invalid, expired or unsigned tokens are rejected.
func (v *Verifier) Verify(ctx context.Context, raw, expectedSubject string) (*Principal, error) {
	set, err := v.keySet(ctx)
	if err != nil {
		return nil, err
	}
	if kid, ok := peekKeyID(raw); ok {
		if _, found := set.LookupKeyID(kid); !found {
			v.mu.Lock()
			if refreshed, ferr := v.refreshLocked(ctx); ferr == nil {
				set = refreshed
			}
			v.mu.Unlock()
		}
	}
	opts := []jwt.ParseOption{
		jwt.WithKeySet(set),
		jwt.WithValidate(true),
		jwt.WithClock(jwt.ClockFunc(v.cfg.Now)),
		jwt.WithAudience(v.cfg.Audience),
	}
	if v.cfg.Issuer != "" {
		opts = append(opts, jwt.WithIssuer(v.cfg.Issuer))
	}
	tok, err := jwt.ParseString(raw, opts...)
	if err != nil {
		var expired jwt.TokenExpiredError
		if errors.As(err, &expired) {
			return nil, fmt.Errorf("%w", ErrTokenExpired)
		}
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	exp, hasExp := tok.Expiration()
	iat, hasIat := tok.IssuedAt()
	if !hasExp || !hasIat {
		return nil, fmt.Errorf("%w: exp and iat claims are required", ErrToken)
	}
	if ttl := exp.Sub(iat); ttl <= 0 || ttl > v.cfg.MaxTokenTTL {
		return nil, fmt.Errorf("%w: %s exceeds %s", ErrTokenTTLExceeded, ttl, v.cfg.MaxTokenTTL)
	}
	sub, hasSub := tok.Subject()
	if !hasSub || sub == "" {
		return nil, fmt.Errorf("%w: sub claim is required", ErrToken)
	}
	if expectedSubject != "" && sub != expectedSubject {
		return nil, fmt.Errorf("%w: path %q", ErrSubjectMismatch, expectedSubject)
	}
	aud, _ := tok.Audience()
	return &Principal{
		Subject:   sub,
		Audience:  aud,
		Scopes:    tokenScopes(tok),
		Method:    MethodLocalJWT,
		ExpiresAt: exp,
	}, nil
}

// tokenScopes reads a space-delimited "scope" claim when present.
func tokenScopes(tok jwt.Token) []string {
	raw, ok := tok.Field("scope")
	if !ok {
		return nil
	}
	switch scope := raw.(type) {
	case string:
		return strings.Fields(scope)
	case []string:
		return scope
	default:
		return nil
	}
}
