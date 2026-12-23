package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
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
	// Timeout bounds one JWKS fetch call (Class-C policy, required > 0).
	Timeout time.Duration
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
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("auth: JWKS timeout must be positive (Class-C policy)")
	}
	if cfg.MaxDocumentBytes <= 0 || cfg.MaxKeys <= 0 {
		return nil, fmt.Errorf("auth: JWKS document and key limits must be positive (Class-C policy)")
	}
	src := cfg
	return &src, nil
}

// Fetch downloads, parses, and filters the JWKS document to asymmetric keys
// with allowlisted signing algorithms.
func (s *HTTPJWKSSource) Fetch(ctx context.Context) (jwk.Set, error) {
	ctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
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
	parsed, err := jwk.Parse(body, jwk.WithMaxKeys(s.MaxKeys))
	if err != nil {
		return nil, err
	}
	return filterAsymmetricKeys(parsed, defaultAllowedAlgorithms())
}

func isAsymmetricAllowedAlg(alg string) bool {
	switch alg {
	case jwa.EdDSA().String(),
		jwa.ES256().String(), jwa.ES384().String(), jwa.ES512().String(),
		jwa.RS256().String(), jwa.RS384().String(), jwa.RS512().String(),
		jwa.PS256().String(), jwa.PS384().String(), jwa.PS512().String():
		return true
	default:
		return false
	}
}

func defaultAllowedAlgorithms() map[string]struct{} {
	return map[string]struct{}{
		jwa.EdDSA().String(): {},
		jwa.ES256().String(): {},
		jwa.ES384().String(): {},
		jwa.ES512().String(): {},
		jwa.RS256().String(): {},
		jwa.RS384().String(): {},
		jwa.RS512().String(): {},
		jwa.PS256().String(): {},
		jwa.PS384().String(): {},
		jwa.PS512().String(): {},
	}
}

func filterAsymmetricKeys(raw jwk.Set, allowed map[string]struct{}) (jwk.Set, error) {
	if raw == nil {
		return nil, fmt.Errorf("auth: JWKS source returned nil key set")
	}
	filtered := jwk.NewSet()
	for _, key := range raw.All() {
		if jwk.IsUnsupportedKey(key) {
			continue
		}
		if key.KeyType() == jwa.OctetSeq() {
			continue
		}
		if _, isSym := key.(jwk.SymmetricKey); isSym {
			continue
		}
		if alg, hasAlg := key.Algorithm(); hasAlg {
			if _, ok := allowed[alg.String()]; !ok {
				continue
			}
		}
		if err := filtered.AddKey(key); err != nil {
			return nil, err
		}
	}
	return filtered, nil
}

// VerifierConfig carries every tunable the verifier needs; thresholds are
// Class-C data injected by the caller, never defaulted in code.
type VerifierConfig struct {
	// Audience is the required primary aud value for tokens on this plane (Class-B/C config).
	Audience string
	// CompatibilityAudiences lists optional legacy aud values accepted alongside
	// Audience during rolling migrations. Empty entries and wildcards are rejected.
	CompatibilityAudiences []string
	// Issuer is the required iss value (Class-B CHEF_BOOTSTRAP_OIDC_ISSUER, required).
	Issuer string
	// MaxTokenTTL bounds exp-iat (Class-C PlatformPolicy node_jwt_max_ttl_sec).
	MaxTokenTTL time.Duration
	// KeyRefresh is the maximum age of the cached key set before it is
	// refetched proactively. Zero disables age-based caching while
	// MinRefreshInterval still bounds refresh frequency.
	KeyRefresh time.Duration
	// MinRefreshInterval is the minimum cooldown between consecutive JWKS
	// fetch attempts across unknown-kid bursts and outage retries (Class-C
	// policy, required > 0).
	MinRefreshInterval time.Duration
	// AllowedAlgorithms optionally narrows the accepted asymmetric JWS
	// signing algorithms. Empty allows all standard asymmetric algorithms
	// (EdDSA, ES256/384/512, RS256/384/512, PS256/384/512). Symmetric
	// algorithms (HS256/384/512) and alg:none are always rejected.
	AllowedAlgorithms []jwa.SignatureAlgorithm
	// Now returns the current time; nil uses the system clock. Injected so
	// tests can pin verification time.
	Now func() time.Time
}

type jwksRefreshCall struct {
	done chan struct{}
	set  jwk.Set
	err  error
}

// Verifier verifies locally-issued JWTs against a remote JWKS document. It is
// safe for concurrent use.
type Verifier struct {
	cfg              VerifierConfig
	source           KeySetSource
	allowedAlg       map[string]struct{}
	allowedAudiences []string
	revocations      *SubjectRevocationList

	mu                 sync.RWMutex
	keys               jwk.Set
	fetchedAt          time.Time
	lastRefreshAttempt time.Time
	inflight           *jwksRefreshCall
}

// NewVerifier validates the verifier configuration.
func NewVerifier(source KeySetSource, cfg VerifierConfig) (*Verifier, error) {
	if source == nil {
		return nil, fmt.Errorf("auth: key set source is required")
	}
	allowedAudiences, err := normalizeAllowedAudiences(cfg.Audience, cfg.CompatibilityAudiences, true)
	if err != nil {
		return nil, err
	}
	if cfg.Issuer == "" {
		return nil, fmt.Errorf("auth: issuer is required")
	}
	if cfg.MaxTokenTTL <= 0 {
		return nil, fmt.Errorf("auth: token TTL bound must be positive (Class-C policy)")
	}
	if cfg.MinRefreshInterval <= 0 {
		return nil, fmt.Errorf("auth: JWKS refresh cooldown must be positive (Class-C policy)")
	}
	var allowed map[string]struct{}
	if len(cfg.AllowedAlgorithms) == 0 {
		allowed = defaultAllowedAlgorithms()
	} else {
		allowed = make(map[string]struct{}, len(cfg.AllowedAlgorithms))
		for _, alg := range cfg.AllowedAlgorithms {
			name := alg.String()
			if alg.IsSymmetric() || !isAsymmetricAllowedAlg(name) {
				return nil, fmt.Errorf("auth: disallowed JWS algorithm %q", name)
			}
			allowed[name] = struct{}{}
		}
	}
	cfg.AllowedAlgorithms = slices.Clone(cfg.AllowedAlgorithms)
	cfg.CompatibilityAudiences = slices.Clone(cfg.CompatibilityAudiences)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Verifier{
		cfg:              cfg,
		source:           source,
		allowedAlg:       allowed,
		allowedAudiences: allowedAudiences,
		revocations:      NewSubjectRevocationList(cfg.MaxTokenTTL, cfg.Now),
	}, nil
}

// Revocations returns the Verifier's subject revocation list for wiring
// identity lifecycle webhook receivers.
func (v *Verifier) Revocations() *SubjectRevocationList {
	return v.revocations
}

// RevokeSubject immediately rejects offline JWTs for sub issued at or before now.
func (v *Verifier) RevokeSubject(sub string) {
	v.revocations.Revoke(sub)
}

// SuspendSubject immediately rejects all offline JWTs for sub until ResumeSubject is called.
func (v *Verifier) SuspendSubject(sub string) {
	v.revocations.Suspend(sub)
}

// ResumeSubject lifts a subject suspension while continuing to reject pre-suspension tokens.
func (v *Verifier) ResumeSubject(sub string) {
	v.revocations.Resume(sub)
}

func (v *Verifier) isAllowedAlg(alg string) bool {
	_, ok := v.allowedAlg[alg]
	return ok
}

// keySet returns a usable verification set: a fresh-enough cached set, a stale
// set while the outage cooldown is active, or a coalesced refetch performed
// outside the mutex. On cold start with no cached keys, fetch failure fails
// closed with ErrJWKSUnavailable.
func (v *Verifier) keySet(ctx context.Context) (jwk.Set, error) {
	now := v.cfg.Now()
	v.mu.RLock()
	keys := v.keys
	fetchedAt := v.fetchedAt
	lastAttempt := v.lastRefreshAttempt
	v.mu.RUnlock()

	if keys != nil {
		if v.cfg.KeyRefresh > 0 && now.Sub(fetchedAt) < v.cfg.KeyRefresh {
			return keys, nil
		}
		if !lastAttempt.IsZero() && now.Sub(lastAttempt) < v.cfg.MinRefreshInterval {
			return keys, nil
		}
	}
	return v.refresh(ctx, "")
}

// refresh coalesces concurrent JWKS fetches outside v.mu and enforces
// MinRefreshInterval across both unknown-kid bursts and outage retries.
func (v *Verifier) refresh(ctx context.Context, needKID string) (jwk.Set, error) {
	v.mu.Lock()
	now := v.cfg.Now()

	if needKID != "" {
		if v.keys != nil {
			if _, found := v.keys.LookupKeyID(needKID); found {
				keys := v.keys
				v.mu.Unlock()
				return keys, nil
			}
		}
	} else if v.keys != nil && v.cfg.KeyRefresh > 0 && now.Sub(v.fetchedAt) < v.cfg.KeyRefresh {
		keys := v.keys
		v.mu.Unlock()
		return keys, nil
	}

	if call := v.inflight; call != nil {
		v.mu.Unlock()
		return v.waitRefresh(ctx, call)
	}

	if !v.lastRefreshAttempt.IsZero() && now.Sub(v.lastRefreshAttempt) < v.cfg.MinRefreshInterval {
		keys := v.keys
		v.mu.Unlock()
		if keys != nil {
			return keys, nil
		}
		return nil, fmt.Errorf("%w: refresh cooldown active", ErrJWKSUnavailable)
	}

	call := &jwksRefreshCall{done: make(chan struct{})}
	v.inflight = call
	v.lastRefreshAttempt = now
	v.mu.Unlock()

	return v.runRefresh(ctx, call)
}

func (v *Verifier) runRefresh(ctx context.Context, call *jwksRefreshCall) (jwk.Set, error) {
	completed := false
	defer func() {
		if completed {
			return
		}
		v.mu.Lock()
		v.lastRefreshAttempt = v.cfg.Now()
		v.inflight = nil
		call.err = fmt.Errorf("%w: JWKS fetch aborted", ErrJWKSUnavailable)
		v.mu.Unlock()
		close(call.done)
	}()

	rawSet, err := v.source.Fetch(ctx)
	var filtered jwk.Set
	if err == nil {
		filtered, err = filterAsymmetricKeys(rawSet, v.allowedAlg)
	}

	finishedAt := v.cfg.Now()
	v.mu.Lock()
	v.lastRefreshAttempt = finishedAt
	if err == nil {
		v.keys = filtered
		v.fetchedAt = finishedAt
		call.set = filtered
	} else {
		call.err = fmt.Errorf("%w: %w", ErrJWKSUnavailable, err)
	}
	v.inflight = nil
	stale := v.keys
	completed = true
	v.mu.Unlock()
	close(call.done)

	if err != nil {
		if stale != nil {
			return stale, nil
		}
		return nil, call.err
	}
	return filtered, nil
}

func (v *Verifier) waitRefresh(ctx context.Context, call *jwksRefreshCall) (jwk.Set, error) {
	select {
	case <-call.done:
		if call.err != nil {
			v.mu.RLock()
			stale := v.keys
			v.mu.RUnlock()
			if stale != nil {
				return stale, nil
			}
			return nil, call.err
		}
		return call.set, nil
	case <-ctx.Done():
		v.mu.RLock()
		stale := v.keys
		v.mu.RUnlock()
		if stale != nil {
			return stale, nil
		}
		return nil, fmt.Errorf("%w: %w", ErrJWKSUnavailable, ctx.Err())
	}
}

// peekProtectedHeader extracts the JWS protected algorithm and key ID without
// trusting any token content. Multi-signature and headerless tokens are rejected.
func peekProtectedHeader(raw string) (jwa.SignatureAlgorithm, string, error) {
	msg, err := jws.ParseString(raw)
	if err != nil {
		return jwa.EmptySignatureAlgorithm(), "", err
	}
	sigs := msg.Signatures()
	if len(sigs) != 1 {
		return jwa.EmptySignatureAlgorithm(), "", fmt.Errorf("expected single JWS signature")
	}
	hdr := sigs[0].ProtectedHeaders()
	alg, hasAlg := hdr.Algorithm()
	if !hasAlg {
		return jwa.EmptySignatureAlgorithm(), "", fmt.Errorf("missing JWS alg header")
	}
	kid, _ := hdr.KeyID()
	return alg, kid, nil
}

// Verify cryptographically verifies raw, validates standard claims against the
// configured audience/issuer and injected clock, bounds exp-iat to the Class-C
// maximum, and — when expectedSubject is non-empty — enforces that the token
// subject equals it (plane-2 jwt.sub == path.sysId). All failures are typed
// auth errors; invalid, expired, symmetric or unsigned tokens are rejected.
func (v *Verifier) Verify(ctx context.Context, raw, expectedSubject string) (*Principal, error) {
	alg, kid, err := peekProtectedHeader(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	if alg.IsSymmetric() || !v.isAllowedAlg(alg.String()) {
		return nil, fmt.Errorf("%w: disallowed JWS algorithm %q", ErrToken, alg.String())
	}
	set, err := v.keySet(ctx)
	if err != nil {
		return nil, err
	}
	if kid != "" {
		if _, found := set.LookupKeyID(kid); !found {
			if refreshed, ferr := v.refresh(ctx, kid); ferr == nil {
				set = refreshed
			}
		}
	}
	tok, err := jwt.ParseString(raw,
		jwt.WithKeySet(set),
		jwt.WithValidate(true),
		jwt.WithClock(jwt.ClockFunc(v.cfg.Now)),
		jwt.WithIssuer(v.cfg.Issuer),
	)
	if err != nil {
		var expired jwt.TokenExpiredError
		if errors.As(err, &expired) {
			return nil, fmt.Errorf("%w", ErrTokenExpired)
		}
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	aud, err := v.checkAudience(tok)
	if err != nil {
		return nil, err
	}
	exp, iat, err := v.checkLifetime(tok)
	if err != nil {
		return nil, err
	}
	sub, err := v.checkSubject(tok, expectedSubject)
	if err != nil {
		return nil, err
	}
	if v.revocations != nil && v.revocations.IsRevoked(sub, iat) {
		return nil, fmt.Errorf("%w: subject revoked", ErrTokenInactive)
	}
	return &Principal{
		Subject:   sub,
		Audience:  aud,
		Scopes:    tokenScopes(tok),
		Method:    MethodLocalJWT,
		ExpiresAt: exp,
	}, nil
}

// checkAudience enforces that at least one token aud claim matches the primary
// audience or a configured compatibility audience.
func (v *Verifier) checkAudience(tok jwt.Token) ([]string, error) {
	aud, hasAud := tok.Audience()
	if !hasAud || len(aud) == 0 || !hasAllowedAudience(aud, v.allowedAudiences) {
		return nil, fmt.Errorf("%w: audience mismatch", ErrToken)
	}
	return aud, nil
}

// checkLifetime enforces the required exp/iat claims, a non-future iat and the
// configured maximum token TTL.
func (v *Verifier) checkLifetime(tok jwt.Token) (time.Time, time.Time, error) {
	exp, hasExp := tok.Expiration()
	iat, hasIat := tok.IssuedAt()
	if !hasExp || !hasIat {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: exp and iat claims are required", ErrToken)
	}
	if iat.After(v.cfg.Now()) {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: iat claim is in the future", ErrToken)
	}
	if ttl := exp.Sub(iat); ttl <= 0 || ttl > v.cfg.MaxTokenTTL {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: %s exceeds %s", ErrTokenTTLExceeded, ttl, v.cfg.MaxTokenTTL)
	}
	return exp, iat, nil
}

// checkSubject enforces the required sub claim and the caller's expectation.
func (v *Verifier) checkSubject(tok jwt.Token, expectedSubject string) (string, error) {
	sub, hasSub := tok.Subject()
	if !hasSub || sub == "" {
		return "", fmt.Errorf("%w: sub claim is required", ErrToken)
	}
	if expectedSubject != "" && sub != expectedSubject {
		return "", fmt.Errorf("%w: path %q", ErrSubjectMismatch, expectedSubject)
	}
	return sub, nil
}

// tokenScopes reads a space-delimited or JSON-array "scope" claim when present.
func tokenScopes(tok jwt.Token) []string {
	raw, ok := tok.Field("scope")
	if !ok {
		return nil
	}
	switch scope := raw.(type) {
	case string:
		return strings.Fields(scope)
	case []string:
		return slices.Clone(scope)
	case []any:
		out := make([]string, 0, len(scope))
		for _, item := range scope {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
