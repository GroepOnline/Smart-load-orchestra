package auth

import (
	"bytes"
	"context"
	"crypto"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const (
	// IntrospectAuthMethodBasic sends RFC 6749 §2.3.1 form-URL-escaped Basic auth.
	IntrospectAuthMethodBasic = "client_secret_basic"
	// IntrospectAuthMethodPost sends client_id and client_secret in the form body.
	IntrospectAuthMethodPost = "client_secret_post"
	// IntrospectAuthMethodPrivateKeyJWT sends an ES256 or EdDSA RFC 7523 client assertion.
	IntrospectAuthMethodPrivateKeyJWT = "private_key_jwt"
)

// IntrospectorConfig carries the Class-B introspection settings plus the
// Class-C limits the caller injects; no threshold is defaulted in code.
type IntrospectorConfig struct {
	// URL is the introspection endpoint (Class-B CHEF_AUTH_INTROSPECT_URL).
	URL string
	// Client is the instrumented HTTP client from internal/httpclient.New.
	Client pkgauth.Doer
	// Timeout bounds one introspection call (Class-C policy, required > 0).
	Timeout time.Duration
	// MaxBodyBytes caps the response body (Class-C policy, required > 0).
	MaxBodyBytes int64
	// Audience, when non-empty, is the primary aud value that (alongside any
	// CompatibilityAudiences) must appear in the introspection response's aud
	// claim for the token to be accepted.
	Audience string
	// CompatibilityAudiences lists optional legacy aud values accepted alongside
	// Audience during rolling migrations. Empty entries and wildcards are rejected.
	CompatibilityAudiences []string
	// ClientID is the OAuth confidential client identifier for RFC 7662 auth.
	ClientID string
	// ClientSecret is the OAuth confidential client secret for RFC 7662 auth.
	ClientSecret string
	// AuthMethod selects client_secret_basic (default when empty),
	// client_secret_post, or private_key_jwt.
	AuthMethod string
	// PrivateKey is an ES256 (P-256) or EdDSA (Ed25519) signing key for private_key_jwt.
	PrivateKey crypto.Signer
	// PrivateKeyPEM is optional PKCS#8 or SEC 1 EC PEM key material parsed when PrivateKey is nil.
	PrivateKeyPEM []byte
	// KeyID is the required JWS kid header (1-128 chars) for private_key_jwt assertions.
	KeyID string
	// AssertionAudience overrides the aud claim in private_key_jwt assertions (defaults to URL).
	AssertionAudience string
	// AssertionTTL bounds private_key_jwt assertion lifetimes (default 60s, max 300s).
	AssertionTTL time.Duration
	// Rand provides entropy for private_key_jwt jti values; nil uses crypto/rand.Reader.
	Rand io.Reader
	// Headers are copied onto every introspection request, e.g. for custom
	// headers. Authorization cannot be combined with ClientID.
	Headers http.Header
	// Denylist optionally enforces push-revoked subjects/JTIs/SIDs even when
	// the introspection endpoint still reports a token as active.
	Denylist *RevocationDenylist
	// Now returns the current time; nil uses the system clock. Injected so
	// tests can pin expiry validation.
	Now func() time.Time
}

// Introspector validates opaque tokens through a configured RFC 7662
// endpoint. Token contents stay fully opaque to this package: no prefix,
// shape or issuer is ever inspected.
type Introspector struct {
	cfg               IntrospectorConfig
	basicAuthHdr      string
	assertionSigner   crypto.Signer
	assertionAudience string
	assertionTTL      time.Duration
	rng               io.Reader
	redactSecrets     []string
	allowedAudiences  []string
}

// NewIntrospector validates the introspection configuration.
func NewIntrospector(cfg IntrospectorConfig) (*Introspector, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: introspection URL is required")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("auth: introspection HTTP client is required")
	}
	if cfg.Timeout <= 0 || cfg.MaxBodyBytes <= 0 {
		return nil, fmt.Errorf("auth: introspection timeout and body limit must be positive (Class-C policy)")
	}
	allowedAudiences, err := normalizeAllowedAudiences(cfg.Audience, cfg.CompatibilityAudiences, false)
	if err != nil {
		return nil, err
	}
	authCfg, err := validateIntrospectClientAuth(cfg)
	if err != nil {
		return nil, err
	}
	cfg.AuthMethod = authCfg.method
	cfg.CompatibilityAudiences = slices.Clone(cfg.CompatibilityAudiences)
	if cfg.Headers != nil {
		cfg.Headers = cfg.Headers.Clone()
	}
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	return &Introspector{
		cfg:               cfg,
		basicAuthHdr:      authCfg.basicHdr,
		assertionSigner:   authCfg.assertionSigner,
		assertionAudience: authCfg.assertionAudience,
		assertionTTL:      authCfg.assertionTTL,
		rng:               authCfg.rng,
		redactSecrets:     authCfg.secrets,
		allowedAudiences:  allowedAudiences,
	}, nil
}

func validateIntrospectClientAuth(cfg IntrospectorConfig) (validatedIntrospectClientAuth, error) {
	if cfg.AuthMethod == IntrospectAuthMethodPrivateKeyJWT {
		return validateIntrospectPrivateKeyJWT(cfg)
	}
	if hasPrivateKeyJWTFields(cfg) {
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection private key fields require auth_method=%q", IntrospectAuthMethodPrivateKeyJWT)
	}
	hasID := cfg.ClientID != ""
	hasSecret := cfg.ClientSecret != ""
	if hasID != hasSecret {
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection client_id and client_secret must be set together")
	}
	switch cfg.AuthMethod {
	case "", IntrospectAuthMethodBasic, IntrospectAuthMethodPost:
	default:
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: unsupported introspection auth method %q", cfg.AuthMethod)
	}
	if !hasID {
		if cfg.AuthMethod != "" {
			return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection auth method %q requires client_id and client_secret", cfg.AuthMethod)
		}
		return validatedIntrospectClientAuth{}, nil
	}
	if len(cfg.Headers.Values("Authorization")) > 0 {
		return validatedIntrospectClientAuth{}, fmt.Errorf("auth: introspection Authorization header conflicts with client credentials")
	}
	method := cfg.AuthMethod
	if method == "" {
		method = IntrospectAuthMethodBasic
	}
	secrets := []string{cfg.ClientSecret, url.QueryEscape(cfg.ClientSecret)}
	var basicHdr string
	if method == IntrospectAuthMethodBasic {
		basicHdr = formatBasicClientAuth(cfg.ClientID, cfg.ClientSecret)
		secrets = append(secrets, basicHdr, strings.TrimPrefix(basicHdr, "Basic "))
	}
	return validatedIntrospectClientAuth{
		method:   method,
		basicHdr: basicHdr,
		secrets:  secrets,
	}, nil
}

// formatBasicClientAuth encodes OAuth client credentials per RFC 6749 §2.3.1
// using application/x-www-form-urlencoded escaping prior to Base64 encoding.
func formatBasicClientAuth(clientID, clientSecret string) string {
	raw := url.QueryEscape(clientID) + ":" + url.QueryEscape(clientSecret)
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func (i *Introspector) buildRequest(ctx context.Context, token string) (*http.Request, string, error) {
	form := url.Values{"token": {token}}
	var assertion string
	switch i.cfg.AuthMethod {
	case IntrospectAuthMethodPost:
		if i.cfg.ClientID != "" {
			form.Set("client_id", i.cfg.ClientID)
			form.Set("client_secret", i.cfg.ClientSecret)
		}
	case IntrospectAuthMethodPrivateKeyJWT:
		var err error
		assertion, err = i.applyPrivateKeyJWTForm(form)
		if err != nil {
			return nil, "", err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, i.cfg.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, i.redactErrorWithExtra(err, assertion))
	}
	for name, values := range i.cfg.Headers {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	if i.basicAuthHdr != "" {
		req.Header.Set("Authorization", i.basicAuthHdr)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	return req, assertion, nil
}

// introspectionResponse mirrors the RFC 7662 response members this plane
// consumes. Unknown members are ignored.
type introspectionResponse struct {
	Active   bool            `json:"active"`
	Sub      string          `json:"sub"`
	Scope    string          `json:"scope"`
	ClientID string          `json:"client_id"`
	Username string          `json:"username"`
	JTI      string          `json:"jti"`
	SID      string          `json:"sid"`
	Exp      int64           `json:"exp"`
	Aud      any             `json:"aud"`
	Cnf      json.RawMessage `json:"cnf"`
	Act      json.RawMessage `json:"act"`
}

// Introspect asks the endpoint whether token is active. Transport errors,
// timeouts and non-2xx answers surface as ErrIntrospectionUnavailable so the
// caller can fail closed; an explicit active:false answer surfaces as
// ErrTokenInactive.
func (i *Introspector) Introspect(ctx context.Context, token string) (*Principal, error) {
	return i.introspect(ctx, token, nil)
}

func (i *Introspector) introspect(ctx context.Context, token string, extraDenylist *RevocationDenylist) (*Principal, error) {
	ctx, cancel := context.WithTimeout(ctx, i.cfg.Timeout)
	defer cancel()
	parsed, err := i.fetchIntrospection(ctx, token)
	if err != nil {
		return nil, err
	}
	return i.principalFromIntrospection(parsed, extraDenylist)
}

func (i *Introspector) fetchIntrospection(ctx context.Context, token string) (introspectionResponse, error) {
	req, assertion, err := i.buildRequest(ctx, token)
	if err != nil {
		return introspectionResponse{}, err
	}
	res, err := i.cfg.Client.Do(req)
	if err != nil {
		return introspectionResponse{}, fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, i.redactErrorWithExtra(err, assertion))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return introspectionResponse{}, fmt.Errorf("%w: endpoint answered %s", ErrIntrospectionUnavailable, res.Status)
	}
	payload, err := io.ReadAll(io.LimitReader(res.Body, i.cfg.MaxBodyBytes+1))
	if err != nil {
		return introspectionResponse{}, fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, i.redactErrorWithExtra(err, assertion))
	}
	if int64(len(payload)) > i.cfg.MaxBodyBytes {
		return introspectionResponse{}, fmt.Errorf("%w: response exceeds configured byte limit", ErrIntrospectionUnavailable)
	}
	var parsed introspectionResponse
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return introspectionResponse{}, fmt.Errorf("%w: malformed response", ErrIntrospectionUnavailable)
	}
	return parsed, nil
}

func (i *Introspector) principalFromIntrospection(parsed introspectionResponse, extraDenylist *RevocationDenylist) (*Principal, error) {
	if !parsed.Active {
		return nil, ErrTokenInactive
	}
	subject := firstNonEmpty(parsed.Sub, parsed.Username, parsed.ClientID)
	if subject == "" {
		return nil, fmt.Errorf("%w: introspection response missing subject", ErrToken)
	}
	expiresAt, err := i.expiry(parsed.Exp)
	if err != nil {
		return nil, err
	}
	aud := responseAud(parsed.Aud)
	if len(i.allowedAudiences) > 0 && !hasAllowedAudience(aud, i.allowedAudiences) {
		return nil, fmt.Errorf("%w: introspection audience mismatch", ErrToken)
	}
	if i.isRevoked(extraDenylist, subject, parsed.JTI, parsed.SID) {
		return nil, fmt.Errorf("%w: token or subject revoked", ErrTokenRevoked)
	}
	jkt, err := introspectionConfirmationJKT(parsed.Cnf)
	if err != nil {
		return nil, err
	}
	act, err := introspectionActClaim(parsed.Act)
	if err != nil {
		return nil, err
	}
	return &Principal{
		Subject:         subject,
		Scopes:          strings.Fields(parsed.Scope),
		Audience:        aud,
		ConfirmationJKT: jkt,
		Actor:           act,
		Method:          MethodIntrospection,
		ExpiresAt:       expiresAt,
	}, nil
}

func introspectionConfirmationJKT(raw json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", nil
	}
	jkt, err := authgo.ParseConfirmationClaimJSON(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrToken, err)
	}
	return jkt, nil
}

func introspectionActClaim(raw json.RawMessage) (*ActorClaim, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	act, err := authgo.ParseActClaimJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrToken, err)
	}
	return act, nil
}

func (i *Introspector) isRevoked(extraDenylist *RevocationDenylist, subject, jti, sid string) bool {
	if isIntrospectedTokenRevoked(i.cfg.Denylist, subject, jti, sid) {
		return true
	}
	if extraDenylist == nil || extraDenylist == i.cfg.Denylist {
		return false
	}
	return isIntrospectedTokenRevoked(extraDenylist, subject, jti, sid)
}

func isIntrospectedTokenRevoked(denylist *RevocationDenylist, subject, jti, sid string) bool {
	if denylist == nil {
		return false
	}
	return denylist.IsRevoked(subject, jti) || (sid != "" && denylist.IsRevoked("", sid))
}

// expiry converts the response "exp" claim, rejecting an already expired token.
func (i *Introspector) expiry(exp int64) (time.Time, error) {
	if exp <= 0 {
		return time.Time{}, nil
	}
	expiresAt := time.Unix(exp, 0).UTC()
	if !expiresAt.After(i.cfg.Now()) {
		return time.Time{}, fmt.Errorf("%w: introspection token expired", ErrTokenExpired)
	}
	return expiresAt, nil
}

// firstNonEmpty returns the first non-empty candidate.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func responseAud(v any) []string {
	switch aud := v.(type) {
	case string:
		if aud == "" {
			return nil
		}
		return []string{aud}
	case []any:
		out := make([]string, 0, len(aud))
		for _, item := range aud {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// IntrospectingOption configures optional behavior on IntrospectingAuthenticator.
type IntrospectingOption func(*IntrospectingAuthenticator)

// WithDPoPVerifier attaches an RFC 9449 DPoP proof verifier to an
// IntrospectingAuthenticator.
func WithDPoPVerifier(v *DPoPVerifier) IntrospectingOption {
	return func(a *IntrospectingAuthenticator) {
		a.dpop = v
	}
}

// IntrospectingAuthenticator authenticates planes 1 and 3: the configured
// introspection endpoint is authoritative when reachable, mutating requests
// fail closed (503) when it is not, and read-only requests may still be
// authorized through a locally verifiable JWT while introspection is down.
type IntrospectingAuthenticator struct {
	intro *Introspector
	local *Verifier
	dpop  *DPoPVerifier
}

// NewIntrospectingAuthenticator requires at least one working mechanism:
// a configured introspection endpoint, a local JWT verifier, or both.
func NewIntrospectingAuthenticator(intro *Introspector, local *Verifier, opts ...IntrospectingOption) (*IntrospectingAuthenticator, error) {
	if intro == nil && local == nil {
		return nil, fmt.Errorf("auth: introspection or local JWT verification is required")
	}
	a := &IntrospectingAuthenticator{intro: intro, local: local}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a, nil
}

// Authenticate implements Authenticator.
func (a *IntrospectingAuthenticator) Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	p, err := a.authenticateToken(ctx, r, token)
	if err != nil {
		return nil, err
	}
	if err := verifyRequestDPoP(r, token, p, a.dpop); err != nil {
		return nil, err
	}
	return p, nil
}

func (a *IntrospectingAuthenticator) authenticateToken(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	var introDenylist *RevocationDenylist
	if a.intro != nil {
		introDenylist = a.intro.cfg.Denylist
		var localDenylist *RevocationDenylist
		if a.local != nil {
			localDenylist = a.local.cfg.Denylist
		}
		p, err := a.intro.introspect(ctx, token, localDenylist)
		switch {
		case err == nil:
			return p, nil
		case errors.Is(err, ErrIntrospectionUnavailable):
			if isMutating(r.Method) || a.local == nil {
				return nil, err
			}
			// Read-only: stays locally verifiable while introspection is down.
		case errors.Is(err, ErrTokenInactive):
			return nil, err
		default:
			return nil, err
		}
	}
	if a.local == nil {
		return nil, fmt.Errorf("%w: no verification mechanism configured", ErrToken)
	}
	return a.local.verify(ctx, token, "", introDenylist)
}

// isMutating reports whether the HTTP method may change server state and must
// therefore fail closed when configured introspection is unavailable. Per
// RFC 9110 only GET, HEAD and OPTIONS are treated as read-only; every other
// method fails closed.
func isMutating(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}
