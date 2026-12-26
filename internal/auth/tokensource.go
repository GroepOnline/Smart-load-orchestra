package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	// TokenAuthMethodPrivateKeyJWT authenticates at POST /oauth/token using an
	// RFC 7523 client assertion signed with ES256 or EdDSA.
	TokenAuthMethodPrivateKeyJWT = "private_key_jwt"
	// TokenAuthMethodClientCredentials authenticates at POST /oauth/token using
	// RFC 6749 client_id and client_secret.
	TokenAuthMethodClientCredentials = "client_credentials"

	jwtBearerAssertionType         = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
	maxClientAssertionLifetime     = 300 * time.Second
	defaultClientAssertionLifetime = 60 * time.Second
	defaultTokenRequestTimeout     = 10 * time.Second
	defaultTokenMaxBodyBytes       = 1 << 20
	defaultRefreshLeadCap          = 30 * time.Second
)

// TokenSource supplies bearer tokens for outbound Orchestra API requests.
type TokenSource interface {
	// Token returns a valid bearer token, minting or refreshing it when needed.
	Token(ctx context.Context) (string, error)
	// Invalidate reports that staleToken was rejected (e.g. HTTP 401). It
	// returns true when the source supports refreshing and the caller should
	// retry once with a newly fetched token.
	Invalidate(staleToken string) bool
}

// SecretRedactor optionally redacts any secret material held by a TokenSource.
type SecretRedactor interface {
	Redact(text string) string
}

// StaticTokenSource wraps a fixed bearer token (legacy --token-file or
// CHEF_AUTH_TOKEN fallback when no OAuth token endpoint is configured).
type StaticTokenSource struct {
	token string
}

// NewStaticTokenSource returns a TokenSource backed by a static bearer token.
func NewStaticTokenSource(token string) *StaticTokenSource {
	return &StaticTokenSource{token: strings.TrimSpace(token)}
}

// Token returns the configured static bearer token.
func (s *StaticTokenSource) Token(_ context.Context) (string, error) {
	return s.token, nil
}

// Invalidate is a no-op for static tokens and returns false so callers do not
// perform a pointless 401 retry.
func (s *StaticTokenSource) Invalidate(_ string) bool {
	return false
}

// Redact replaces the static token in text with [redacted].
func (s *StaticTokenSource) Redact(text string) string {
	return redactValues(text, s.token)
}

// OAuthTokenSourceConfig configures an OAuth 2.0 machine token source.
type OAuthTokenSourceConfig struct {
	// TokenURL is the OAuth 2.0 POST /oauth/token endpoint (http or https).
	TokenURL string
	// ClientID is the registered OAuth client identifier.
	ClientID string
	// AuthMethod selects private_key_jwt or client_credentials. When empty it
	// is inferred from whether PrivateKey/PrivateKeyPEM or ClientSecret is set.
	AuthMethod string
	// ClientSecret is the confidential client secret for client_credentials.
	ClientSecret string
	// ClientSecretAuthMethod selects client_secret_basic (default) or
	// client_secret_post when AuthMethod is client_credentials.
	ClientSecretAuthMethod string
	// PrivateKey is the parsed ES256 (P-256) or EdDSA (Ed25519) signing key
	// for private_key_jwt.
	PrivateKey crypto.Signer
	// PrivateKeyPEM is optional PEM-encoded PKCS#8 or EC private key material
	// parsed when PrivateKey is nil.
	PrivateKeyPEM []byte
	// DPoPKey is an optional ES256 (P-256) or EdDSA (Ed25519) signing key used
	// to bind issued tokens via RFC 9449 DPoP proof headers.
	DPoPKey crypto.Signer
	// DPoPKeyPEM is optional PEM-encoded PKCS#8 or EC private key material
	// parsed when DPoPKey is nil.
	DPoPKeyPEM []byte
	// KeyID is an optional JWS "kid" header included in private_key_jwt
	// assertions.
	KeyID string
	// Audience overrides the "aud" claim in private_key_jwt assertions; when
	// empty it defaults to TokenURL.
	Audience string
	// AssertionTTL bounds the lifetime of each private_key_jwt assertion. It
	// defaults to 60s and must not exceed 300s.
	AssertionTTL time.Duration
	// Resource is an optional dynamically configured RFC 8707 resource value.
	Resource string
	// Scope is an optional dynamically configured OAuth scope string.
	Scope string
	// RefreshSkew controls how early before expiry a cached token is refreshed.
	// When zero, the source refreshes at min(30s, expires_in/5).
	RefreshSkew time.Duration
	// Timeout bounds each POST /oauth/token exchange (defaults to 10s).
	Timeout time.Duration
	// MaxBodyBytes bounds each token response body (defaults to 1 MiB).
	MaxBodyBytes int64
	// Component and Version populate the mandatory ChefGroep User-Agent when
	// Client is nil.
	Component string
	Version   string
	// Client is an optional injected HTTP client (must not follow redirects).
	Client Doer
	// Clock returns the current time; nil uses time.Now.
	Clock func() time.Time
	// Rand provides entropy for private_key_jwt jti values; nil uses
	// crypto/rand.Reader.
	Rand io.Reader
}

type tokenFlight struct {
	done  chan struct{}
	token string
	err   error
}

// OAuthTokenSource caches OAuth access tokens, proactively refreshes them
// before expiry with single-flight deduplication, and supports
// compare-and-invalidate recovery on HTTP 401.
type OAuthTokenSource struct {
	tokenURL               string
	clientID               string
	authMethod             string
	clientSecret           string
	clientSecretAuthMethod string
	basicAuthHeader        string
	signer                 crypto.Signer
	dpopSigner             crypto.Signer
	keyID                  string
	audience               string
	assertionTTL           time.Duration
	resource               string
	scope                  string
	refreshSkew            time.Duration
	timeout                time.Duration
	maxBodyBytes           int64
	client                 Doer
	clock                  func() time.Time
	rng                    io.Reader
	staticSecrets          []string

	mu              sync.Mutex
	cachedToken     string
	cachedTokenType string
	refreshAt       time.Time
	inFlight        *tokenFlight
	recentTokens    []string
}

// NewOAuthTokenSource validates cfg and constructs an OAuthTokenSource.
func NewOAuthTokenSource(cfg OAuthTokenSourceConfig) (*OAuthTokenSource, error) {
	if err := validateTokenEndpointURL(cfg.TokenURL); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.ClientID) == "" {
		return nil, errors.New("auth: oauth token source requires client_id")
	}
	authMethod, signer, secretMethod, err := resolveTokenAuthConfig(cfg)
	if err != nil {
		return nil, err
	}
	dpopSigner, err := resolveDPoPSigner(cfg.DPoPKey, cfg.DPoPKeyPEM)
	if err != nil {
		return nil, err
	}
	assertionTTL, err := resolveAssertionTTL(cfg.AssertionTTL)
	if err != nil {
		return nil, err
	}
	client, err := resolveTokenHTTPClient(cfg)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTokenRequestTimeout
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultTokenMaxBodyBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	rng := cfg.Rand
	if rng == nil {
		rng = rand.Reader
	}
	aud := strings.TrimSpace(cfg.Audience)
	if aud == "" {
		aud = cfg.TokenURL
	}
	src := &OAuthTokenSource{
		tokenURL:               cfg.TokenURL,
		clientID:               strings.TrimSpace(cfg.ClientID),
		authMethod:             authMethod,
		clientSecret:           cfg.ClientSecret,
		clientSecretAuthMethod: secretMethod,
		signer:                 signer,
		dpopSigner:             dpopSigner,
		keyID:                  strings.TrimSpace(cfg.KeyID),
		audience:               aud,
		assertionTTL:           assertionTTL,
		resource:               strings.TrimSpace(cfg.Resource),
		scope:                  strings.TrimSpace(cfg.Scope),
		refreshSkew:            cfg.RefreshSkew,
		timeout:                timeout,
		maxBodyBytes:           maxBody,
		client:                 client,
		clock:                  clock,
		rng:                    rng,
	}
	src.initStaticSecrets(cfg.PrivateKeyPEM, cfg.DPoPKeyPEM)
	return src, nil
}

func validateTokenEndpointURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("auth: oauth token URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("auth: oauth token URL must be a valid http(s) URL without userinfo")
	}
	return nil
}

func resolveTokenAuthConfig(cfg OAuthTokenSourceConfig) (method string, signer crypto.Signer, secretMethod string, err error) {
	hasKey := cfg.PrivateKey != nil || len(cfg.PrivateKeyPEM) > 0
	hasSecret := cfg.ClientSecret != ""
	method, err = inferTokenAuthMethod(cfg.AuthMethod, hasKey, hasSecret)
	if err != nil {
		return "", nil, "", err
	}
	if method == TokenAuthMethodPrivateKeyJWT {
		if hasSecret {
			return "", nil, "", errors.New("auth: private_key_jwt cannot be combined with client_secret")
		}
		signer, err = resolveAssertionSigner(cfg.PrivateKey, cfg.PrivateKeyPEM)
		if err != nil {
			return "", nil, "", err
		}
		return method, signer, "", nil
	}
	secretMethod, err = resolveClientCredentialsMethod(method, cfg.ClientSecretAuthMethod, hasKey, hasSecret)
	if err != nil {
		return "", nil, "", err
	}
	return TokenAuthMethodClientCredentials, nil, secretMethod, nil
}

func inferTokenAuthMethod(raw string, hasKey, hasSecret bool) (string, error) {
	method := strings.TrimSpace(raw)
	if method != "" {
		return method, nil
	}
	switch {
	case hasKey && hasSecret:
		return "", errors.New("auth: private_key_jwt cannot be combined with client_secret")
	case hasKey:
		return TokenAuthMethodPrivateKeyJWT, nil
	case hasSecret:
		return TokenAuthMethodClientCredentials, nil
	default:
		return "", errors.New("auth: oauth token source requires private key or client secret")
	}
}

func resolveClientCredentialsMethod(method, explicitSecretMethod string, hasKey, hasSecret bool) (string, error) {
	switch method {
	case TokenAuthMethodClientCredentials, IntrospectAuthMethodBasic, IntrospectAuthMethodPost:
	default:
		return "", fmt.Errorf("auth: unsupported oauth token auth method %q", method)
	}
	if !hasSecret {
		return "", errors.New("auth: client_credentials requires client_secret")
	}
	if hasKey {
		return "", errors.New("auth: client_credentials cannot be combined with private_key_jwt key")
	}
	secretMethod := strings.TrimSpace(explicitSecretMethod)
	if method == IntrospectAuthMethodBasic || method == IntrospectAuthMethodPost {
		secretMethod = method
	}
	if secretMethod == "" {
		return IntrospectAuthMethodBasic, nil
	}
	if secretMethod != IntrospectAuthMethodBasic && secretMethod != IntrospectAuthMethodPost {
		return "", fmt.Errorf("auth: unsupported client_credentials auth method %q", secretMethod)
	}
	return secretMethod, nil
}

func resolveAssertionTTL(ttl time.Duration) (time.Duration, error) {
	if ttl == 0 {
		return defaultClientAssertionLifetime, nil
	}
	if ttl < 0 || ttl > maxClientAssertionLifetime {
		return 0, fmt.Errorf("auth: assertion TTL must be between 1s and %s", maxClientAssertionLifetime)
	}
	return ttl, nil
}

func resolveTokenHTTPClient(cfg OAuthTokenSourceConfig) (Doer, error) {
	if cfg.Client != nil {
		return cfg.Client, nil
	}
	component := strings.TrimSpace(cfg.Component)
	if component == "" {
		component = "auth"
	}
	ver := strings.TrimSpace(cfg.Version)
	if ver == "" {
		ver = "dev"
	}
	hc, err := httpclient.New(component, ver)
	if err != nil {
		return nil, err
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return hc, nil
}

func (s *OAuthTokenSource) initStaticSecrets(pemBytes ...[]byte) {
	if s.clientSecret != "" {
		s.staticSecrets = append(s.staticSecrets, s.clientSecret, url.QueryEscape(s.clientSecret))
		if s.clientSecretAuthMethod == IntrospectAuthMethodBasic {
			s.basicAuthHeader = formatBasicClientAuth(s.clientID, s.clientSecret)
			s.staticSecrets = append(s.staticSecrets, s.basicAuthHeader, strings.TrimPrefix(s.basicAuthHeader, "Basic "))
		}
	}
	for _, raw := range pemBytes {
		if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
			s.staticSecrets = append(s.staticSecrets, trimmed)
		}
	}
}

// Token returns a cached access token or performs a single-flight exchange at
// POST /oauth/token when the cache is empty or within the proactive refresh
// window.
func (s *OAuthTokenSource) Token(ctx context.Context) (string, error) {
	now := s.clock()
	s.mu.Lock()
	if s.cachedToken != "" && now.Before(s.refreshAt) {
		tok := s.cachedToken
		s.mu.Unlock()
		return tok, nil
	}
	if s.inFlight != nil {
		flight := s.inFlight
		s.mu.Unlock()
		return waitTokenFlight(ctx, flight)
	}
	flight := &tokenFlight{done: make(chan struct{})}
	s.inFlight = flight
	s.mu.Unlock()

	go s.runFlight(ctx, flight)
	return waitTokenFlight(ctx, flight)
}

func waitTokenFlight(ctx context.Context, flight *tokenFlight) (string, error) {
	select {
	case <-flight.done:
		return flight.token, flight.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *OAuthTokenSource) runFlight(callerCtx context.Context, flight *tokenFlight) {
	// Detach from a single caller's cancellation so one aborted waiter cannot
	// fail a shared single-flight token exchange for concurrent callers.
	exchangeCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), s.timeout)
	defer cancel()

	tok, tokenType, expiresIn, err := s.exchangeToken(exchangeCtx)

	s.mu.Lock()
	if err == nil {
		s.cachedToken = tok
		s.cachedTokenType = tokenType
		s.refreshAt = s.computeRefreshAt(s.clock(), expiresIn)
		s.recordRecentTokenLocked(tok)
	}
	flight.token = tok
	flight.err = err
	s.inFlight = nil
	close(flight.done)
	s.mu.Unlock()
}

func (s *OAuthTokenSource) computeRefreshAt(now time.Time, expiresIn time.Duration) time.Time {
	lead := s.refreshSkew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, expiresIn/5)
	}
	if lead >= expiresIn {
		return now
	}
	return now.Add(expiresIn - lead)
}

func (s *OAuthTokenSource) recordRecentTokenLocked(tok string) {
	if tok == "" {
		return
	}
	for _, existing := range s.recentTokens {
		if existing == tok {
			return
		}
	}
	const maxRemembered = 4
	if len(s.recentTokens) >= maxRemembered {
		s.recentTokens = append(s.recentTokens[1:], tok)
		return
	}
	s.recentTokens = append(s.recentTokens, tok)
}

// Invalidate clears the cached token only if it still matches staleToken,
// preventing concurrent 401 responses from triggering a refresh storm.
func (s *OAuthTokenSource) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	s.mu.Lock()
	if s.cachedToken == staleToken {
		s.cachedToken = ""
		s.refreshAt = time.Time{}
	}
	s.mu.Unlock()
	return true
}

// Redact replaces configured secrets, private key material, and recently minted
// bearer tokens in text with [redacted].
func (s *OAuthTokenSource) Redact(text string) string {
	s.mu.Lock()
	tokens := append([]string(nil), s.recentTokens...)
	s.mu.Unlock()
	out := redactValues(text, s.staticSecrets...)
	return redactValues(out, tokens...)
}

type oauthTokenResponse struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

// TokenType returns the OAuth token_type of the most recently minted token
// ("DPoP" or "Bearer", defaulting to "Bearer").
func (s *OAuthTokenSource) TokenType() string {
	s.mu.Lock()
	tt := s.cachedTokenType
	s.mu.Unlock()
	if tt == "" {
		return "Bearer"
	}
	return tt
}

// DPoPThumbprint returns the RFC 7638 JWK thumbprint of the configured DPoP
// key, or an error when DPoP is not configured.
func (s *OAuthTokenSource) DPoPThumbprint() (string, error) {
	if s.dpopSigner == nil {
		return "", errors.New("auth: dpop key is not configured")
	}
	return JWKThumbprint(s.dpopSigner.Public())
}

// DPoPProof signs an RFC 9449 DPoP proof JWT for an outbound resource request.
func (s *OAuthTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	if s.dpopSigner == nil {
		return "", errors.New("auth: dpop key is not configured")
	}
	return SignDPoPProof(s.dpopSigner, method, rawURL, accessToken, nonce, s.clock(), s.rng)
}

func (s *OAuthTokenSource) exchangeToken(ctx context.Context) (string, string, time.Duration, error) {
	tok, tokenType, expiresIn, nonce, err := s.doClientCredentialsExchange(ctx, "")
	if err != nil && nonce != "" && s.dpopSigner != nil {
		tok, tokenType, expiresIn, _, err = s.doClientCredentialsExchange(ctx, nonce)
	}
	return tok, tokenType, expiresIn, err
}

func (s *OAuthTokenSource) doClientCredentialsExchange(ctx context.Context, dpopNonce string) (string, string, time.Duration, string, error) {
	req, assertion, err := s.buildTokenRequestWithNonce(ctx, dpopNonce)
	if err != nil {
		return "", "", 0, "", err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return "", "", 0, "", fmt.Errorf("auth: oauth token request failed: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return "", "", 0, "", fmt.Errorf("auth: oauth token endpoint attempted redirect (HTTP %d)", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, s.maxBodyBytes+1))
	if err != nil {
		return "", "", 0, "", fmt.Errorf("auth: read oauth token response: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return "", "", 0, "", errors.New("auth: oauth token response exceeds configured byte limit")
	}
	if res.StatusCode == http.StatusBadRequest {
		var errBody oauthTokenResponse
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error == "use_dpop_nonce" {
			if nextNonce := strings.TrimSpace(res.Header.Get("DPoP-Nonce")); nextNonce != "" {
				return "", "", 0, nextNonce, errors.New("auth: oauth token endpoint requested DPoP-Nonce")
			}
		}
	}
	tok, tokenType, expiresIn, err := s.parseTokenResponseWithType(res.StatusCode, raw, assertion)
	return tok, tokenType, expiresIn, "", err
}

func (s *OAuthTokenSource) buildTokenRequest(ctx context.Context) (*http.Request, string, error) {
	return s.buildTokenRequestWithNonce(ctx, "")
}

func (s *OAuthTokenSource) buildTokenRequestWithNonce(ctx context.Context, dpopNonce string) (*http.Request, string, error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if s.resource != "" {
		form.Set("resource", s.resource)
	}
	if s.scope != "" {
		form.Set("scope", s.scope)
	}
	return s.buildFormTokenRequest(ctx, form, dpopNonce)
}

func (s *OAuthTokenSource) buildFormTokenRequest(ctx context.Context, form url.Values, dpopNonce string) (*http.Request, string, error) {
	var assertion string
	if s.authMethod == TokenAuthMethodPrivateKeyJWT {
		var err error
		assertion, err = signClientAssertion(s.signer, s.keyID, s.clientID, s.audience, s.clock(), s.assertionTTL, s.rng)
		if err != nil {
			return nil, "", fmt.Errorf("auth: sign client assertion: %s", s.redactExchange(err.Error(), "", ""))
		}
		form.Set("client_id", s.clientID)
		form.Set("client_assertion_type", jwtBearerAssertionType)
		form.Set("client_assertion", assertion)
	} else if s.clientSecretAuthMethod == IntrospectAuthMethodPost {
		form.Set("client_id", s.clientID)
		form.Set("client_secret", s.clientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", fmt.Errorf("auth: build oauth token request: %s", s.redactExchange(err.Error(), assertion, ""))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if s.authMethod == TokenAuthMethodClientCredentials && s.basicAuthHeader != "" {
		req.Header.Set("Authorization", s.basicAuthHeader)
	}
	if s.dpopSigner != nil {
		proof, err := SignDPoPProof(s.dpopSigner, http.MethodPost, s.tokenURL, "", dpopNonce, s.clock(), s.rng)
		if err != nil {
			return nil, "", fmt.Errorf("auth: sign dpop proof: %s", s.redactExchange(err.Error(), assertion, ""))
		}
		req.Header.Set("DPoP", proof)
	}
	return req, assertion, nil
}

func (s *OAuthTokenSource) parseTokenResponse(statusCode int, raw []byte, assertion string) (string, time.Duration, error) {
	tok, _, expiresIn, err := s.parseTokenResponseWithType(statusCode, raw, assertion)
	return tok, expiresIn, err
}

func (s *OAuthTokenSource) parseTokenResponseWithType(statusCode int, raw []byte, assertion string) (string, string, time.Duration, error) {
	var parsed oauthTokenResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			return "", "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d (%s)", statusCode, s.redactExchange(parsed.Error, assertion, parsed.AccessToken))
		}
		return "", "", 0, fmt.Errorf("auth: oauth token endpoint returned HTTP %d", statusCode)
	}
	if decodeErr != nil {
		return "", "", 0, errors.New("auth: malformed oauth token response")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return "", "", 0, errors.New("auth: oauth token response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return "", "", 0, errors.New("auth: oauth token response contains control character")
	}
	if parsed.ExpiresIn <= 0 {
		return "", "", 0, errors.New("auth: oauth token response missing positive expires_in")
	}
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if parsed.ExpiresIn > maxExpiresInSeconds {
		return tok, tokenType, time.Duration(maxExpiresInSeconds) * time.Second, nil
	}
	return tok, tokenType, time.Duration(parsed.ExpiresIn) * time.Second, nil
}

func (s *OAuthTokenSource) redactExchange(text, assertion, accessToken string) string {
	out := s.Redact(text)
	return redactValues(out, assertion, accessToken)
}

func redactValues(text string, secrets ...string) string {
	pairs := make([]string, 0, len(secrets)*2)
	seen := make(map[string]struct{}, len(secrets))
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if _, dup := seen[secret]; dup {
			continue
		}
		seen[secret] = struct{}{}
		pairs = append(pairs, secret, "[redacted]")
	}
	if len(pairs) == 0 {
		return text
	}
	return strings.NewReplacer(pairs...).Replace(text)
}

// RedactTokenSource redacts secrets known to ts plus the given token from text
// in a single pass so replacement markers are never re-scanned.
func RedactTokenSource(ts TokenSource, text, usedToken string) string {
	var secrets []string
	switch v := ts.(type) {
	case *OAuthTokenSource:
		v.mu.Lock()
		secrets = make([]string, 0, len(v.staticSecrets)+len(v.recentTokens)+1)
		secrets = append(secrets, v.staticSecrets...)
		secrets = append(secrets, v.recentTokens...)
		v.mu.Unlock()
	case *StaticTokenSource:
		secrets = append(secrets, v.token)
	case SecretRedactor:
		return redactValues(v.Redact(text), usedToken)
	}
	if usedToken != "" {
		secrets = append(secrets, usedToken)
	}
	return redactValues(text, secrets...)
}

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.cause }

// RedactError wraps err with a redacted message while preserving errors.Is and
// errors.As unwrapping for callers that inspect transport errors (e.g. timeouts).
func RedactError(ts TokenSource, err error, usedToken string) error {
	if err == nil {
		return nil
	}
	msg := RedactTokenSource(ts, err.Error(), usedToken)
	if msg == err.Error() {
		return err
	}
	return &redactedError{msg: msg, cause: err}
}

// DoWithAuthRetry executes an authenticated HTTP request using ts. When the
// endpoint responds with HTTP 401 Unauthorized and ts.Invalidate(usedToken)
// returns true, it drains the 401 response, fetches a fresh token, and retries
// the request once.
func DoWithAuthRetry(
	ctx context.Context,
	ts TokenSource,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, string, error) {
	var token string
	if ts != nil {
		var err error
		token, err = ts.Token(ctx)
		if err != nil {
			return nil, "", err
		}
	}
	req, err := buildReq(token)
	if err != nil {
		return nil, token, err
	}
	res, err := do(req)
	if err != nil || res.StatusCode != http.StatusUnauthorized || ts == nil || !ts.Invalidate(token) {
		return res, token, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()

	refreshed, err := ts.Token(ctx)
	if err != nil {
		return nil, token, err
	}
	retryReq, err := buildReq(refreshed)
	if err != nil {
		return nil, refreshed, err
	}
	retryRes, err := do(retryReq)
	return retryRes, refreshed, err
}
