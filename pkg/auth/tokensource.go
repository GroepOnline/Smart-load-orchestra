// Package auth provides public OAuth 2.1 and RFC 9449 DPoP client primitives
// for authenticating outbound Smart-load-orchestra API requests.
package auth

import (
	"context"
	"crypto"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	// TokenAuthMethodPrivateKeyJWT authenticates at POST /oauth/token using an
	// RFC 7523 client assertion signed with ES256 or EdDSA.
	TokenAuthMethodPrivateKeyJWT = "private_key_jwt" //nolint:gosec // constant names an OAuth auth method, not a secret
	// TokenAuthMethodClientCredentials authenticates at POST /oauth/token using
	// RFC 6749 client_id and client_secret.
	TokenAuthMethodClientCredentials = "client_credentials"
	// ClientSecretAuthMethodBasic sends RFC 6749 §2.3.1 form-URL-escaped Basic auth.
	ClientSecretAuthMethodBasic = "client_secret_basic"
	// ClientSecretAuthMethodPost sends client_id and client_secret in the form body.
	ClientSecretAuthMethodPost = "client_secret_post"

	// JWTBearerAssertionType is the RFC 7523 client_assertion_type URN.
	JWTBearerAssertionType = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" //nolint:gosec // constant names an OAuth URN, not a secret
	// MaxClientAssertionLifetime bounds RFC 7523 client assertion lifetimes.
	MaxClientAssertionLifetime = 300 * time.Second
	// DefaultClientAssertionLifetime is the default RFC 7523 client assertion TTL.
	DefaultClientAssertionLifetime = 60 * time.Second

	jwtBearerAssertionType         = JWTBearerAssertionType
	maxClientAssertionLifetime     = MaxClientAssertionLifetime
	defaultClientAssertionLifetime = DefaultClientAssertionLifetime
	defaultTokenRequestTimeout     = 10 * time.Second
	defaultTokenMaxBodyBytes       = 1 << 20
	maxRecentOAuthTokens           = 4
)

// Doer is the outbound HTTP contract this package consumes.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// TokenSource supplies access tokens for outbound Orchestra API requests.
type TokenSource interface {
	// Token returns a valid access token, minting or refreshing it when needed.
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
	return s.RedactWithExtra(text)
}

// RedactWithExtra replaces the static token and any extra secrets in text with
// [redacted] in a single pass.
func (s *StaticTokenSource) RedactWithExtra(text string, extra ...string) string {
	secrets := make([]string, 0, 1+len(extra))
	secrets = append(secrets, s.token)
	secrets = append(secrets, extra...)
	return tokenlifecycle.RedactValues(text, secrets...)
}

// OAuthTokenSourceConfig configures an OAuth 2.1 machine token source.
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
	cache                  tokenlifecycle.Cache
	flight                 tokenlifecycle.SingleFlight
	secrets                *tokenlifecycle.SecretRing

	mu                         sync.Mutex
	cachedTokenType, dpopNonce string
	resourceDPoPNonces         map[string]string
	delegated                  *delegatedTokenCache
}

// NewOAuthTokenSource validates cfg and constructs an OAuthTokenSource.
func NewOAuthTokenSource(cfg OAuthTokenSourceConfig) (*OAuthTokenSource, error) {
	if err := tokenlifecycle.ValidateEndpointURL(cfg.TokenURL); err != nil {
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
		clock = func() time.Time {
			return time.Now() //nolint:forbidigo // default wall clock for public pkg/auth OAuth token source
		}
	}
	rng := syncRandReader(cfg.Rand)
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
		delegated:              newDelegatedTokenCache(defaultDelegatedCacheMaxEntries),
	}
	src.initSecretRing(cfg.PrivateKeyPEM, cfg.DPoPKeyPEM)
	return src, nil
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
	case TokenAuthMethodClientCredentials, ClientSecretAuthMethodBasic, ClientSecretAuthMethodPost:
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
	if method == ClientSecretAuthMethodBasic || method == ClientSecretAuthMethodPost {
		secretMethod = method
	}
	if secretMethod == "" {
		return ClientSecretAuthMethodBasic, nil
	}
	if secretMethod != ClientSecretAuthMethodBasic && secretMethod != ClientSecretAuthMethodPost {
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

func formatBasicClientAuth(clientID, clientSecret string) string {
	raw := url.QueryEscape(clientID) + ":" + url.QueryEscape(clientSecret)
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *OAuthTokenSource) initSecretRing(pemBytes ...[]byte) {
	var staticSecrets []string
	if s.clientSecret != "" {
		staticSecrets = append(staticSecrets, s.clientSecret, url.QueryEscape(s.clientSecret))
		if s.clientSecretAuthMethod == ClientSecretAuthMethodBasic {
			s.basicAuthHeader = formatBasicClientAuth(s.clientID, s.clientSecret)
			staticSecrets = append(staticSecrets, s.basicAuthHeader, strings.TrimPrefix(s.basicAuthHeader, "Basic "))
		}
	}
	for _, raw := range pemBytes {
		if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
			staticSecrets = append(staticSecrets, trimmed)
		}
	}
	s.secrets = tokenlifecycle.NewSecretRing(maxRecentOAuthTokens, staticSecrets...)
}
