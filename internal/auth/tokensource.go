package auth

import (
	"context"
	"crypto"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	pub "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// Client OAuth 2.1, DPoP, and environment constants forwarding to pkg/auth.
const (
	TokenAuthMethodPrivateKeyJWT     = pub.TokenAuthMethodPrivateKeyJWT
	TokenAuthMethodClientCredentials = pub.TokenAuthMethodClientCredentials
	TokenExchangeGrantType           = pub.TokenExchangeGrantType
	AccessTokenType                  = pub.AccessTokenType

	EnvAuthToken            = pub.EnvAuthToken
	EnvAuthTokenURL         = pub.EnvAuthTokenURL
	EnvAuthClientID         = pub.EnvAuthClientID
	EnvAuthClientSecret     = pub.EnvAuthClientSecret
	EnvAuthClientSecretFile = pub.EnvAuthClientSecretFile
	EnvAuthPrivateKeyFile   = pub.EnvAuthPrivateKeyFile
	EnvAuthPrivateKeyID     = pub.EnvAuthPrivateKeyID
	EnvAuthDPoPKeyFile      = pub.EnvAuthDPoPKeyFile
	EnvAuthMethod           = pub.EnvAuthMethod
	EnvAuthResource         = pub.EnvAuthResource
	EnvAuthScope            = pub.EnvAuthScope

	dpopJWTType                = "dpop+jwt"
	defaultTokenRequestTimeout = 10 * time.Second
	defaultTokenMaxBodyBytes   = 1 << 20
	defaultRefreshLeadCap      = 30 * time.Second
)

// Type aliases forwarding to pkg/auth so internal callers and external SDK
// consumers share identical OAuth 2.1 and DPoP client types.
type (
	Doer                   = pub.Doer
	TokenSource            = pub.TokenSource
	SecretRedactor         = pub.SecretRedactor
	DPoPResourceNonceStore = pub.DPoPResourceNonceStore
	StaticTokenSource      = pub.StaticTokenSource
	OAuthTokenSourceConfig = pub.OAuthTokenSourceConfig
	OAuthTokenSource       = pub.OAuthTokenSource
	TokenSourceEnvOptions  = pub.TokenSourceEnvOptions
	TokenExchangeRequest   = pub.TokenExchangeRequest
	TokenExchangeResult    = pub.TokenExchangeResult
)

// NewStaticTokenSource forwards to pkg/auth.NewStaticTokenSource.
func NewStaticTokenSource(token string) *StaticTokenSource {
	return pub.NewStaticTokenSource(token)
}

// NewOAuthTokenSource forwards to pkg/auth.NewOAuthTokenSource.
func NewOAuthTokenSource(cfg OAuthTokenSourceConfig) (*OAuthTokenSource, error) {
	return pub.NewOAuthTokenSource(cfg)
}

// NewTokenSourceFromEnv forwards to pkg/auth.NewTokenSourceFromEnv.
func NewTokenSourceFromEnv(opts TokenSourceEnvOptions) (TokenSource, error) {
	return pub.NewTokenSourceFromEnv(opts)
}

// NormalizeDPoPHTU forwards to pkg/auth.NormalizeDPoPHTU.
func NormalizeDPoPHTU(rawURL string) (string, error) {
	return pub.NormalizeDPoPHTU(rawURL)
}

// AccessTokenHash forwards to pkg/auth.AccessTokenHash.
func AccessTokenHash(accessToken string) string {
	return pub.AccessTokenHash(accessToken)
}

// JWKThumbprint forwards to pkg/auth.JWKThumbprint.
func JWKThumbprint(pubKey crypto.PublicKey) (string, error) {
	return pub.JWKThumbprint(pubKey)
}

// ParsePrivateKeyPEM forwards to pkg/auth.ParsePrivateKeyPEM.
func ParsePrivateKeyPEM(pemBytes []byte) (crypto.Signer, error) {
	return pub.ParsePrivateKeyPEM(pemBytes)
}

// SignDPoPProof forwards to pkg/auth.SignDPoPProof.
func SignDPoPProof(signer crypto.Signer, method, rawURL, accessToken, nonce string, now time.Time, rng io.Reader) (string, error) {
	return pub.SignDPoPProof(signer, method, rawURL, accessToken, nonce, now, rng)
}

// RedactTokenSource forwards to pkg/auth.RedactTokenSource.
func RedactTokenSource(ts TokenSource, text, usedToken string) string {
	return pub.RedactTokenSource(ts, text, usedToken)
}

// RedactError forwards to pkg/auth.RedactError.
func RedactError(ts TokenSource, err error, usedToken string) error {
	return pub.RedactError(ts, err, usedToken)
}

// DoWithAuthRetry forwards to pkg/auth.DoWithAuthRetry.
func DoWithAuthRetry(
	ctx context.Context,
	ts TokenSource,
	buildReq func(token string) (*http.Request, error),
	do func(*http.Request) (*http.Response, error),
) (*http.Response, string, error) {
	return pub.DoWithAuthRetry(ctx, ts, buildReq, do)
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

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.cause }

type tokenFlight struct {
	done  chan struct{}
	token string
	err   error
}

func waitTokenFlight(ctx context.Context, flight *tokenFlight) (string, error) {
	select {
	case <-flight.done:
		return flight.token, flight.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func firstTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func validateTokenEndpointURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("auth: oauth token URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil || raw != strings.TrimSpace(raw) || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("auth: oauth token URL must be a valid http(s) URL without userinfo")
	}
	return nil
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
