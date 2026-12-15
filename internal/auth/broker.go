package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/golang-jwt/jwt/v5"
)

// HTTPDoer executes outbound HTTP requests. Production callers inject a client
// constructed by internal/httpclient.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// GitHubAppBrokerConfig configures the dynamic GitHub App installation token
// broker. All timeouts and size bounds are Class-C configuration injected by
// the caller; no operational defaults are hardcoded here.
type GitHubAppBrokerConfig struct {
	Resolver         *Resolver
	APIBaseURL       string
	Binding          string
	Version          string
	Timeout          time.Duration
	MaxResponseBytes int64
	Client           HTTPDoer
	Clock            func() time.Time
}

func (c GitHubAppBrokerConfig) validate() error {
	if c.Resolver == nil {
		return fmt.Errorf("%w: credential broker requires an auth resolver", ErrInvalidSecretRef)
	}
	u, err := url.Parse(strings.TrimSpace(c.APIBaseURL))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("%w: github API base URL must be a valid http(s) URL", ErrInvalidSecretRef)
	}
	if strings.TrimSpace(c.Binding) == "" {
		return fmt.Errorf("%w: credential secret binding is required", ErrInvalidSecretRef)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("%w: credential mint timeout must be positive", ErrInvalidSecretRef)
	}
	if c.MaxResponseBytes <= 0 {
		return fmt.Errorf("%w: credential max response bytes must be positive", ErrInvalidSecretRef)
	}
	if c.Client == nil && strings.TrimSpace(c.Version) == "" {
		return fmt.Errorf("%w: credential broker version is required", ErrInvalidSecretRef)
	}
	return nil
}

// AttemptCredentialRequest carries the validated attempt, repository, and
// SecretRef metadata required to mint a single-repository ephemeral token.
type AttemptCredentialRequest struct {
	AttemptID   string
	Repository  string
	SecretRefID string
	SecretRef   SecretRef
	LeaseTTL    time.Duration
}

// MintedCredential is the short-lived, revocable token minted for one attempt.
type MintedCredential struct {
	SecretRef string
	Token     string
	ExpiresAt time.Time
}

type mintedTokenHandle struct {
	token     string
	expiresAt time.Time
}

// GitHubAppBroker mints single-repository, lease-bounded GitHub App
// installation tokens from Source.SecretRef credentials and revokes them when
// attempts complete or expire. Raw private keys are resolved in memory only
// and never logged or returned to callers.
type GitHubAppBroker struct {
	resolver   *Resolver
	apiBaseURL string
	binding    string
	timeout    time.Duration
	maxBytes   int64
	client     HTTPDoer
	now        func() time.Time

	mu      sync.Mutex
	handles map[string]mintedTokenHandle
}

// NewGitHubAppBroker validates cfg and builds a GitHubAppBroker backed by
// internal/httpclient (with User-Agent and circuit breaker protection).
func NewGitHubAppBroker(cfg GitHubAppBrokerConfig) (*GitHubAppBroker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	client := cfg.Client
	if client == nil {
		hc, err := httpclient.New("server", cfg.Version)
		if err != nil {
			return nil, fmt.Errorf("auth: github broker http client: %w", err)
		}
		hc.Timeout = cfg.Timeout
		hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = hc
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &GitHubAppBroker{
		resolver:   cfg.Resolver,
		apiBaseURL: strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/"),
		binding:    strings.TrimSpace(cfg.Binding),
		timeout:    cfg.Timeout,
		maxBytes:   cfg.MaxResponseBytes,
		client:     client,
		now:        clock,
		handles:    make(map[string]mintedTokenHandle),
	}, nil
}

type githubAppSecretMaterial struct {
	AppID          string `json:"app_id"`
	InstallationID string `json:"installation_id"`
	PrivateKeyPEM  string `json:"private_key_pem"`
}

func parseRepositoryName(slug string) (string, error) {
	parts := strings.Split(strings.TrimSpace(slug), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", fmt.Errorf("%w: repository must be in owner/repo format", ErrInvalidSecretRef)
	}
	if strings.ContainsAny(parts[0], " \t\r\n\x00") || strings.ContainsAny(parts[1], " \t\r\n\x00") {
		return "", fmt.Errorf("%w: repository slug contains invalid characters", ErrInvalidSecretRef)
	}
	return parts[1], nil
}

func validateInstallationID(id string) error {
	if id == "" || strings.ContainsAny(id, "/?# \t\r\n\x00") {
		return fmt.Errorf("%w: invalid github installation_id", ErrInvalidSecretRef)
	}
	return nil
}

const maxGitHubAppJWTDuration = 9 * time.Minute

func signGitHubAppJWT(secret githubAppSecretMaterial, now time.Time, leaseTTL time.Duration) (string, error) {
	key, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(secret.PrivateKeyPEM))
	if err != nil {
		return "", fmt.Errorf("%w: invalid github app private key", ErrInvalidSecretRef)
	}
	ttl := leaseTTL
	if ttl > maxGitHubAppJWTDuration {
		ttl = maxGitHubAppJWTDuration
	}
	if ttl < time.Second {
		ttl = time.Second
	}
	claims := jwt.RegisteredClaims{
		Issuer:    secret.AppID,
		IssuedAt:  jwt.NewNumericDate(now.Add(-30 * time.Second)),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	if err != nil {
		return "", fmt.Errorf("auth: sign github app JWT: %w", err)
	}
	return signed, nil
}

func parseGitHubAppSecret(raw []byte) (githubAppSecretMaterial, error) {
	var mat githubAppSecretMaterial
	if err := json.Unmarshal(raw, &mat); err != nil {
		return githubAppSecretMaterial{}, fmt.Errorf("%w: decode github app secret material", ErrInvalidSecretRef)
	}
	mat.AppID = strings.TrimSpace(mat.AppID)
	mat.InstallationID = strings.TrimSpace(mat.InstallationID)
	mat.PrivateKeyPEM = strings.TrimSpace(mat.PrivateKeyPEM)
	if mat.AppID == "" || mat.PrivateKeyPEM == "" {
		return githubAppSecretMaterial{}, fmt.Errorf("%w: github app secret requires app_id, installation_id and private_key_pem", ErrInvalidSecretRef)
	}
	if err := validateInstallationID(mat.InstallationID); err != nil {
		return githubAppSecretMaterial{}, err
	}
	return mat, nil
}

// IssueAttemptToken resolves req.SecretRef through the configured auth.Resolver
// (enforcing AllowedBindings), mints a single-repository installation token
// bounded by req.LeaseTTL, and records the revocation handle for req.AttemptID.
func (b *GitHubAppBroker) IssueAttemptToken(ctx context.Context, req AttemptCredentialRequest) (MintedCredential, error) {
	if strings.TrimSpace(req.AttemptID) == "" || strings.TrimSpace(req.SecretRefID) == "" {
		return MintedCredential{}, fmt.Errorf("%w: attempt_id and secret_ref are required", ErrInvalidSecretRef)
	}
	if req.LeaseTTL <= 0 {
		return MintedCredential{}, fmt.Errorf("%w: lease TTL must be positive", ErrInvalidSecretRef)
	}
	repoName, err := parseRepositoryName(req.Repository)
	if err != nil {
		return MintedCredential{}, err
	}
	resolved, err := b.resolver.Resolve(ctx, req.SecretRef, b.binding)
	if err != nil {
		return MintedCredential{}, err
	}
	mat, err := parseGitHubAppSecret(resolved.RevealBytes())
	if err != nil {
		return MintedCredential{}, err
	}
	now := b.now().UTC()
	appJWT, err := signGitHubAppJWT(mat, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	token, expiresAt, err := b.mintInstallationToken(ctx, mat.InstallationID, repoName, appJWT, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	b.mu.Lock()
	b.handles[req.AttemptID] = mintedTokenHandle{token: token, expiresAt: expiresAt}
	b.mu.Unlock()
	return MintedCredential{
		SecretRef: req.SecretRefID,
		Token:     token,
		ExpiresAt: expiresAt,
	}, nil
}

func (b *GitHubAppBroker) mintInstallationToken(ctx context.Context, installationID, repoName, appJWT string, now time.Time, leaseTTL time.Duration) (string, time.Time, error) {
	payload, err := json.Marshal(struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}{
		Repositories: []string{repoName},
		Permissions:  map[string]string{"contents": "read"},
	})
	if err != nil {
		return "", time.Time{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/app/installations/" + url.PathEscape(installationID) + "/access_tokens"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: build github token request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+appJWT)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	httpReq.Header.Set("Content-Type", "application/json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: mint github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, b.maxBytes+1))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("auth: read github token response: %w", err)
	}
	if int64(len(raw)) > b.maxBytes {
		return "", time.Time{}, errors.New("auth: github token response exceeds configured byte limit")
	}
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("auth: github token endpoint returned HTTP %d", res.StatusCode)
	}
	var body struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || strings.TrimSpace(body.Token) == "" || body.ExpiresAt.IsZero() {
		return "", time.Time{}, errors.New("auth: github token response missing token or expires_at")
	}
	leaseBound := now.Add(leaseTTL).UTC()
	expiresAt := body.ExpiresAt.UTC()
	if expiresAt.After(leaseBound) {
		expiresAt = leaseBound
	}
	return body.Token, expiresAt, nil
}

// RevokeAttemptToken revokes the minted installation token recorded for
// attemptID via DELETE /installation/token. Calling RevokeAttemptToken for an
// attempt with no minted token is a no-op.
func (b *GitHubAppBroker) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	b.mu.Lock()
	handle, ok := b.handles[attemptID]
	b.mu.Unlock()
	if !ok {
		return nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/installation/token"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return fmt.Errorf("auth: build github revoke request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+handle.token)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("auth: revoke github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, b.maxBytes))
	if res.StatusCode == http.StatusNoContent || res.StatusCode == http.StatusOK || res.StatusCode == http.StatusUnauthorized {
		b.mu.Lock()
		delete(b.handles, attemptID)
		b.mu.Unlock()
		return nil
	}
	return fmt.Errorf("auth: github token revocation returned HTTP %d", res.StatusCode)
}
