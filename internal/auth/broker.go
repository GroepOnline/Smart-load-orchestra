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
	"sort"
	"strings"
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
	HandleStore      TokenHandleStore
	HandleKeyRef     SecretRef
	HandleKeyBinding string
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
	if c.HandleStore == nil {
		return fmt.Errorf("%w: credential broker requires a token handle store", ErrInvalidSecretRef)
	}
	if strings.TrimSpace(c.HandleKeyRef.Provider) == "" || strings.TrimSpace(c.HandleKeyRef.ExternalURI) == "" {
		return fmt.Errorf("%w: credential broker requires a handle encryption key secret_ref", ErrInvalidSecretRef)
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
	HandleID  string
}

// GitHubAppBroker mints single-repository, lease-bounded GitHub App
// installation tokens from Source.SecretRef credentials and revokes them when
// attempts complete or expire. Raw private keys and AEAD keys are resolved in
// memory only and never logged or returned to callers.
type GitHubAppBroker struct {
	resolver         *Resolver
	apiBaseURL       string
	binding          string
	timeout          time.Duration
	maxBytes         int64
	client           HTTPDoer
	now              func() time.Time
	handleStore      TokenHandleStore
	handleKeyRef     SecretRef
	handleKeyBinding string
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
	handleKeyBinding := strings.TrimSpace(cfg.HandleKeyBinding)
	if handleKeyBinding == "" {
		handleKeyBinding = strings.TrimSpace(cfg.Binding)
	}
	return &GitHubAppBroker{
		resolver:         cfg.Resolver,
		apiBaseURL:       strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/"),
		binding:          strings.TrimSpace(cfg.Binding),
		timeout:          cfg.Timeout,
		maxBytes:         cfg.MaxResponseBytes,
		client:           client,
		now:              clock,
		handleStore:      cfg.HandleStore,
		handleKeyRef:     cfg.HandleKeyRef,
		handleKeyBinding: handleKeyBinding,
	}, nil
}

func (b *GitHubAppBroker) resolveHandleKey(ctx context.Context) ([]byte, error) {
	resolved, err := b.resolver.Resolve(ctx, b.handleKeyRef, b.handleKeyBinding)
	if err != nil {
		return nil, fmt.Errorf("auth: resolve handle ledger encryption key: %w", err)
	}
	return parseAEADKey(resolved.RevealBytes())
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// resolves via auth.Resolver and decodes to a valid 256-bit AES key.
func (b *GitHubAppBroker) ValidateHandleKey(ctx context.Context) error {
	_, err := b.resolveHandleKey(ctx)
	return err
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
	aeadKey, err := b.resolveHandleKey(ctx)
	if err != nil {
		return MintedCredential{}, err
	}
	now := b.now().UTC()
	appJWT, err := signGitHubAppJWT(mat, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	token, expiresAt, upstreamExpiresAt, err := b.mintInstallationToken(ctx, mat.InstallationID, repoName, appJWT, now, req.LeaseTTL)
	if err != nil {
		return MintedCredential{}, err
	}
	handleID, err := generateHandleID()
	if err != nil {
		_ = b.revokeSingleToken(context.WithoutCancel(ctx), token)
		return MintedCredential{}, err
	}
	sealed, err := sealTokenHandle(aeadKey, req.AttemptID, sealedHandlePayload{
		Token:     token,
		ExpiresAt: expiresAt,
	})
	if err != nil {
		_ = b.revokeSingleToken(context.WithoutCancel(ctx), token)
		return MintedCredential{}, err
	}
	if err := b.handleStore.Put(ctx, req.AttemptID, handleID, sealed, handleLedgerTTL(now, upstreamExpiresAt)); err != nil {
		_ = b.revokeSingleToken(context.WithoutCancel(ctx), token)
		return MintedCredential{}, fmt.Errorf("auth: persist token handle: %w", err)
	}
	return MintedCredential{
		SecretRef: req.SecretRefID,
		Token:     token,
		ExpiresAt: expiresAt,
		HandleID:  handleID,
	}, nil
}

func (b *GitHubAppBroker) mintInstallationToken(ctx context.Context, installationID, repoName, appJWT string, now time.Time, leaseTTL time.Duration) (string, time.Time, time.Time, error) {
	payload, err := json.Marshal(struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}{
		Repositories: []string{repoName},
		Permissions:  map[string]string{"contents": "read"},
	})
	if err != nil {
		return "", time.Time{}, time.Time{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/app/installations/" + url.PathEscape(installationID) + "/access_tokens"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: build github token request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+appJWT)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	httpReq.Header.Set("Content-Type", "application/json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: mint github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, b.maxBytes+1))
	if err != nil {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: read github token response: %w", err)
	}
	if int64(len(raw)) > b.maxBytes {
		return "", time.Time{}, time.Time{}, errors.New("auth: github token response exceeds configured byte limit")
	}
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusOK {
		return "", time.Time{}, time.Time{}, fmt.Errorf("auth: github token endpoint returned HTTP %d", res.StatusCode)
	}
	var body struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || strings.TrimSpace(body.Token) == "" || body.ExpiresAt.IsZero() {
		return "", time.Time{}, time.Time{}, errors.New("auth: github token response missing token or expires_at")
	}
	upstreamExpiresAt := body.ExpiresAt.UTC()
	leaseBound := now.Add(leaseTTL).UTC()
	expiresAt := upstreamExpiresAt
	if expiresAt.After(leaseBound) {
		expiresAt = leaseBound
	}
	return body.Token, expiresAt, upstreamExpiresAt, nil
}

// LoadAttemptToken loads and decrypts one stored handle for (attemptID,
// handleID) in memory so idempotent credential replays during a live lease
// never require storing plaintext tokens in IdempotencyStore.
func (b *GitHubAppBroker) LoadAttemptToken(ctx context.Context, attemptID, handleID string) (string, error) {
	if strings.TrimSpace(attemptID) == "" || strings.TrimSpace(handleID) == "" {
		return "", fmt.Errorf("%w: attempt_id and handle_id are required", ErrInvalidSecretRef)
	}
	sealed, ok, err := b.handleStore.Get(ctx, attemptID, handleID)
	if err != nil {
		return "", fmt.Errorf("auth: load token handle: %w", err)
	}
	if !ok {
		return "", fmt.Errorf("%w: handle %q", ErrSecretNotFound, handleID)
	}
	aeadKey, err := b.resolveHandleKey(ctx)
	if err != nil {
		return "", err
	}
	payload, err := openTokenHandle(aeadKey, attemptID, sealed)
	if err != nil {
		return "", err
	}
	return payload.Token, nil
}

func (b *GitHubAppBroker) revokeSingleToken(ctx context.Context, token string) error {
	reqCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	endpoint := b.apiBaseURL + "/installation/token"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return fmt.Errorf("auth: build github revoke request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Accept", "application/vnd.github+json")
	res, err := b.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("auth: revoke github installation token: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, b.maxBytes))
	if res.StatusCode == http.StatusNoContent || res.StatusCode == http.StatusOK || res.StatusCode == http.StatusUnauthorized {
		return nil
	}
	return fmt.Errorf("auth: github token revocation returned HTTP %d", res.StatusCode)
}

func (b *GitHubAppBroker) revokeOneHandle(ctx context.Context, aeadKey []byte, attemptID, handleID string, sealed []byte) error {
	payload, err := openTokenHandle(aeadKey, attemptID, sealed)
	if err != nil {
		return fmt.Errorf("auth: unseal handle %s: %w", handleID, err)
	}
	if err := b.revokeSingleToken(ctx, payload.Token); err != nil {
		return fmt.Errorf("auth: revoke handle %s: %w", handleID, err)
	}
	if err := b.handleStore.Delete(ctx, attemptID, handleID); err != nil {
		return fmt.Errorf("auth: delete confirmed handle %s: %w", handleID, err)
	}
	return nil
}

// RevokeAttemptToken loads all sealed handles for attemptID, decrypts each in
// memory, calls DELETE /installation/token for each handle, removes only
// confirmed handles (204, 200, or 401) from the store, and retains failed
// handles while returning RevocationOutcomeFailed and a non-nil error.
func (b *GitHubAppBroker) RevokeAttemptToken(ctx context.Context, attemptID string) (RevocationOutcome, error) {
	if strings.TrimSpace(attemptID) == "" {
		return RevocationOutcomeFailed, fmt.Errorf("%w: attempt_id is required", ErrInvalidSecretRef)
	}
	sealedHandles, err := b.handleStore.List(ctx, attemptID)
	if err != nil {
		return RevocationOutcomeFailed, fmt.Errorf("auth: list token handles: %w", err)
	}
	if len(sealedHandles) == 0 {
		return RevocationOutcomeNoneIssued, nil
	}
	aeadKey, err := b.resolveHandleKey(ctx)
	if err != nil {
		return RevocationOutcomeFailed, err
	}
	ids := make([]string, 0, len(sealedHandles))
	for handleID := range sealedHandles {
		ids = append(ids, handleID)
	}
	sort.Strings(ids)
	var errs []error
	for _, handleID := range ids {
		if err := b.revokeOneHandle(ctx, aeadKey, attemptID, handleID, sealedHandles[handleID]); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return RevocationOutcomeFailed, errors.Join(errs...)
	}
	return RevocationOutcomeRevoked, nil
}
