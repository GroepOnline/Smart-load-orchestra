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
	Resolver              *Resolver
	APIBaseURL            string
	Binding               string
	Version               string
	Timeout               time.Duration
	MaxResponseBytes      int64
	Client                HTTPDoer
	Clock                 func() time.Time
	HandleStore           TokenHandleStore
	HandleKeyRef          SecretRef
	PreviousHandleKeyRefs []SecretRef
	HandleKeyBinding      string
}

func isEmptySecretRef(ref SecretRef) bool {
	return strings.TrimSpace(ref.Provider) == "" && strings.TrimSpace(ref.ExternalURI) == ""
}

func isPartialSecretRef(ref SecretRef) bool {
	p := strings.TrimSpace(ref.Provider) == ""
	u := strings.TrimSpace(ref.ExternalURI) == ""
	return p != u
}

func (c GitHubAppBrokerConfig) validateHandleKeyRefs() error {
	if c.HandleStore != nil && isEmptySecretRef(c.HandleKeyRef) {
		return fmt.Errorf("%w: credential broker requires handle_key_ref when a handle store is configured", ErrInvalidSecretRef)
	}
	if isPartialSecretRef(c.HandleKeyRef) {
		return fmt.Errorf("%w: credential broker handle_key_ref requires both provider and external_uri", ErrInvalidSecretRef)
	}
	for _, prev := range c.PreviousHandleKeyRefs {
		if isEmptySecretRef(prev) || isPartialSecretRef(prev) {
			return fmt.Errorf("%w: credential broker previous handle key ref requires both provider and external_uri", ErrInvalidSecretRef)
		}
	}
	return nil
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
	return c.validateHandleKeyRefs()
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

// handleKeyRetentionTTL bounds in-memory retention of previously observed
// ledger decryption keys to the maximum possible lifetime of any live handle.
const handleKeyRetentionTTL = maxGitHubTokenLifetime + handleLedgerTTLBuffer

type retainedHandleKey struct {
	key         []byte
	retainUntil time.Time
}

type fallbackRevocationToken struct {
	token     string
	expiresAt time.Time
}

// GitHubAppBroker mints single-repository, lease-bounded GitHub App
// installation tokens from Source.SecretRef credentials and revokes them when
// attempts complete or expire. Raw private keys and AEAD keys are resolved in
// memory only and never logged or returned to callers.
type GitHubAppBroker struct {
	resolver              *Resolver
	apiBaseURL            string
	binding               string
	timeout               time.Duration
	maxBytes              int64
	client                HTTPDoer
	now                   func() time.Time
	handleStore           TokenHandleStore
	handleKeyRef          SecretRef
	previousHandleKeyRefs []SecretRef
	handleKeyBinding      string
	ephemeralHandleKey    []byte
	keyMu                 sync.RWMutex
	retainedHandleKeys    []retainedHandleKey
	fallbackMu            sync.Mutex
	fallbackTokens        map[string][]fallbackRevocationToken
}

// NewGitHubAppBroker validates cfg and builds a GitHubAppBroker backed by
// internal/httpclient (with User-Agent and circuit breaker protection).
// When both HandleStore and HandleKeyRef are omitted, the broker falls back to
// an in-memory handle store and a process-local random AES-256 key to preserve
// backward compatibility with legacy callers. When an explicit HandleStore is
// injected, HandleKeyRef is required so persisted handles remain decryptable
// across restarts and replicas.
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
	handleStore := cfg.HandleStore
	var ephemeralKey []byte
	if handleStore == nil {
		handleStore = NewMemoryTokenHandleStoreWithClock(clock)
		if isEmptySecretRef(cfg.HandleKeyRef) {
			var err error
			ephemeralKey, err = generateEphemeralHandleKey()
			if err != nil {
				return nil, err
			}
		}
	}
	handleKeyBinding := strings.TrimSpace(cfg.HandleKeyBinding)
	if handleKeyBinding == "" {
		handleKeyBinding = strings.TrimSpace(cfg.Binding)
	}
	prevRefs := append([]SecretRef(nil), cfg.PreviousHandleKeyRefs...)
	return &GitHubAppBroker{
		resolver:              cfg.Resolver,
		apiBaseURL:            strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/"),
		binding:               strings.TrimSpace(cfg.Binding),
		timeout:               cfg.Timeout,
		maxBytes:              cfg.MaxResponseBytes,
		client:                client,
		now:                   clock,
		handleStore:           handleStore,
		handleKeyRef:          cfg.HandleKeyRef,
		previousHandleKeyRefs: prevRefs,
		handleKeyBinding:      handleKeyBinding,
		ephemeralHandleKey:    ephemeralKey,
	}, nil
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
	aeadKeys, err := b.resolveHandleKeys(ctx)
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
	ttl := handleLedgerTTL(now, upstreamExpiresAt)
	handleID, err := generateHandleID()
	if err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), err)
	}
	sealed, err := sealTokenHandle(aeadKeys[0], req.AttemptID, sealedHandlePayload{
		Token:     token,
		ExpiresAt: expiresAt,
	})
	if err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), err)
	}
	if err := b.handleStore.Put(ctx, req.AttemptID, handleID, sealed, ttl); err != nil {
		return MintedCredential{}, b.compensateUnpersistedToken(ctx, req.AttemptID, token, now.Add(ttl), fmt.Errorf("auth: persist token handle: %w", err))
	}
	return MintedCredential{
		SecretRef: req.SecretRefID,
		Token:     token,
		ExpiresAt: expiresAt,
		HandleID:  handleID,
	}, nil
}

func (b *GitHubAppBroker) recordFallbackToken(attemptID, token string, expiresAt time.Time) {
	now := b.now().UTC()
	b.fallbackMu.Lock()
	defer b.fallbackMu.Unlock()
	if b.fallbackTokens == nil {
		b.fallbackTokens = make(map[string][]fallbackRevocationToken)
	}
	for id, entries := range b.fallbackTokens {
		kept := entries[:0]
		for _, entry := range entries {
			if entry.expiresAt.After(now) {
				kept = append(kept, entry)
			}
		}
		if len(kept) == 0 {
			delete(b.fallbackTokens, id)
		} else {
			b.fallbackTokens[id] = kept
		}
	}
	b.fallbackTokens[attemptID] = append(b.fallbackTokens[attemptID], fallbackRevocationToken{
		token:     token,
		expiresAt: expiresAt,
	})
}

func (b *GitHubAppBroker) compensateUnpersistedToken(ctx context.Context, attemptID, token string, expiresAt time.Time, primaryErr error) error {
	if revErr := b.revokeSingleToken(context.WithoutCancel(ctx), token); revErr != nil {
		b.recordFallbackToken(attemptID, token, expiresAt)
		return errors.Join(primaryErr, fmt.Errorf("auth: compensating revoke failed: %w", revErr))
	}
	return primaryErr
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
	aeadKeys, err := b.resolveHandleKeys(ctx)
	if err != nil {
		return "", err
	}
	payload, err := openTokenHandleWithKeys(aeadKeys, attemptID, sealed)
	if err != nil {
		return "", err
	}
	if !payload.ExpiresAt.IsZero() && !b.now().Before(payload.ExpiresAt) {
		return "", fmt.Errorf("%w: handle %q expired", ErrSecretNotFound, handleID)
	}
	return payload.Token, nil
}
