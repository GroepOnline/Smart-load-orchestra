package auth

import (
	"context"
	"encoding/json"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"net/url"
	"slices"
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
		clock = sysclock.Now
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

func appendUniqueRetainedKey(dst []retainedHandleKey, key []byte, retainUntil time.Time) []retainedHandleKey {
	for _, existing := range dst {
		if slices.Equal(existing.key, key) {
			return dst
		}
	}
	return append(dst, retainedHandleKey{
		key:         slices.Clone(key),
		retainUntil: retainUntil,
	})
}

func (b *GitHubAppBroker) rememberHandleKeys(keys [][]byte) {
	now := b.now().UTC()
	retainUntil := now.Add(handleKeyRetentionTTL)
	b.keyMu.Lock()
	defer b.keyMu.Unlock()
	merged := make([]retainedHandleKey, 0, len(keys)+len(b.retainedHandleKeys))
	for _, k := range keys {
		merged = appendUniqueRetainedKey(merged, k, retainUntil)
	}
	for _, existing := range b.retainedHandleKeys {
		if !existing.retainUntil.After(now) {
			continue
		}
		merged = appendUniqueRetainedKey(merged, existing.key, existing.retainUntil)
	}
	b.retainedHandleKeys = merged
}

func (b *GitHubAppBroker) appendRetainedHandleKeys(dst [][]byte) [][]byte {
	now := b.now().UTC()
	b.keyMu.RLock()
	defer b.keyMu.RUnlock()
	for _, entry := range b.retainedHandleKeys {
		if !entry.retainUntil.After(now) {
			continue
		}
		dst = appendUniqueKey(dst, entry.key)
	}
	return dst
}

func (b *GitHubAppBroker) resolveKeyringRef(ctx context.Context, ref SecretRef) ([][]byte, error) {
	resolved, err := b.resolver.Resolve(ctx, ref, b.handleKeyBinding)
	if err != nil {
		return nil, fmt.Errorf("auth: resolve handle ledger encryption key: %w", err)
	}
	return parseAEADKeyring(resolved.RevealBytes())
}

// resolveHandleKeys returns the active encryption key first, followed by any
// fallback decryption keys from the configured keyring, PreviousHandleKeyRefs,
// and previously observed keys retained in memory across live rotation.
func (b *GitHubAppBroker) resolveHandleKeys(ctx context.Context) ([][]byte, error) {
	var keys [][]byte
	if len(b.ephemeralHandleKey) > 0 {
		keys = appendUniqueKey(keys, b.ephemeralHandleKey)
	} else {
		primaryKeys, err := b.resolveKeyringRef(ctx, b.handleKeyRef)
		if err != nil {
			return nil, err
		}
		for _, k := range primaryKeys {
			keys = appendUniqueKey(keys, k)
		}
		b.rememberHandleKeys(primaryKeys)
	}
	for _, prevRef := range b.previousHandleKeyRefs {
		prevKeys, err := b.resolveKeyringRef(ctx, prevRef)
		if err != nil {
			return nil, err
		}
		for _, k := range prevKeys {
			keys = appendUniqueKey(keys, k)
		}
	}
	return b.appendRetainedHandleKeys(keys), nil
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (b *GitHubAppBroker) ValidateHandleKey(ctx context.Context) error {
	_, err := b.resolveHandleKeys(ctx)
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
	ttl := max(min(leaseTTL, maxGitHubAppJWTDuration), time.Second)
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
