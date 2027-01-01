package auth

import (
	"context"
	"encoding/json"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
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

func (c GitHubAppBrokerConfig) ledgerConfig(clock func() time.Time) HandleLedgerConfig[sealedHandlePayload] {
	return HandleLedgerConfig[sealedHandlePayload]{
		Resolver:              c.Resolver,
		HandleStore:           c.HandleStore,
		HandleKeyRef:          c.HandleKeyRef,
		PreviousHandleKeyRefs: c.PreviousHandleKeyRefs,
		HandleKeyBinding:      c.HandleKeyBinding,
		DefaultBinding:        c.Binding,
		Clock:                 clock,
		ValidatePayload:       validateSealedTokenPayload,
		Label:                 "credential broker",
	}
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
	return c.ledgerConfig(c.Clock).validate()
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

type fallbackRevocationToken struct {
	token     string
	expiresAt time.Time
}

// GitHubAppBroker mints single-repository, lease-bounded GitHub App
// installation tokens from Source.SecretRef credentials and revokes them when
// attempts complete or expire. Raw private keys and AEAD keys are resolved in
// memory only and never logged or returned to callers.
type GitHubAppBroker struct {
	resolver       *Resolver
	apiBaseURL     string
	binding        string
	timeout        time.Duration
	maxBytes       int64
	client         HTTPDoer
	now            func() time.Time
	ledger         *HandleLedger[sealedHandlePayload]
	fallbackMu     sync.Mutex
	fallbackTokens map[string][]fallbackRevocationToken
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
	ledger, err := NewHandleLedger(cfg.ledgerConfig(clock))
	if err != nil {
		return nil, err
	}
	return &GitHubAppBroker{
		resolver:   cfg.Resolver,
		apiBaseURL: strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/"),
		binding:    strings.TrimSpace(cfg.Binding),
		timeout:    cfg.Timeout,
		maxBytes:   cfg.MaxResponseBytes,
		client:     client,
		now:        clock,
		ledger:     ledger,
	}, nil
}

// ValidateHandleKey verifies that the configured handle ledger encryption key
// (and any PreviousHandleKeyRefs) resolves via auth.Resolver and decodes to
// valid 256-bit AES keys.
func (b *GitHubAppBroker) ValidateHandleKey(ctx context.Context) error {
	return b.ledger.ValidateKeys(ctx)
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
