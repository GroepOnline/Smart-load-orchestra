package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	sysclock "github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// SessionTokenSourceConfig configures a SessionTokenSource backed by a
// CredentialStore (OS keychain or opt-in file store).
type SessionTokenSourceConfig struct {
	Store       CredentialStore
	Key         string
	RefreshSkew time.Duration
	Timeout     time.Duration
	Component   string
	Version     string
	Client      pkgauth.Doer
	Clock       func() time.Time
	Rand        io.Reader
	DPoPKeyFile string
	DPoPSigner  crypto.Signer
}

// SessionTokenSource supplies Bearer or DPoP-bound access tokens from an
// interactive OAuth 2.1 session persisted in a CredentialStore, refreshing via
// refresh_token when needed and persisting rotated tokens back to the store.
type SessionTokenSource struct {
	store              CredentialStore
	key                string
	refreshSkew        time.Duration
	timeout            time.Duration
	client             pkgauth.Doer
	clock              func() time.Time
	rng                io.Reader
	dpopKeyFile        string
	explicitDPoPSigner crypto.Signer

	mu                     sync.Mutex
	cached                 *SessionCredentials
	refreshAt              time.Time
	persistPending         bool
	invalidatedAccessToken string
	inFlight               *tokenFlight
	recentSecrets          []string
	dpopSigner             crypto.Signer
	dpopThumbprint         string
	tokenDPoPNonce         string
	resourceDPoPNonces     map[string]string
}

const maxRecentSessionSecrets = 64

// NewSessionTokenSource constructs a SessionTokenSource.
func NewSessionTokenSource(cfg SessionTokenSourceConfig) (*SessionTokenSource, error) {
	if cfg.Store == nil {
		return nil, errors.New("auth: session token source requires credential store")
	}
	normKey, err := NormalizeCredentialKey(cfg.Key)
	if err != nil {
		return nil, err
	}
	client, err := resolveTokenHTTPClient(pkgauth.OAuthTokenSourceConfig{
		Client:    cfg.Client,
		Component: cfg.Component,
		Version:   cfg.Version,
	})
	if err != nil {
		return nil, err
	}
	if cfg.DPoPSigner != nil {
		if _, err := JWKThumbprint(cfg.DPoPSigner.Public()); err != nil {
			return nil, err
		}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTokenRequestTimeout
	}
	clock := cfg.Clock
	if clock == nil {
		clock = sysclock.Now
	}
	rng := cfg.Rand
	if rng == nil {
		rng = rand.Reader
	}
	return &SessionTokenSource{
		store:              cfg.Store,
		key:                normKey,
		refreshSkew:        cfg.RefreshSkew,
		timeout:            timeout,
		client:             client,
		clock:              clock,
		rng:                rng,
		dpopKeyFile:        strings.TrimSpace(cfg.DPoPKeyFile),
		explicitDPoPSigner: cfg.DPoPSigner,
	}, nil
}

// Token returns a valid access token from the stored session, refreshing via
// refresh_token when expired or invalidated.
func (s *SessionTokenSource) Token(ctx context.Context) (string, error) {
	now := s.clock()
	s.mu.Lock()
	if s.cached != nil && !s.persistPending && s.cached.AccessToken != "" && now.Before(s.refreshAt) {
		tok := s.cached.AccessToken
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

func (s *SessionTokenSource) runFlight(callerCtx context.Context, flight *tokenFlight) {
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), s.timeout)
	defer cancel()

	tok, err := s.loadOrRefresh(opCtx)

	s.mu.Lock()
	flight.token = tok
	flight.err = err
	s.inFlight = nil
	close(flight.done)
	s.mu.Unlock()
}

func (s *SessionTokenSource) loadOrRefresh(ctx context.Context) (string, error) {
	current, persistPending, err := s.loadCurrentSession(ctx)
	if err != nil {
		return "", err
	}

	if persistPending {
		if err := s.store.Save(ctx, s.key, current); err != nil {
			return "", fmt.Errorf("auth: persist refreshed session: %s", s.redactAll(err.Error(), current.AccessToken, current.RefreshToken, current.DPoPPrivateKey))
		}
		s.mu.Lock()
		s.persistPending = false
		s.mu.Unlock()
	}

	signer, thumbprint, err := s.resolveSessionDPoPSigner(current)
	if err != nil {
		return "", err
	}

	if tok, ok := s.tryUseCurrentSession(current, signer, thumbprint); ok {
		return tok, nil
	}

	if strings.TrimSpace(current.RefreshToken) == "" {
		return "", errors.New("auth: stored session expired and has no refresh_token; run `chef-cli login`")
	}

	refreshed, err := s.refreshSession(ctx, current, signer, thumbprint)
	if err != nil {
		return "", err
	}
	if !strings.EqualFold(refreshed.TokenType, "DPoP") {
		signer = nil
		thumbprint = ""
	}
	cachedCopy := *refreshed
	nextRefreshAt := s.computeRefreshAt(s.clock(), refreshed.ExpiresAt)
	s.mu.Lock()
	s.cached = &cachedCopy
	s.refreshAt = nextRefreshAt
	s.persistPending = true
	s.invalidatedAccessToken = ""
	s.dpopSigner = signer
	s.dpopThumbprint = thumbprint
	s.recordSecretLocked(refreshed.AccessToken)
	s.recordSecretLocked(refreshed.RefreshToken)
	s.recordSecretLocked(refreshed.DPoPPrivateKey)
	s.mu.Unlock()
	if err := s.store.Save(ctx, s.key, refreshed); err != nil {
		return "", fmt.Errorf("auth: persist refreshed session: %s", s.redactAll(err.Error(), refreshed.AccessToken, refreshed.RefreshToken, refreshed.DPoPPrivateKey))
	}
	s.mu.Lock()
	s.persistPending = false
	s.mu.Unlock()
	return refreshed.AccessToken, nil
}

func (s *SessionTokenSource) loadCurrentSession(ctx context.Context) (*SessionCredentials, bool, error) {
	s.mu.Lock()
	if s.persistPending && s.cached != nil {
		copied := *s.cached
		s.mu.Unlock()
		return &copied, true, nil
	}
	s.mu.Unlock()

	loaded, err := s.store.Load(ctx, s.key)
	if err != nil {
		if errors.Is(err, ErrCredentialsNotFound) {
			s.mu.Lock()
			s.cached = nil
			s.refreshAt = time.Time{}
			s.invalidatedAccessToken = ""
			s.dpopSigner = nil
			s.dpopThumbprint = ""
			s.mu.Unlock()
		}
		return nil, false, err
	}
	copied := *loaded
	s.mu.Lock()
	s.recordSecretLocked(copied.AccessToken)
	s.recordSecretLocked(copied.RefreshToken)
	s.recordSecretLocked(copied.DPoPPrivateKey)
	s.mu.Unlock()
	return &copied, false, nil
}

func (s *SessionTokenSource) tryUseCurrentSession(current *SessionCredentials, signer crypto.Signer, thumbprint string) (string, bool) {
	now := s.clock()
	refreshAt := s.computeRefreshAt(now, current.ExpiresAt)
	if current.AccessToken == "" || !now.Before(refreshAt) {
		return "", false
	}
	cachedCopy := *current
	s.mu.Lock()
	if current.AccessToken == s.invalidatedAccessToken {
		s.mu.Unlock()
		return "", false
	}
	s.cached = &cachedCopy
	s.refreshAt = refreshAt
	s.invalidatedAccessToken = ""
	s.dpopSigner = signer
	s.dpopThumbprint = thumbprint
	s.mu.Unlock()
	return current.AccessToken, true
}

func (s *SessionTokenSource) computeRefreshAt(now, expiresAt time.Time) time.Time {
	if expiresAt.IsZero() {
		return now
	}
	ttl := expiresAt.Sub(now)
	if ttl <= 0 {
		return now
	}
	lead := s.refreshSkew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, ttl/5)
	}
	if lead >= ttl {
		return now
	}
	return expiresAt.Add(-lead)
}

type interactiveTokenResponse struct {
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	Scope            string `json:"scope"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

func (s *SessionTokenSource) refreshSession(ctx context.Context, current *SessionCredentials, signer crypto.Signer, thumbprint string) (*SessionCredentials, error) {
	tokenURL, form, err := s.buildRefreshRequest(current)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	initialNonce := s.tokenDPoPNonce
	s.mu.Unlock()

	redact := func(text string, extra ...string) string {
		all := append([]string{current.RefreshToken, current.DPoPPrivateKey}, extra...)
		return s.redactAll(text, all...)
	}
	statusCode, raw, nextNonce, err := postOAuthTokenWithDPoP(ctx, dpopTokenPostConfig{
		client:       s.client,
		tokenURL:     tokenURL,
		form:         form,
		signer:       signer,
		initialNonce: initialNonce,
		now:          s.clock,
		rng:          s.rng,
		opPrefix:     "refresh token",
		redact:       redact,
	})
	if nextNonce != "" {
		s.mu.Lock()
		s.tokenDPoPNonce = nextNonce
		s.mu.Unlock()
	}
	if err != nil {
		return nil, err
	}
	parsed, err := parseInteractiveTokenResponse(statusCode, raw, s.redactAll)
	if err != nil {
		return nil, err
	}
	return s.buildRefreshedCredentials(current, parsed, signer, thumbprint)
}

func (s *SessionTokenSource) buildRefreshRequest(current *SessionCredentials) (string, url.Values, error) {
	normIssuer, err := NormalizeCredentialKey(current.Issuer)
	if err != nil {
		return "", nil, fmt.Errorf("auth: invalid stored session issuer: %w", err)
	}
	if normIssuer != s.key {
		return "", nil, errors.New("auth: stored session issuer does not match credential key")
	}
	tokenURL := s.key + "/oauth/token"
	if err := validateTokenEndpointURL(tokenURL); err != nil {
		return "", nil, err
	}
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {current.ClientID},
		"refresh_token": {current.RefreshToken},
	}
	if current.Resource != "" {
		form.Set("resource", current.Resource)
	}
	if current.Scope != "" {
		form.Set("scope", current.Scope)
	}
	return tokenURL, form, nil
}

func (s *SessionTokenSource) buildRefreshedCredentials(
	current *SessionCredentials,
	parsed *interactiveTokenResponse,
	signer crypto.Signer,
	thumbprint string,
) (*SessionCredentials, error) {
	refreshTok := strings.TrimSpace(parsed.RefreshToken)
	if refreshTok == "" {
		refreshTok = current.RefreshToken
	}
	scope := strings.TrimSpace(parsed.Scope)
	if scope == "" {
		scope = current.Scope
	}
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = strings.TrimSpace(current.TokenType)
	}
	if tokenType == "" {
		tokenType = "Bearer"
	} else if strings.EqualFold(tokenType, "DPoP") {
		tokenType = "DPoP"
	}
	creds := &SessionCredentials{
		Issuer:       s.key,
		ClientID:     current.ClientID,
		AccessToken:  strings.TrimSpace(parsed.AccessToken),
		RefreshToken: refreshTok,
		TokenType:    tokenType,
		ExpiresAt:    s.clock().UTC().Add(clampExpiresIn(parsed.ExpiresIn)),
		Scope:        scope,
		Resource:     current.Resource,
	}
	if strings.EqualFold(tokenType, "DPoP") {
		if signer == nil {
			return nil, errors.New("auth: refresh token returned DPoP token_type without an active DPoP signing key; re-run 'chef-cli login'")
		}
		creds.DPoPPrivateKey = current.DPoPPrivateKey
		creds.DPoPThumbprint = current.DPoPThumbprint
		if creds.DPoPThumbprint == "" {
			creds.DPoPThumbprint = thumbprint
		}
		creds.DPoPKeySource = current.DPoPKeySource
	}
	return creds, nil
}

// Invalidate marks the cached access token as stale when it matches staleToken.
// Returns true when a refresh_token is available so the caller can retry once.
func (s *SessionTokenSource) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cached == nil || s.cached.RefreshToken == "" {
		return false
	}
	if s.cached.AccessToken == staleToken {
		updated := *s.cached
		if !s.persistPending {
			updated.AccessToken = ""
		}
		s.cached = &updated
		s.refreshAt = time.Time{}
		s.invalidatedAccessToken = staleToken
	}
	return true
}

// Redact replaces all observed access and refresh tokens in text with [redacted].
func (s *SessionTokenSource) Redact(text string) string {
	s.mu.Lock()
	secrets := append([]string(nil), s.recentSecrets...)
	s.mu.Unlock()
	return redactValues(text, secrets...)
}

func (s *SessionTokenSource) redactAll(text string, extra ...string) string {
	return redactValues(s.Redact(text), extra...)
}

func (s *SessionTokenSource) recordSecretLocked(secret string) {
	if secret == "" {
		return
	}
	for i, existing := range s.recentSecrets {
		if existing == secret {
			// Move to most-recent position so active tokens are never evicted.
			copy(s.recentSecrets[i:], s.recentSecrets[i+1:])
			s.recentSecrets[len(s.recentSecrets)-1] = secret
			return
		}
	}
	if len(s.recentSecrets) >= maxRecentSessionSecrets {
		copy(s.recentSecrets, s.recentSecrets[1:])
		s.recentSecrets[len(s.recentSecrets)-1] = secret
		return
	}
	s.recentSecrets = append(s.recentSecrets, secret)
}

func parseInteractiveTokenResponse(statusCode int, raw []byte, redact func(string, ...string) string) (*interactiveTokenResponse, error) {
	var parsed interactiveTokenResponse
	decodeErr := json.Unmarshal(raw, &parsed)
	if statusCode < 200 || statusCode >= 300 {
		if decodeErr == nil && parsed.Error != "" {
			errCode := redact(parsed.Error, parsed.AccessToken, parsed.RefreshToken)
			return nil, fmt.Errorf("auth: oauth token endpoint returned HTTP %d (%s)", statusCode, errCode)
		}
		return nil, fmt.Errorf("auth: oauth token endpoint returned HTTP %d", statusCode)
	}
	if decodeErr != nil {
		return nil, errors.New("auth: malformed oauth token response")
	}
	tok := strings.TrimSpace(parsed.AccessToken)
	if tok == "" {
		return nil, errors.New("auth: oauth token response missing access_token")
	}
	if strings.ContainsAny(tok, "\r\n\x00") || strings.ContainsAny(parsed.RefreshToken, "\r\n\x00") {
		return nil, errors.New("auth: oauth token response contains control character")
	}
	if parsed.ExpiresIn <= 0 {
		return nil, errors.New("auth: oauth token response missing positive expires_in")
	}
	return &parsed, nil
}

func clampExpiresIn(seconds int64) time.Duration {
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if seconds > maxExpiresInSeconds {
		return time.Duration(maxExpiresInSeconds) * time.Second
	}
	return time.Duration(seconds) * time.Second
}
