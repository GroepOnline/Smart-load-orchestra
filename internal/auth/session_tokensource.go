package auth

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"
)

// SessionTokenSourceConfig configures a TokenSource backed by a cached
// interactive OAuth session on disk.
type SessionTokenSourceConfig struct {
	Store        *SessionStore
	Key          SessionKey
	RefreshSkew  time.Duration
	Timeout      time.Duration
	MaxBodyBytes int64
	Component    string
	Version      string
	Client       Doer
	Clock        func() time.Time
}

// SessionTokenSource serves access tokens from a cached interactive OAuth
// session, proactively refreshing via grant_type=refresh_token when a refresh
// token is present, persisting refreshed sessions atomically, and redacting
// all held tokens from errors and diagnostics.
type SessionTokenSource struct {
	store        *SessionStore
	key          SessionKey
	refreshSkew  time.Duration
	timeout      time.Duration
	maxBodyBytes int64
	client       Doer
	clock        func() time.Time

	mu            sync.Mutex
	loaded        bool
	record        SessionRecord
	refreshAt     time.Time
	inFlight      *tokenFlight
	recentSecrets []string
}

// NewSessionTokenSource constructs a SessionTokenSource for cfg.
func NewSessionTokenSource(cfg SessionTokenSourceConfig) (*SessionTokenSource, error) {
	if cfg.Store == nil {
		return nil, errors.New("auth: session token source requires store")
	}
	normKey := cfg.Key.Normalize()
	if normKey.Issuer == "" || normKey.ClientID == "" {
		return nil, errors.New("auth: session token source requires issuer and client_id")
	}
	doer, err := resolveNoRedirectClient(cfg.Client, cfg.Component, cfg.Version)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultOAuthHTTPTimeout
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultOAuthMaxBodyBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &SessionTokenSource{
		store:        cfg.Store,
		key:          normKey,
		refreshSkew:  cfg.RefreshSkew,
		timeout:      timeout,
		maxBodyBytes: maxBody,
		client:       doer,
		clock:        clock,
	}, nil
}

// Token returns a valid bearer token from the cached session, refreshing it
// via grant_type=refresh_token when expired or within the proactive refresh
// window.
func (s *SessionTokenSource) Token(ctx context.Context) (string, error) {
	now := s.clock()
	s.mu.Lock()
	if !s.loaded {
		if err := s.loadLocked(); err != nil {
			s.mu.Unlock()
			return "", err
		}
	}
	if tok, ok := s.usableTokenLocked(now); ok {
		s.mu.Unlock()
		return tok, nil
	}
	if s.record.RefreshToken == "" {
		s.mu.Unlock()
		return "", errors.New("auth: cached session expired and has no refresh_token; run 'chef-cli login' again")
	}
	if s.inFlight != nil {
		flight := s.inFlight
		s.mu.Unlock()
		return waitTokenFlight(ctx, flight)
	}
	flight := &tokenFlight{done: make(chan struct{})}
	s.inFlight = flight
	rec := s.record
	s.mu.Unlock()

	go s.runRefreshFlight(ctx, rec, flight)
	return waitTokenFlight(ctx, flight)
}

// Invalidate marks staleToken as rejected (e.g. HTTP 401). It returns true
// only when the cached session has a refresh_token capable of minting a new
// access token.
func (s *SessionTokenSource) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.loaded {
		if err := s.loadLocked(); err != nil {
			return false
		}
	}
	if s.record.RefreshToken == "" {
		return false
	}
	if s.record.AccessToken == staleToken {
		s.record.AccessToken = ""
		s.refreshAt = time.Time{}
	}
	return true
}

// Redact replaces any cached or recently seen access_token or refresh_token in
// text with [redacted].
func (s *SessionTokenSource) Redact(text string) string {
	s.mu.Lock()
	secrets := append([]string(nil), s.recentSecrets...)
	s.mu.Unlock()
	return redactValues(text, secrets...)
}

func (s *SessionTokenSource) loadLocked() error {
	rec, err := s.store.Load(s.key)
	if err != nil {
		return err
	}
	s.record = rec
	s.loaded = true
	s.refreshAt = s.computeSessionRefreshAt(rec)
	s.recordSecretLocked(rec.AccessToken)
	s.recordSecretLocked(rec.RefreshToken)
	return nil
}

func (s *SessionTokenSource) usableTokenLocked(now time.Time) (string, bool) {
	if s.record.AccessToken == "" {
		return "", false
	}
	if s.record.RefreshToken == "" {
		if now.Before(s.record.ExpiresAt) {
			return s.record.AccessToken, true
		}
		return "", false
	}
	if now.Before(s.refreshAt) {
		return s.record.AccessToken, true
	}
	return "", false
}

func (s *SessionTokenSource) computeSessionRefreshAt(rec SessionRecord) time.Time {
	if rec.ExpiresAt.IsZero() {
		return time.Time{}
	}
	lifetime := rec.ExpiresAt.Sub(rec.ObtainedAt)
	if lifetime <= 0 {
		lifetime = rec.ExpiresAt.Sub(s.clock())
	}
	if lifetime <= 0 {
		return rec.ExpiresAt
	}
	lead := s.refreshSkew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, lifetime/5)
	}
	if lead >= lifetime {
		return rec.ObtainedAt
	}
	return rec.ExpiresAt.Add(-lead)
}

func (s *SessionTokenSource) runRefreshFlight(callerCtx context.Context, current SessionRecord, flight *tokenFlight) {
	exchangeCtx, cancel := context.WithTimeout(context.WithoutCancel(callerCtx), s.timeout)
	defer cancel()

	updated, err := s.refreshSession(exchangeCtx, current)

	s.mu.Lock()
	if err == nil {
		s.record = updated
		s.loaded = true
		s.refreshAt = s.computeSessionRefreshAt(updated)
		s.recordSecretLocked(updated.AccessToken)
		s.recordSecretLocked(updated.RefreshToken)
		flight.token = updated.AccessToken
	}
	flight.err = err
	s.inFlight = nil
	close(flight.done)
	s.mu.Unlock()
}

func (s *SessionTokenSource) refreshSession(ctx context.Context, current SessionRecord) (SessionRecord, error) {
	if err := validateOptionalOAuthURL(current.TokenEndpoint, "token_endpoint", true); err != nil {
		return SessionRecord{}, err
	}
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {current.RefreshToken},
		"client_id":     {current.ClientID},
	}
	if current.Resource != "" {
		form.Set("resource", current.Resource)
	}
	statusCode, raw, err := postOAuthForm(ctx, s.client, current.TokenEndpoint, form, s.maxBodyBytes, current.RefreshToken, current.AccessToken)
	if err != nil {
		return SessionRecord{}, err
	}
	parsed, expiresIn, err := parseInteractiveTokenResponse(statusCode, raw, current.RefreshToken, current.AccessToken)
	if err != nil {
		return SessionRecord{}, err
	}
	now := s.clock().UTC()
	updated := current
	updated.AccessToken = parsed.AccessToken
	if parsed.RefreshToken != "" {
		updated.RefreshToken = parsed.RefreshToken
	}
	if parsed.TokenType != "" {
		updated.TokenType = parsed.TokenType
	}
	if parsed.Scope != "" {
		updated.Scope = parsed.Scope
	}
	updated.ObtainedAt = now
	updated.ExpiresAt = now.Add(expiresIn)

	if saveErr := s.store.Save(updated); saveErr != nil {
		return SessionRecord{}, fmt.Errorf("auth: persist refreshed session: %w", saveErr)
	}
	return updated, nil
}

func (s *SessionTokenSource) recordSecretLocked(secret string) {
	if secret == "" {
		return
	}
	for _, existing := range s.recentSecrets {
		if existing == secret {
			return
		}
	}
	const maxRememberedSecrets = 8
	if len(s.recentSecrets) >= maxRememberedSecrets {
		s.recentSecrets = append(s.recentSecrets[1:], secret)
		return
	}
	s.recentSecrets = append(s.recentSecrets, secret)
}
