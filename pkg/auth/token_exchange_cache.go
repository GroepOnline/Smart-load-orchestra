package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
)

const (
	defaultDelegatedCacheMaxEntries = 64
	defaultDelegatedTokenMaxTTL     = 5 * time.Minute
)

type delegatedCacheEntry struct {
	result    TokenExchangeResult
	refreshAt time.Time
	inserted  time.Time
}

type delegatedTokenCache struct {
	mu         sync.Mutex
	maxEntries int
	entries    map[string]delegatedCacheEntry
}

func newDelegatedTokenCache(maxEntries int) *delegatedTokenCache {
	if maxEntries <= 0 {
		maxEntries = defaultDelegatedCacheMaxEntries
	}
	return &delegatedTokenCache{
		maxEntries: maxEntries,
		entries:    make(map[string]delegatedCacheEntry),
	}
}

func sha256HexString(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func delegatedTokenCacheKey(req TokenExchangeRequest, defaultResource string) string {
	resource := firstNonEmpty(strings.TrimSpace(req.Resource), strings.TrimSpace(defaultResource))
	subjectType := firstNonEmpty(strings.TrimSpace(req.SubjectTokenType), AccessTokenType)
	actorToken := strings.TrimSpace(req.ActorToken)
	actorDigest := ""
	actorType := ""
	if actorToken != "" {
		actorDigest = sha256HexString(actorToken)
		actorType = firstNonEmpty(strings.TrimSpace(req.ActorTokenType), AccessTokenType)
	}
	return sha256HexString(strings.TrimSpace(req.SubjectToken)) + "\x00" +
		subjectType + "\x00" +
		resource + "\x00" +
		strings.TrimSpace(req.Audience) + "\x00" +
		strings.TrimSpace(req.Scope) + "\x00" +
		actorDigest + "\x00" +
		actorType
}

func (c *delegatedTokenCache) get(key string, now, maxRefreshAt time.Time) (TokenExchangeResult, bool) {
	if c == nil {
		return TokenExchangeResult{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return TokenExchangeResult{}, false
	}
	if !maxRefreshAt.IsZero() && entry.refreshAt.After(maxRefreshAt) {
		entry.refreshAt = maxRefreshAt
		c.entries[key] = entry
	}
	if !entry.refreshAt.After(now) {
		delete(c.entries, key)
		return TokenExchangeResult{}, false
	}
	return entry.result, true
}

func (c *delegatedTokenCache) set(key string, res TokenExchangeResult, refreshAt, now time.Time) {
	if c == nil || !refreshAt.After(now) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.entries {
		if !e.refreshAt.After(now) {
			delete(c.entries, k)
		}
	}
	if _, exists := c.entries[key]; !exists {
		for len(c.entries) >= c.maxEntries {
			var oldestKey string
			var oldestTime time.Time
			for k, e := range c.entries {
				if oldestKey == "" || e.inserted.Before(oldestTime) {
					oldestKey = k
					oldestTime = e.inserted
				}
			}
			if oldestKey == "" {
				break
			}
			delete(c.entries, oldestKey)
		}
	}
	c.entries[key] = delegatedCacheEntry{
		result:    res,
		refreshAt: refreshAt,
		inserted:  now,
	}
}

func (c *delegatedTokenCache) invalidate(key, rejectedToken string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return false
	}
	if rejectedToken != "" && entry.result.AccessToken != rejectedToken {
		return false
	}
	delete(c.entries, key)
	return true
}

func effectiveDelegatedRefreshAt(now time.Time, ttl time.Duration, subjectExpiresAt time.Time, skew time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	if ttl > defaultDelegatedTokenMaxTTL {
		ttl = defaultDelegatedTokenMaxTTL
	}
	if !subjectExpiresAt.IsZero() {
		remaining := subjectExpiresAt.Sub(now)
		if remaining <= 0 {
			return time.Time{}
		}
		if remaining < ttl {
			ttl = remaining
		}
	}
	return tokenlifecycle.ComputeRefreshAt(now, now.Add(ttl), skew)
}

// ExchangeTokenCached performs an RFC 8693 Token Exchange with a bounded,
// short-lived in-memory cache keyed by SHA-256(subject_token), target
// resource, audience, and scope, capped by the subject token's remaining TTL.
// It fails closed on exchange errors or expired subject tokens without ever
// falling back to client_credentials.
func (s *OAuthTokenSource) ExchangeTokenCached(
	ctx context.Context,
	req TokenExchangeRequest,
	subjectExpiresAt time.Time,
) (TokenExchangeResult, error) {
	if s == nil {
		return TokenExchangeResult{}, errors.New("auth: oauth token source not configured")
	}
	req = normalizeTokenExchangeRequest(req)
	if req.SubjectToken == "" {
		return TokenExchangeResult{}, errors.New("auth: token exchange requires subject_token")
	}
	now := s.clock()
	cacheKey := delegatedTokenCacheKey(req, s.resource)
	if !subjectExpiresAt.IsZero() && !subjectExpiresAt.After(now) {
		s.delegated.invalidate(cacheKey, "")
		return TokenExchangeResult{}, errors.New("auth: delegated subject token expired")
	}
	var maxRefreshAt time.Time
	if !subjectExpiresAt.IsZero() {
		maxRefreshAt = tokenlifecycle.ComputeRefreshAt(now, subjectExpiresAt, s.refreshSkew)
	}
	if cached, ok := s.delegated.get(cacheKey, now, maxRefreshAt); ok {
		return cached, nil
	}
	res, err := s.ExchangeToken(ctx, req)
	if err != nil {
		return TokenExchangeResult{}, &tokenlifecycle.RedactedError{
			Msg:   s.RedactWithExtra(err.Error(), req.SubjectToken, req.ActorToken),
			Cause: err,
		}
	}
	if strings.TrimSpace(res.AccessToken) == "" {
		return TokenExchangeResult{}, errors.New("auth: token exchange returned empty access_token")
	}
	s.secrets.Record(res.AccessToken)
	issuedAt := s.clock()
	refreshAt := effectiveDelegatedRefreshAt(issuedAt, res.ExpiresIn, subjectExpiresAt, s.refreshSkew)
	if !refreshAt.IsZero() && refreshAt.After(issuedAt) {
		s.delegated.set(cacheKey, res, refreshAt, issuedAt)
	}
	return res, nil
}

// InvalidateExchangedToken evicts a cached exchanged token matching req and
// optional rejectedToken (used on HTTP 401 retry).
func (s *OAuthTokenSource) InvalidateExchangedToken(req TokenExchangeRequest, rejectedToken string) bool {
	if s == nil || s.delegated == nil {
		return false
	}
	req = normalizeTokenExchangeRequest(req)
	return s.delegated.invalidate(delegatedTokenCacheKey(req, s.resource), rejectedToken)
}

// DelegatedTokenSource returns a request-scoped TokenSource adapter that
// exchanges subj via RFC 8693 (never falling back to client_credentials) while
// preserving DPoP proofs, resource DPoP-Nonce retry, 401 invalidation, and
// secret redaction in DoWithAuthRetry.
func (s *OAuthTokenSource) DelegatedTokenSource(subj SubjectTokenContext) TokenSource {
	return &delegatedTokenSource{
		parent: s,
		subj:   subj,
		req: TokenExchangeRequest{
			SubjectToken: subj.Token,
			ActorToken:   subj.ActorToken,
			Resource:     subj.Resource,
			Audience:     subj.Audience,
			Scope:        subj.Scope,
		},
	}
}

type delegatedTokenSource struct {
	parent    *OAuthTokenSource
	subj      SubjectTokenContext
	req       TokenExchangeRequest
	mu        sync.Mutex
	tokenType string
}

func (d *delegatedTokenSource) Token(ctx context.Context) (string, error) {
	res, err := d.parent.ExchangeTokenCached(ctx, d.req, d.subj.ExpiresAt)
	if err != nil {
		return "", err
	}
	d.mu.Lock()
	d.tokenType = res.TokenType
	d.mu.Unlock()
	return res.AccessToken, nil
}

func (d *delegatedTokenSource) Invalidate(staleToken string) bool {
	return d.parent.InvalidateExchangedToken(d.req, staleToken)
}

func (d *delegatedTokenSource) TokenType() string {
	d.mu.Lock()
	tt := d.tokenType
	d.mu.Unlock()
	return tt
}

func (d *delegatedTokenSource) DPoPProof(method, rawURL, accessToken, nonce string) (string, error) {
	return d.parent.DPoPProof(method, rawURL, accessToken, nonce)
}

func (d *delegatedTokenSource) ResourceDPoPNonce(rawURL string) string {
	return d.parent.ResourceDPoPNonce(rawURL)
}

func (d *delegatedTokenSource) RecordResourceDPoPNonce(rawURL, nonce string) {
	d.parent.RecordResourceDPoPNonce(rawURL, nonce)
}

func (d *delegatedTokenSource) Redact(text string) string {
	return d.RedactWithExtra(text)
}

func (d *delegatedTokenSource) RedactWithExtra(text string, extra ...string) string {
	all := make([]string, 0, len(extra)+2)
	all = append(all, extra...)
	if d.subj.Token != "" {
		all = append(all, d.subj.Token)
	}
	if d.subj.ActorToken != "" {
		all = append(all, d.subj.ActorToken)
	}
	return d.parent.RedactWithExtra(text, all...)
}
