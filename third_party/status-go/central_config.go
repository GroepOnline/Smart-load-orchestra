package statussdk

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultCentralConfigTTL is the default cache TTL for resolved central-config snapshots.
	DefaultCentralConfigTTL = 60 * time.Second
	// DefaultWebhookMaxSkew is the default allowed clock skew for Standard Webhooks timestamps.
	DefaultWebhookMaxSkew = 300 * time.Second
)

var (
	centralAppPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`)
	centralEnvPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
)

// CentralConfigResolved is the resolved flat key-value snapshot for one app environment.
type CentralConfigResolved struct {
	App         string         `json:"app"`
	DisplayName string         `json:"displayName"`
	Environment string         `json:"environment"`
	Revision    int            `json:"revision"`
	UpdatedAt   string         `json:"updatedAt"`
	Values      map[string]any `json:"values"`
}

// CentralConfigWebhookEvent is a signed Standard Webhooks invalidation payload emitted by ChefGroep Status.
type CentralConfigWebhookEvent struct {
	Type        string `json:"type"`
	App         string `json:"app"`
	Environment string `json:"environment"`
	Revision    int    `json:"revision"`
}

// BuildCentralConfigResolvedPath validates app and environment and returns the canonical API path.
func BuildCentralConfigResolvedPath(app, environment string) (string, error) {
	if !centralAppPattern.MatchString(app) {
		return "", errors.New("statussdk: invalid central-config app")
	}
	if !centralEnvPattern.MatchString(environment) {
		return "", errors.New("statussdk: invalid central-config environment")
	}
	route := strings.Replace(OpGetCentralConfigAppResolvedPath, "{app}", url.PathEscape(app), 1)
	return route + "?environment=" + url.QueryEscape(environment), nil
}

// GetCentralConfigResolved fetches the resolved central configuration snapshot for app and environment.
// When ifNoneMatch is non-empty and the server responds with 304 Not Modified, notModified is true.
func (c *Client) GetCentralConfigResolved(
	ctx context.Context,
	app string,
	environment string,
	ifNoneMatch string,
) (*CentralConfigResolved, string, bool, error) {
	path, err := BuildCentralConfigResolvedPath(app, environment)
	if err != nil {
		return nil, "", false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, "", false, fmt.Errorf("statussdk: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if trimmed := strings.TrimSpace(ifNoneMatch); trimmed != "" {
		req.Header.Set("If-None-Match", trimmed)
	}

	var token string
	if c.tokenProvider != nil {
		tok, err := c.tokenProvider(ctx)
		if err != nil {
			return nil, "", false, ErrTokenUnavailable
		}
		token = tok
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}

	client := *c.httpClient
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", false, sanitizeTransportError(err, token)
	}
	defer func() { _ = resp.Body.Close() }()

	etag := strings.TrimSpace(resp.Header.Get("ETag"))
	if resp.StatusCode == http.StatusNotModified {
		return nil, etag, true, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", false, &APIError{
			StatusCode: resp.StatusCode,
			Message:    "central-config request failed",
		}
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		return nil, "", false, sanitizeTransportError(err, token)
	}
	if int64(len(raw)) > c.maxBytes {
		return nil, "", false, fmt.Errorf("statussdk: response exceeds max bytes (%d)", c.maxBytes)
	}
	var resolved CentralConfigResolved
	if err := json.Unmarshal(raw, &resolved); err != nil {
		return nil, "", false, errors.New("statussdk: malformed central-config response")
	}
	if err := validateCentralConfigResolved(&resolved, app, environment); err != nil {
		return nil, "", false, err
	}
	return &resolved, etag, false, nil
}

func validateCentralConfigResolved(r *CentralConfigResolved, expectedApp, expectedEnv string) error {
	if r == nil || r.App != expectedApp || r.Environment != expectedEnv || r.Revision < 1 || r.Values == nil {
		return errors.New("statussdk: malformed central-config response")
	}
	if strings.TrimSpace(r.DisplayName) == "" {
		return errors.New("statussdk: malformed central-config response")
	}
	if _, err := time.Parse(time.RFC3339, r.UpdatedAt); err != nil {
		return errors.New("statussdk: malformed central-config response")
	}
	return nil
}

// CentralConfigCache caches resolved snapshots with ETag revalidation and last-known-good continuity.
type CentralConfigCache struct {
	client      *Client
	app         string
	environment string
	ttl         time.Duration
	now         func() time.Time

	mu        sync.RWMutex
	snapshot  *CentralConfigResolved
	etag      string
	expiresAt time.Time
	dirty     bool
}

// CentralConfigCacheOption customizes a CentralConfigCache.
type CentralConfigCacheOption func(*CentralConfigCache)

// WithCacheTTL sets the cache freshness window.
func WithCacheTTL(d time.Duration) CentralConfigCacheOption {
	return func(c *CentralConfigCache) {
		if d > 0 {
			c.ttl = d
		}
	}
}

// WithCacheClock sets a deterministic clock for testing.
func WithCacheClock(fn func() time.Time) CentralConfigCacheOption {
	return func(c *CentralConfigCache) {
		if fn != nil {
			c.now = fn
		}
	}
}

// NewCentralConfigCache creates a fail-closed, last-known-good central-config cache.
func NewCentralConfigCache(client *Client, app, environment string, opts ...CentralConfigCacheOption) (*CentralConfigCache, error) {
	if client == nil {
		return nil, errors.New("statussdk: nil client")
	}
	if _, err := BuildCentralConfigResolvedPath(app, environment); err != nil {
		return nil, err
	}
	cache := &CentralConfigCache{
		client:      client,
		app:         app,
		environment: environment,
		ttl:         DefaultCentralConfigTTL,
		now:         time.Now, //nolint:forbidigo // fallback default clock when caller omits WithCacheClock
		dirty:       true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cache)
		}
	}
	return cache, nil
}

// Get returns a fresh cached snapshot or refreshes from ChefGroep Status.
// During transient API outages it returns the last-known-good snapshot if one exists;
// on cold start it fails closed.
func (c *CentralConfigCache) Get(ctx context.Context) (*CentralConfigResolved, error) {
	c.mu.RLock()
	if !c.dirty && c.snapshot != nil && c.now().Before(c.expiresAt) {
		snap := cloneCentralConfigResolved(c.snapshot)
		c.mu.RUnlock()
		return snap, nil
	}
	c.mu.RUnlock()
	return c.Refresh(ctx)
}

// Refresh forces a conditional GET using the cached ETag.
func (c *CentralConfigCache) Refresh(ctx context.Context) (*CentralConfigResolved, error) {
	c.mu.RLock()
	etag := c.etag
	lkg := c.snapshot
	c.mu.RUnlock()

	resolved, nextEtag, notModified, err := c.client.GetCentralConfigResolved(ctx, c.app, c.environment, etag)
	if err != nil {
		if lkg != nil {
			return cloneCentralConfigResolved(lkg), nil
		}
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if notModified {
		if c.snapshot == nil {
			return nil, errors.New("statussdk: unexpected 304 without cached snapshot")
		}
		if nextEtag != "" {
			c.etag = nextEtag
		}
		c.expiresAt = c.now().Add(c.ttl)
		c.dirty = false
		return cloneCentralConfigResolved(c.snapshot), nil
	}
	c.snapshot = cloneCentralConfigResolved(resolved)
	c.etag = nextEtag
	c.expiresAt = c.now().Add(c.ttl)
	c.dirty = false
	return cloneCentralConfigResolved(c.snapshot), nil
}

// Invalidate marks the cached snapshot dirty so the next Get or Refresh re-fetches immediately.
func (c *CentralConfigCache) Invalidate() {
	c.mu.Lock()
	c.dirty = true
	c.expiresAt = time.Time{}
	c.mu.Unlock()
}

// LastKnownGood returns a copy of the cached snapshot, or nil if none has been loaded yet.
func (c *CentralConfigCache) LastKnownGood() *CentralConfigResolved {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneCentralConfigResolved(c.snapshot)
}

func cloneCentralConfigResolved(src *CentralConfigResolved) *CentralConfigResolved {
	if src == nil {
		return nil
	}
	values := make(map[string]any, len(src.Values))
	maps.Copy(values, src.Values)
	return &CentralConfigResolved{
		App:         src.App,
		DisplayName: src.DisplayName,
		Environment: src.Environment,
		Revision:    src.Revision,
		UpdatedAt:   src.UpdatedAt,
		Values:      values,
	}
}

// VerifyStandardWebhook verifies a Standard Webhooks v1 HMAC-SHA256 signature and decodes
// a CentralConfigWebhookEvent without logging or leaking secrets.
func VerifyStandardWebhook(
	secret string,
	msgID string,
	timestampHeader string,
	signatureHeader string,
	rawBody []byte,
	now time.Time,
	maxSkew time.Duration,
) (*CentralConfigWebhookEvent, error) {
	keyBytes, err := decodeWebhookSecret(secret)
	if err != nil {
		return nil, err
	}
	msgID = strings.TrimSpace(msgID)
	timestampHeader = strings.TrimSpace(timestampHeader)
	if msgID == "" || len(msgID) > 256 {
		return nil, errors.New("statussdk: invalid webhook-id")
	}
	if err := validateWebhookTimestamp(timestampHeader, now, maxSkew); err != nil {
		return nil, err
	}
	if !verifyWebhookHMAC(keyBytes, msgID, timestampHeader, signatureHeader, rawBody) {
		return nil, errors.New("statussdk: invalid webhook signature")
	}
	return decodeCentralConfigWebhookEvent(rawBody)
}

func decodeWebhookSecret(secret string) ([]byte, error) {
	trimmedSecret := strings.TrimSpace(secret)
	if trimmedSecret == "" {
		return nil, errors.New("statussdk: missing webhook signing secret")
	}
	rawKey := strings.TrimPrefix(trimmedSecret, "whsec_")
	keyBytes, err := base64.StdEncoding.DecodeString(rawKey)
	if err != nil || len(keyBytes) == 0 {
		return nil, errors.New("statussdk: invalid webhook signing secret")
	}
	return keyBytes, nil
}

func validateWebhookTimestamp(timestampHeader string, now time.Time, maxSkew time.Duration) error {
	ts, err := strconv.ParseInt(timestampHeader, 10, 64)
	if err != nil || ts <= 0 {
		return errors.New("statussdk: invalid webhook-timestamp")
	}
	if maxSkew <= 0 {
		maxSkew = DefaultWebhookMaxSkew
	}
	maxSkewSec := int64(maxSkew / time.Second)
	nowUnix := now.Unix()
	if nowUnix >= ts {
		if nowUnix-ts > maxSkewSec {
			return errors.New("statussdk: webhook timestamp out of range")
		}
		return nil
	}
	if nowUnix < 0 || ts-nowUnix > maxSkewSec {
		return errors.New("statussdk: webhook timestamp out of range")
	}
	return nil
}

func verifyWebhookHMAC(keyBytes []byte, msgID, timestampHeader, signatureHeader string, rawBody []byte) bool {
	mac := hmac.New(sha256.New, keyBytes)
	_, _ = mac.Write([]byte(msgID))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write([]byte(timestampHeader))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	expected := mac.Sum(nil)

	for token := range strings.FieldsSeq(signatureHeader) {
		version, sig, ok := strings.Cut(token, ",")
		if !ok || version != "v1" || sig == "" || len(sig) > 256 {
			continue
		}
		candidate, decErr := base64.StdEncoding.DecodeString(sig)
		if decErr != nil {
			continue
		}
		if len(candidate) == len(expected) && subtle.ConstantTimeCompare(candidate, expected) == 1 {
			return true
		}
	}
	return false
}

func decodeCentralConfigWebhookEvent(rawBody []byte) (*CentralConfigWebhookEvent, error) {
	var event CentralConfigWebhookEvent
	if err := json.Unmarshal(rawBody, &event); err != nil {
		return nil, errors.New("statussdk: invalid webhook payload")
	}
	if (event.Type != "central_config.updated" && event.Type != "central_config.secret_updated") ||
		!centralAppPattern.MatchString(event.App) ||
		!centralEnvPattern.MatchString(event.Environment) ||
		event.Revision < 1 {
		return nil, errors.New("statussdk: invalid webhook payload")
	}
	return &event, nil
}
