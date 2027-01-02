// Package tokenlifecycle provides shared single-flight token fetch
// coordination, proactive refresh-window calculation, compare-and-invalidate
// token caching, bounded LRU secret redaction, endpoint URL validation, and
// OAuth expires_in clamping for pkg/auth and internal/auth.
package tokenlifecycle

import (
	"context"
	"errors"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultRefreshLeadCap = 30 * time.Second

type flight struct {
	done  chan struct{}
	token string
	err   error
}

// SingleFlight deduplicates concurrent token fetches while detaching
// execution from any single caller's cancellation.
type SingleFlight struct {
	mu       sync.Mutex
	inFlight *flight
}

// Do executes fn at most once for concurrent callers. The shared fetch runs
// with context.WithoutCancel(ctx) bounded by timeout (when positive), while
// each waiting caller may independently cancel via ctx.Done().
func (g *SingleFlight) Do(ctx context.Context, timeout time.Duration, fn func(context.Context) (string, error)) (string, error) {
	g.mu.Lock()
	if g.inFlight != nil {
		f := g.inFlight
		g.mu.Unlock()
		return waitFlight(ctx, f)
	}
	f := &flight{done: make(chan struct{})}
	g.inFlight = f
	g.mu.Unlock()

	go g.run(ctx, timeout, f, fn)
	return waitFlight(ctx, f)
}

func (g *SingleFlight) run(callerCtx context.Context, timeout time.Duration, f *flight, fn func(context.Context) (string, error)) {
	opCtx := context.WithoutCancel(callerCtx)
	var cancel context.CancelFunc
	if timeout > 0 {
		opCtx, cancel = context.WithTimeout(opCtx, timeout)
		defer cancel()
	}

	tok, err := fn(opCtx)

	g.mu.Lock()
	f.token = tok
	f.err = err
	g.inFlight = nil
	close(f.done)
	g.mu.Unlock()
}

func waitFlight(ctx context.Context, f *flight) (string, error) {
	select {
	case <-f.done:
		return f.token, f.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

type cacheEntry struct {
	token     string
	refreshAt time.Time
}

// Cache holds a cached bearer token and its proactive refresh instant with
// lock-free reads and concurrency-safe compare-and-invalidate clearing.
type Cache struct {
	mu    sync.Mutex
	entry atomic.Pointer[cacheEntry]
}

// Get returns the cached token if present and now is before refreshAt.
func (c *Cache) Get(now time.Time) (string, bool) {
	e := c.entry.Load()
	if e != nil && e.token != "" && now.Before(e.refreshAt) {
		return e.token, true
	}
	return "", false
}

// Store records token and its proactive refresh instant.
func (c *Cache) Store(token string, refreshAt time.Time) {
	c.mu.Lock()
	if token == "" {
		c.entry.Store(nil)
	} else {
		c.entry.Store(&cacheEntry{token: token, refreshAt: refreshAt})
	}
	c.mu.Unlock()
}

// Invalidate clears the cached token only if it still matches staleToken,
// preventing concurrent 401 responses from triggering a refresh storm. It
// returns false for an empty staleToken and true otherwise.
func (c *Cache) Invalidate(staleToken string) bool {
	if staleToken == "" {
		return false
	}
	c.mu.Lock()
	if e := c.entry.Load(); e != nil && e.token == staleToken {
		c.entry.Store(nil)
	}
	c.mu.Unlock()
	return true
}

// ComputeRefreshAt returns the instant at which a cached token should be
// proactively refreshed. It returns now when expiresAt is zero, when the
// remaining TTL is non-positive, or when the effective refresh lead meets or
// exceeds TTL. When skew <= 0, the lead defaults to min(30s, ttl/5).
func ComputeRefreshAt(now, expiresAt time.Time, skew time.Duration) time.Time {
	if expiresAt.IsZero() {
		return now
	}
	ttl := expiresAt.Sub(now)
	if ttl <= 0 {
		return now
	}
	lead := skew
	if lead <= 0 {
		lead = min(defaultRefreshLeadCap, ttl/5)
	}
	if lead >= ttl {
		return now
	}
	return expiresAt.Add(-lead)
}

// ClampExpiresIn converts an OAuth expires_in seconds value into a
// time.Duration without int64 overflow, returning 0 for non-positive inputs.
func ClampExpiresIn(seconds int64) time.Duration {
	if seconds <= 0 {
		return 0
	}
	const maxExpiresInSeconds = math.MaxInt64 / int64(time.Second)
	if seconds > maxExpiresInSeconds {
		return time.Duration(maxExpiresInSeconds) * time.Second
	}
	return time.Duration(seconds) * time.Second
}

// ValidateEndpointURL validates that raw is an http(s) URL with a non-empty
// host, no leading/trailing whitespace, and no userinfo.
func ValidateEndpointURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("auth: oauth token URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil || raw != strings.TrimSpace(raw) || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("auth: oauth token URL must be a valid http(s) URL without userinfo")
	}
	return nil
}

// SecretRing is a concurrency-safe bounded LRU ring of observed secrets plus
// optional static secrets, supporting single-pass redaction with [redacted].
type SecretRing struct {
	static   []string
	capacity int

	mu     sync.Mutex
	recent []string
}

// NewSecretRing constructs a SecretRing with the given dynamic LRU capacity
// and optional immutable static secrets.
func NewSecretRing(capacity int, static ...string) *SecretRing {
	if capacity < 0 {
		capacity = 0
	}
	var staticCopy []string
	for _, s := range static {
		if s != "" {
			staticCopy = append(staticCopy, s)
		}
	}
	return &SecretRing{
		static:   staticCopy,
		capacity: capacity,
	}
}

// Record inserts secret into the most-recent LRU slot, moving it to the end
// when already present and evicting the least-recently observed secret when at
// capacity. Empty secrets are ignored.
func (r *SecretRing) Record(secret string) {
	if r == nil || secret == "" || r.capacity <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, existing := range r.recent {
		if existing == secret {
			copy(r.recent[i:], r.recent[i+1:])
			r.recent[len(r.recent)-1] = secret
			return
		}
	}
	if len(r.recent) >= r.capacity {
		copy(r.recent, r.recent[1:])
		r.recent[len(r.recent)-1] = secret
		return
	}
	r.recent = append(r.recent, secret)
}

// Redact replaces all static secrets, remembered LRU secrets, and extra
// secrets in text with [redacted] in a single pass.
func (r *SecretRing) Redact(text string, extra ...string) string {
	if r == nil {
		return RedactValues(text, extra...)
	}
	r.mu.Lock()
	secrets := make([]string, 0, len(r.static)+len(r.recent)+len(extra))
	secrets = append(secrets, r.static...)
	secrets = append(secrets, r.recent...)
	r.mu.Unlock()
	secrets = append(secrets, extra...)
	return RedactValues(text, secrets...)
}

// RedactValues replaces every non-empty secret in text with [redacted] in a
// single pass so replacement markers are never re-scanned.
func RedactValues(text string, secrets ...string) string {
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

// RedactedError wraps an underlying error with a redacted message while
// preserving errors.Is and errors.As unwrapping.
type RedactedError struct {
	Msg   string
	Cause error
}

// Error returns the redacted error message.
func (e *RedactedError) Error() string { return e.Msg }

// Unwrap returns the underlying error cause.
func (e *RedactedError) Unwrap() error { return e.Cause }
