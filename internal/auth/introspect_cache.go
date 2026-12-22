package auth

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// TokenRevocationChecker reports whether a token identified solely by its
// SHA-256 digest has been marked revoked in an external store (for example
// Valkey). Returning an error causes the cache to fail safe by evicting the
// entry and forcing live introspection.
type TokenRevocationChecker interface {
	IsRevoked(ctx context.Context, digest [sha256.Size]byte) (bool, error)
}

// TokenRevocationCheckerFunc adapts a function to TokenRevocationChecker.
type TokenRevocationCheckerFunc func(ctx context.Context, digest [sha256.Size]byte) (bool, error)

// IsRevoked implements TokenRevocationChecker.
func (f TokenRevocationCheckerFunc) IsRevoked(ctx context.Context, digest [sha256.Size]byte) (bool, error) {
	return f(ctx, digest)
}

// TokenDigest returns the SHA-256 digest of a raw bearer token so caches and
// revocation stores never retain raw credentials.
func TokenDigest(token string) [sha256.Size]byte {
	return sha256.Sum256([]byte(token))
}

// TokenDigestHex formats a SHA-256 token digest as lowercase hexadecimal.
func TokenDigestHex(digest [sha256.Size]byte) string {
	return hex.EncodeToString(digest[:])
}

// IntrospectionCacheConfig configures a bounded, short-TTL positive
// introspection cache. Class-C policy fields (TTL, MaxEntries) are injected by
// the caller rather than defaulted in code.
type IntrospectionCacheConfig struct {
	// TTL bounds how long a positive introspection result may be reused.
	TTL time.Duration
	// MaxEntries bounds the number of cached token digests with deterministic
	// LRU eviction.
	MaxEntries int
	// Now returns the current time; nil uses time.Now.
	Now func() time.Time
	// Revocations is an optional external revocation checker (e.g. Valkey
	// prefix lookup) consulted on cache hits to evict entries before TTL expiry.
	Revocations TokenRevocationChecker
}

type cachedIntrospectionEntry struct {
	digest    [sha256.Size]byte
	principal *Principal
	expiresAt time.Time
}

// IntrospectionCache is a concurrency-safe, bounded positive introspection
// cache keyed strictly by SHA-256 digest of the raw bearer token.
type IntrospectionCache struct {
	ttl         time.Duration
	maxEntries  int
	now         func() time.Time
	revocations TokenRevocationChecker

	mu      sync.Mutex
	order   *list.List
	entries map[[sha256.Size]byte]*list.Element
}

// NewIntrospectionCache validates cfg and returns an empty bounded cache.
func NewIntrospectionCache(cfg IntrospectionCacheConfig) (*IntrospectionCache, error) {
	if cfg.TTL <= 0 {
		return nil, fmt.Errorf("auth: introspection cache TTL must be positive")
	}
	if cfg.MaxEntries <= 0 {
		return nil, fmt.Errorf("auth: introspection cache max entries must be positive")
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &IntrospectionCache{
		ttl:         cfg.TTL,
		maxEntries:  cfg.MaxEntries,
		now:         now,
		revocations: cfg.Revocations,
		order:       list.New(),
		entries:     make(map[[sha256.Size]byte]*list.Element),
	}, nil
}

// Get returns a cloned cached positive Principal when present, unexpired, and
// not invalidated by the optional revocation checker.
func (c *IntrospectionCache) Get(ctx context.Context, token string) (*Principal, bool) {
	if c == nil || token == "" {
		return nil, false
	}
	digest := TokenDigest(token)
	principal, ok := c.lookupLocal(digest)
	if !ok {
		return nil, false
	}
	if c.revocations != nil {
		revoked, err := c.revocations.IsRevoked(ctx, digest)
		if err != nil || revoked {
			c.EvictDigest(digest)
			return nil, false
		}
	}
	return principal, true
}

func (c *IntrospectionCache) lookupLocal(digest [sha256.Size]byte) (*Principal, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[digest]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*cachedIntrospectionEntry)
	if !entry.expiresAt.After(c.now()) {
		c.order.Remove(elem)
		delete(c.entries, digest)
		return nil, false
	}
	c.order.MoveToFront(elem)
	return clonePrincipal(entry.principal), true
}

// Set caches a positive introspection Principal keyed by SHA-256(token) until
// the shorter of now+TTL and principal.ExpiresAt.
func (c *IntrospectionCache) Set(token string, p *Principal) {
	if c == nil || token == "" || p == nil {
		return
	}
	now := c.now()
	expiresAt := now.Add(c.ttl)
	if !p.ExpiresAt.IsZero() && p.ExpiresAt.Before(expiresAt) {
		expiresAt = p.ExpiresAt
	}
	if !expiresAt.After(now) {
		return
	}
	digest := TokenDigest(token)
	cloned := clonePrincipal(p)

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[digest]; ok {
		entry := elem.Value.(*cachedIntrospectionEntry)
		entry.principal = cloned
		entry.expiresAt = expiresAt
		c.order.MoveToFront(elem)
		return
	}
	for len(c.entries) >= c.maxEntries {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		oldEntry := oldest.Value.(*cachedIntrospectionEntry)
		c.order.Remove(oldest)
		delete(c.entries, oldEntry.digest)
	}
	entry := &cachedIntrospectionEntry{
		digest:    digest,
		principal: cloned,
		expiresAt: expiresAt,
	}
	c.entries[digest] = c.order.PushFront(entry)
}

// Evict removes the cached entry for token, if present.
func (c *IntrospectionCache) Evict(token string) {
	if c == nil || token == "" {
		return
	}
	c.EvictDigest(TokenDigest(token))
}

// EvictDigest removes the cached entry for a SHA-256 token digest, if present.
func (c *IntrospectionCache) EvictDigest(digest [sha256.Size]byte) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[digest]; ok {
		c.order.Remove(elem)
		delete(c.entries, digest)
	}
}

// Len returns the current number of entries held in the cache.
func (c *IntrospectionCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func clonePrincipal(p *Principal) *Principal {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Audience = slices.Clone(p.Audience)
	cp.Scopes = slices.Clone(p.Scopes)
	return &cp
}

// IsHighImpactNodeRoute reports whether r targets a sensitive node-plane route
// that must bypass the positive introspection cache and perform live
// introspection:
//   - POST /v1/node/attempts/{attId}/credentials
//   - POST /v1/node/attempts/{attId}/artifacts/presign
//   - POST /v1/node/{sysId}/ws-ticket (IssueNodeTicket)
//   - POST /v1/node/{sysId}/ticket
func IsHighImpactNodeRoute(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return true
	}
	if r.Method != http.MethodPost {
		return false
	}
	cleaned := path.Clean(r.URL.Path)
	parts := strings.Split(strings.TrimPrefix(cleaned, "/"), "/")
	if len(parts) < 4 || parts[0] != "v1" || parts[1] != "node" {
		return false
	}
	return isHighImpactNodeSegments(parts[2:])
}

func isHighImpactNodeSegments(tail []string) bool {
	switch len(tail) {
	case 2:
		return tail[0] != "" && (tail[1] == "ws-ticket" || tail[1] == "ticket")
	case 3:
		return tail[0] == "attempts" && tail[1] != "" && tail[2] == "credentials"
	case 4:
		return tail[0] == "attempts" && tail[1] != "" && tail[2] == "artifacts" && tail[3] == "presign"
	default:
		return false
	}
}
