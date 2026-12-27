package auth

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

type dpopReplayKey struct {
	jti        string
	thumbprint string
}

// DPoPReplayCache tracks seen DPoP proof (jti, thumbprint) tuples in bounded
// in-process memory to reject proof replays within the configured TTL window.
type DPoPReplayCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	entries    map[dpopReplayKey]time.Time
}

// NewDPoPReplayCache constructs a bounded in-memory DPoP JTI replay cache.
// Both maxEntries and ttl are Class-C policy parameters and must be positive.
func NewDPoPReplayCache(maxEntries int, ttl time.Duration, now func() time.Time) (*DPoPReplayCache, error) {
	if maxEntries <= 0 {
		return nil, fmt.Errorf("auth: DPoP replay cache max entries must be positive (Class-C policy)")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("auth: DPoP replay cache TTL must be positive (Class-C policy)")
	}
	if now == nil {
		now = time.Now
	}
	return &DPoPReplayCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		now:        now,
		entries:    make(map[dpopReplayKey]time.Time, min(maxEntries, 64)),
	}, nil
}

// CheckAndRecord atomically checks whether (jti, thumbprint) has already been
// seen within the active TTL window. It returns true and records the tuple when
// fresh, or false when the proof is a replay (or inputs are empty).
func (c *DPoPReplayCache) CheckAndRecord(jti, thumbprint string) bool {
	if c == nil {
		return true
	}
	jti = strings.TrimSpace(jti)
	thumbprint = strings.TrimSpace(thumbprint)
	if jti == "" || thumbprint == "" {
		return false
	}
	key := dpopReplayKey{jti: jti, thumbprint: thumbprint}
	now := c.now()
	exp := now.Add(c.ttl)

	c.mu.Lock()
	defer c.mu.Unlock()
	if prevExp, exists := c.entries[key]; exists && now.Before(prevExp) {
		return false
	}
	if len(c.entries) >= c.maxEntries {
		c.pruneLocked(now)
	}
	if len(c.entries) >= c.maxEntries {
		c.evictEarliestLocked()
	}
	c.entries[key] = exp
	return true
}

// Len returns the current number of entries tracked in the replay cache.
func (c *DPoPReplayCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *DPoPReplayCache) pruneLocked(now time.Time) {
	for k, exp := range c.entries {
		if !now.Before(exp) {
			delete(c.entries, k)
		}
	}
}

func (c *DPoPReplayCache) evictEarliestLocked() {
	var (
		found  bool
		minKey dpopReplayKey
		minExp time.Time
	)
	for k, exp := range c.entries {
		if !found || exp.Before(minExp) {
			found, minKey, minExp = true, k, exp
		}
	}
	if found {
		delete(c.entries, minKey)
	}
}
