package auth

import (
	"container/heap"
	"fmt"
	"strings"
	"sync"
	"time"
)

type dpopReplayKey struct {
	jti        string
	thumbprint string
}

type dpopReplayItem struct {
	key dpopReplayKey
	exp time.Time
	idx int
}

type dpopReplayHeap []*dpopReplayItem

func (h dpopReplayHeap) Len() int           { return len(h) }
func (h dpopReplayHeap) Less(i, j int) bool { return h[i].exp.Before(h[j].exp) }
func (h dpopReplayHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].idx = i
	h[j].idx = j
}

func (h *dpopReplayHeap) Push(x any) {
	item, ok := x.(*dpopReplayItem)
	if !ok {
		return
	}
	item.idx = len(*h)
	*h = append(*h, item)
}

func (h *dpopReplayHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.idx = -1
	*h = old[:n-1]
	return item
}

// DPoPReplayCache tracks seen DPoP proof (jti, thumbprint) tuples in bounded
// in-process memory to reject proof replays within the configured TTL window.
type DPoPReplayCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	entries    map[dpopReplayKey]*dpopReplayItem
	order      dpopReplayHeap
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
	initCap := min(maxEntries, 64)
	return &DPoPReplayCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		now:        now,
		entries:    make(map[dpopReplayKey]*dpopReplayItem, initCap),
		order:      make(dpopReplayHeap, 0, initCap),
	}, nil
}

// CheckAndRecord atomically checks whether (jti, thumbprint) has already been
// seen within the active TTL window. It returns true and records the tuple when
// fresh, or false when the proof is a replay, inputs are empty, or the cache is
// full with unexpired entries (fail closed so active proofs are never forgotten).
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
	if item, exists := c.entries[key]; exists {
		if now.Before(item.exp) {
			return false
		}
		item.exp = exp
		heap.Fix(&c.order, item.idx)
		return true
	}
	if len(c.entries) >= c.maxEntries {
		c.pruneLocked(now)
	}
	if len(c.entries) >= c.maxEntries {
		return false
	}
	item := &dpopReplayItem{key: key, exp: exp}
	heap.Push(&c.order, item)
	c.entries[key] = item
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
	for len(c.order) > 0 && !now.Before(c.order[0].exp) {
		if item, ok := heap.Pop(&c.order).(*dpopReplayItem); ok {
			delete(c.entries, item.key)
		}
	}
}
