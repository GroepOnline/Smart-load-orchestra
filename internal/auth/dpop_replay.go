package auth

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

// DPoPReplayOutcome classifies the result of an atomic DPoP replay check.
type DPoPReplayOutcome uint8

const (
	// DPoPReplayFresh indicates the (jti, thumbprint) tuple was unseen and recorded.
	DPoPReplayFresh DPoPReplayOutcome = iota
	// DPoPReplayDuplicate indicates the (jti, thumbprint) tuple was already seen within the active window.
	DPoPReplayDuplicate
	// DPoPReplayCapacityExceeded indicates a bounded local replay cache is full with unexpired entries.
	DPoPReplayCapacityExceeded
	// DPoPReplayUnavailable indicates the backing replay store could not be reached or timed out.
	DPoPReplayUnavailable
)

// DPoPReplayStore atomically checks and records DPoP proof (jti, thumbprint)
// tuples to block RFC 9449 proof replays within the configured TTL window.
type DPoPReplayStore interface {
	CheckAndRecord(ctx context.Context, jti, thumbprint string) (DPoPReplayOutcome, error)
}

var _ DPoPReplayStore = (*DPoPReplayCache)(nil)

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

func (h *dpopReplayHeap) push(item *dpopReplayItem) {
	item.idx = len(*h)
	*h = append(*h, item)
	h.siftUp(item.idx)
}

func (h *dpopReplayHeap) popMin() *dpopReplayItem {
	s := *h
	n := len(s) - 1
	minItem := s[0]
	last := s[n]
	s[n] = nil
	s = s[:n]
	*h = s
	minItem.idx = -1
	if n > 0 {
		s[0] = last
		last.idx = 0
		h.siftDown(0)
	}
	return minItem
}

func (h *dpopReplayHeap) fix(i int) {
	if !h.siftDown(i) {
		h.siftUp(i)
	}
}

func (h dpopReplayHeap) siftUp(i int) {
	item := h[i]
	for i > 0 {
		parent := (i - 1) / 2
		if !item.exp.Before(h[parent].exp) {
			break
		}
		h[i] = h[parent]
		h[i].idx = i
		i = parent
	}
	h[i] = item
	item.idx = i
}

func (h dpopReplayHeap) siftDown(i int) bool {
	start := i
	n := len(h)
	item := h[i]
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && h[right].exp.Before(h[left].exp) {
			smallest = right
		}
		if !h[smallest].exp.Before(item.exp) {
			break
		}
		h[i] = h[smallest]
		h[i].idx = i
		i = smallest
	}
	h[i] = item
	item.idx = i
	return i > start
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
	free       []*dpopReplayItem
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
		now = clock.Now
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
// seen within the active TTL window. It returns DPoPReplayFresh when fresh,
// DPoPReplayDuplicate when already seen, DPoPReplayCapacityExceeded when the
// bounded cache is full with unexpired entries (fail closed so active proofs
// are never forgotten), or an error when inputs are empty.
func (c *DPoPReplayCache) CheckAndRecord(_ context.Context, jti, thumbprint string) (DPoPReplayOutcome, error) {
	if c == nil {
		return DPoPReplayFresh, nil
	}
	jti = strings.TrimSpace(jti)
	thumbprint = strings.TrimSpace(thumbprint)
	if jti == "" || thumbprint == "" {
		return DPoPReplayUnavailable, fmt.Errorf("%w: empty jti or thumbprint", ErrInvalidDPoPProof)
	}
	key := dpopReplayKey{jti: jti, thumbprint: thumbprint}
	now := c.now()
	exp := now.Add(c.ttl)

	c.mu.Lock()
	defer c.mu.Unlock()
	if item, exists := c.entries[key]; exists {
		if now.Before(item.exp) {
			return DPoPReplayDuplicate, nil
		}
		item.exp = exp
		c.order.fix(item.idx)
		return DPoPReplayFresh, nil
	}
	if len(c.entries) >= c.maxEntries {
		c.pruneLocked(now)
	}
	if len(c.entries) >= c.maxEntries {
		return DPoPReplayCapacityExceeded, nil
	}
	item := c.allocItemLocked(key, exp)
	c.order.push(item)
	c.entries[key] = item
	return DPoPReplayFresh, nil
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

func (c *DPoPReplayCache) allocItemLocked(key dpopReplayKey, exp time.Time) *dpopReplayItem {
	if n := len(c.free); n > 0 {
		item := c.free[n-1]
		c.free[n-1] = nil
		c.free = c.free[:n-1]
		item.key = key
		item.exp = exp
		return item
	}
	return &dpopReplayItem{key: key, exp: exp}
}

func (c *DPoPReplayCache) pruneLocked(now time.Time) {
	for len(c.order) > 0 && !now.Before(c.order[0].exp) {
		item := c.order.popMin()
		delete(c.entries, item.key)
		item.key = dpopReplayKey{}
		if len(c.free) < c.maxEntries {
			c.free = append(c.free, item)
		}
	}
}
