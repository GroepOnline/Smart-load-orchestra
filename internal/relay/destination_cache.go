package relay

import (
	"context"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type cacheRefresh struct {
	done    chan struct{}
	entries []domain.WebhookDestination
	err     error
}

// destinationCache caches scanned WebhookDestination entities for a short
// Class-C TTL and deduplicates concurrent refreshes across all shard goroutines
// so at most one Valkey scan runs per TTL window.
type destinationCache struct {
	ttl  time.Duration
	load func(context.Context) ([]domain.WebhookDestination, error)
	now  func() time.Time

	mu        sync.Mutex
	entries   []domain.WebhookDestination
	expiresAt time.Time
	valid     bool
	inflight  *cacheRefresh
}

func newDestinationCache(ttl time.Duration, load func(context.Context) ([]domain.WebhookDestination, error), now func() time.Time) *destinationCache {
	if now == nil {
		now = time.Now
	}
	return &destinationCache{
		ttl:  ttl,
		load: load,
		now:  now,
	}
}

func (c *destinationCache) Get(ctx context.Context) ([]domain.WebhookDestination, error) {
	c.mu.Lock()
	if c.valid && c.now().Before(c.expiresAt) {
		entries := c.entries
		c.mu.Unlock()
		return entries, nil
	}
	if c.inflight != nil {
		call := c.inflight
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.entries, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &cacheRefresh{done: make(chan struct{})}
	c.inflight = call
	c.mu.Unlock()

	entries, err := c.load(ctx)

	c.mu.Lock()
	c.inflight = nil
	if err == nil {
		c.entries = entries
		c.expiresAt = c.now().Add(c.ttl)
		c.valid = true
	}
	call.entries = entries
	call.err = err
	c.mu.Unlock()
	close(call.done)
	return entries, err
}
