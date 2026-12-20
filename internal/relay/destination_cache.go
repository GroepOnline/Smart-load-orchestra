package relay

import (
	"context"
	"slices"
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
	ttl              time.Duration
	load             func(context.Context) ([]domain.WebhookDestination, error)
	now              func() time.Time
	onWaiterAttached func()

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
		entries := cloneDestinations(c.entries)
		c.mu.Unlock()
		return entries, nil
	}
	call := c.inflight
	var onWaiter func()
	if call == nil {
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		call = &cacheRefresh{done: make(chan struct{})}
		c.inflight = call
		loadCtx := context.WithoutCancel(ctx)
		go c.runRefresh(loadCtx, call)
	} else {
		onWaiter = c.onWaiterAttached
	}
	c.mu.Unlock()
	if onWaiter != nil {
		onWaiter()
	}

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return cloneDestinations(call.entries), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *destinationCache) runRefresh(ctx context.Context, call *cacheRefresh) {
	entries, err := c.load(ctx)

	c.mu.Lock()
	c.inflight = nil
	if err == nil {
		cloned := cloneDestinations(entries)
		c.entries = cloned
		c.expiresAt = c.now().Add(c.ttl)
		c.valid = true
		call.entries = cloned
	} else {
		call.err = err
	}
	c.mu.Unlock()
	close(call.done)
}

func cloneDestinations(src []domain.WebhookDestination) []domain.WebhookDestination {
	if src == nil {
		return nil
	}
	out := make([]domain.WebhookDestination, len(src))
	for i, dest := range src {
		dest.SecretRefs = slices.Clone(dest.SecretRefs)
		dest.EventTypes = slices.Clone(dest.EventTypes)
		out[i] = dest
	}
	return out
}
