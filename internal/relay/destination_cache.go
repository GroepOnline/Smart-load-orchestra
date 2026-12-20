package relay

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

var errDestinationRefreshPanicked = errors.New("relay: destination cache refresh panicked")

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
	refreshTimeout   time.Duration
	load             func(context.Context) ([]domain.WebhookDestination, error)
	now              func() time.Time
	onWaiterAttached func()

	mu        sync.Mutex
	entries   []domain.WebhookDestination
	expiresAt time.Time
	valid     bool
	inflight  *cacheRefresh
}

func newDestinationCache(ttl, refreshTimeout time.Duration, load func(context.Context) ([]domain.WebhookDestination, error), now func() time.Time) *destinationCache {
	if now == nil {
		now = time.Now
	}
	return &destinationCache{
		ttl:            ttl,
		refreshTimeout: refreshTimeout,
		load:           load,
		now:            now,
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
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.refreshTimeout)
		go c.runRefresh(loadCtx, cancel, call)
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

func (c *destinationCache) runRefresh(ctx context.Context, cancel context.CancelFunc, call *cacheRefresh) {
	defer cancel()

	var (
		entries   []domain.WebhookDestination
		err       error
		completed bool
	)
	defer func() {
		c.mu.Lock()
		c.inflight = nil
		switch {
		case !completed:
			call.err = errDestinationRefreshPanicked
		case err == nil:
			cloned := cloneDestinations(entries)
			c.entries = cloned
			c.expiresAt = c.now().Add(c.ttl)
			c.valid = true
			call.entries = cloned
		default:
			call.err = err
		}
		c.mu.Unlock()
		close(call.done)
	}()

	entries, err = c.load(ctx)
	completed = true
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
