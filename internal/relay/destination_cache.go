package relay

import (
	"context"
	"errors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"maps"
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

// destinationCache deduplicates concurrent destination refreshes while in
// flight across all shard goroutines and caches successful WebhookDestination
// scans for the configured Class-C TTL. Transient scan errors are intentionally
// not cached so subsequent poll cycles can recover immediately.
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
		now = clock.Now
	}
	return &destinationCache{
		ttl:            ttl,
		refreshTimeout: refreshTimeout,
		load:           load,
		now:            now,
	}
}

func (c *destinationCache) Get(ctx context.Context) ([]domain.WebhookDestination, error) {
	entries, err := c.getReadOnly(ctx)
	if err != nil {
		return nil, err
	}
	return cloneDestinations(entries), nil
}

func (c *destinationCache) getReadOnly(ctx context.Context) ([]domain.WebhookDestination, error) {
	c.mu.Lock()
	if c.valid && c.now().Before(c.expiresAt) {
		entries := c.entries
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
		return call.entries, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *destinationCache) runRefresh(parentCtx context.Context, call *cacheRefresh) {
	ctx, cancel := context.WithTimeout(parentCtx, c.refreshTimeout)
	defer cancel()

	var (
		entries   []domain.WebhookDestination
		err       error
		completed bool
	)
	defer func() {
		r := recover()
		c.mu.Lock()
		c.inflight = nil
		switch {
		case r != nil || !completed:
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
		if dest.Auth != nil {
			cp := *dest.Auth
			dest.Auth = &cp
		}
		if dest.Headers != nil {
			dest.Headers = maps.Clone(dest.Headers)
		}
		if dest.SecretHeaders != nil {
			dest.SecretHeaders = maps.Clone(dest.SecretHeaders)
		}
		if dest.Connector != nil {
			cp := *dest.Connector
			cp.Target = maps.Clone(dest.Connector.Target)
			cp.FieldMap = maps.Clone(dest.Connector.FieldMap)
			dest.Connector = &cp
		}
		out[i] = dest
	}
	return out
}
