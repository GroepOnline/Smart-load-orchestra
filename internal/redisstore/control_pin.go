package redisstore

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// SlotClientProvider extends DurabilityPin with single-slot read access and
// slot-scoped key scanning.
type SlotClientProvider interface {
	DurabilityPin
	Cmdable(ctx context.Context, key string) (redis.Cmdable, error)
	ScanSlot(ctx context.Context, slotKey, pattern string, count int64) ([]string, error)
}

var (
	_ SlotClientProvider = (*StandalonePin)(nil)
	_ SlotClientProvider = (*ClusterPin)(nil)
)

// Cmdable returns the standalone Redis/Valkey client.
func (p *StandalonePin) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	if p == nil || p.client == nil {
		return nil, fmt.Errorf("%w: nil standalone client", ErrPinConfig)
	}
	return p.client, nil
}

// ScanSlot scans all keys matching pattern on the standalone server.
func (p *StandalonePin) ScanSlot(ctx context.Context, _ string, pattern string, count int64) ([]string, error) {
	if p == nil || p.client == nil {
		return nil, fmt.Errorf("%w: nil standalone client", ErrPinConfig)
	}
	if count < 1 {
		return nil, ErrBadInput
	}
	return scanKeysOnClient(ctx, p.client, pattern, count)
}

// Cmdable returns the cluster client so keyed reads, streams, and pipelines
// use go-redis redirect and failover handling.
func (p *ClusterPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if p == nil || (p.cluster == nil && p.resolver == nil) {
		return nil, fmt.Errorf("%w: nil cluster resolver", ErrPinConfig)
	}
	if key == "" {
		return nil, fmt.Errorf("%w: empty slot key", ErrKey)
	}
	if p.cluster != nil {
		return p.cluster, nil
	}
	master, err := p.resolver.MasterForKey(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
	}
	return master, nil
}

// ScanSlot scans keys matching pattern on the primary owning slotKey's hash
// slot, reloading cluster topology and retrying from cursor 0 if the slot
// primary fails or redirects.
func (p *ClusterPin) ScanSlot(ctx context.Context, slotKey, pattern string, count int64) ([]string, error) {
	if err := p.checkConfigured(); err != nil {
		return nil, err
	}
	if slotKey == "" {
		return nil, fmt.Errorf("%w: empty slot key", ErrKey)
	}
	if count < 1 {
		return nil, ErrBadInput
	}
	maxAttempts := p.maxRedirects()
	var movedAddr, lastAddr string
	for attempt := 0; attempt <= maxAttempts; attempt++ {
		target, cleanup, targetAddr, _, err := p.resolveRunTarget(ctx, slotKey, "", movedAddr, lastAddr)
		if err != nil {
			nextMoved, retry, retryErr := p.handleResolveFailure(ctx, slotKey, lastAddr, err, attempt, maxAttempts)
			if !retry {
				return nil, retryErr
			}
			movedAddr = nextMoved
			continue
		}
		keys, scanErr := scanKeysOnClient(ctx, target, pattern, count)
		closeCleanup(cleanup)
		if scanErr == nil {
			return keys, nil
		}
		nextMoved, retry, finalErr := p.prepareScanRetry(ctx, slotKey, targetAddr, scanErr, attempt, maxAttempts)
		if !retry {
			return nil, finalErr
		}
		lastAddr, movedAddr = targetAddr, nextMoved
	}
	return nil, fmt.Errorf("redisstore: scan slot %q retries exhausted", slotKey)
}

func (p *ClusterPin) prepareScanRetry(ctx context.Context, slotKey, targetAddr string, err error, attempt, maxAttempts int) (movedAddr string, retry bool, finalErr error) {
	if !isClusterReloadError(err) {
		return "", false, err
	}
	if attempt >= maxAttempts || ctx.Err() != nil {
		if ctx.Err() == nil {
			p.reloadState(ctx)
		}
		return "", false, err
	}
	if moved, _, addr := parseRedirectError(err); moved {
		p.reloadState(ctx)
		return addr, true, nil
	}
	if refreshed := p.refreshSlotMaster(ctx, slotKey, targetAddr); refreshed != "" {
		return refreshed, true, nil
	}
	if sleepErr := sleepContext(ctx, p.retryBackoff(attempt)); sleepErr != nil {
		return "", false, sleepErr
	}
	return "", true, nil
}
