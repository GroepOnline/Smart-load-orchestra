package redisstore

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// SlotClientProvider extends DurabilityPin with single-slot read access routed
// to the primary node owning a key's slot.
type SlotClientProvider interface {
	DurabilityPin
	Cmdable(ctx context.Context, key string) (redis.Cmdable, error)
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

// Cmdable resolves the cluster master owning key's slot.
func (p *ClusterPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if p == nil || p.resolver == nil {
		return nil, fmt.Errorf("%w: nil cluster resolver", ErrPinConfig)
	}
	if key == "" {
		return nil, fmt.Errorf("%w: empty slot key", ErrKey)
	}
	master, err := p.resolver.MasterForKey(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
	}
	return master, nil
}
