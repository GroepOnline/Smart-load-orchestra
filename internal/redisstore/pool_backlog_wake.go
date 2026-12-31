package redisstore

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const poolBacklogWakePubSubBufferSize = 32

// PublishPoolCapacityWake broadcasts a lightweight pool capacity wake
// notification via Valkey Pub/Sub so split-plane control instances drain
// queued backlog jobs without waiting for periodic fallback sweeps.
func (s *poolBacklogStore) PublishPoolCapacityWake(ctx context.Context, poolID string) error {
	if err := checkID("pool", poolID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return publishPoolCapacityWake(ctx, s.store.pin, poolID)
}

// SubscribePoolCapacityWakes subscribes to Valkey Pub/Sub pool capacity wake
// notifications. Returns a buffered pool ID channel and a cleanup function.
func (s *poolBacklogStore) SubscribePoolCapacityWakes(ctx context.Context) (<-chan string, func() error, error) {
	c, err := s.store.pin.Cmdable(ctx, PoolBacklogWakePoolsKey())
	if err != nil {
		return nil, nil, err
	}
	psClient, ok := c.(pubSubCapableClient)
	if !ok {
		return nil, nil, fmt.Errorf("redisstore: client does not support Pub/Sub subscriptions")
	}
	sub := psClient.Subscribe(ctx, PoolBacklogWakeChannel())
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, nil, fmt.Errorf("redisstore: subscribe pool capacity wakes: %w", err)
	}
	out := make(chan string, poolBacklogWakePubSubBufferSize)
	go func() {
		defer close(out)
		ch := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, open := <-ch:
				if !open {
					return
				}
				select {
				case out <- msg.Payload:
				default:
				}
			}
		}
	}()
	return out, sub.Close, nil
}

// EmitPoolCapacityWake persists poolID into the durable wake index
// ({tenant:ctl-pool}:idx:backlog:wake) and publishes a lightweight wake
// notification on PoolBacklogWakeChannel(). It requires only +zadd on the wake
// key and +publish on the wake channel, matching the least-privilege acl_exec
// selector.
func EmitPoolCapacityWake(ctx context.Context, slots SlotClientProvider, clock domain.Clock, poolID string) error {
	if slots == nil {
		return fmt.Errorf("%w: nil slot client provider", ErrBadInput)
	}
	if clock == nil {
		return fmt.Errorf("%w: nil clock", ErrBadInput)
	}
	if err := checkID("pool", poolID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key := PoolBacklogWakePoolsKey()
	c, err := slots.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.ZAdd(ctx, key, redis.Z{Score: float64(clock.Now().UTC().UnixMilli()), Member: poolID}).Err(); err != nil {
		return fmt.Errorf("redisstore: signal pool capacity wake %q: %w", poolID, err)
	}
	if err := c.Publish(ctx, PoolBacklogWakeChannel(), poolID).Err(); err != nil {
		return fmt.Errorf("redisstore: publish pool capacity wake %q: %w", poolID, err)
	}
	return nil
}

// NewPoolCapacityWakeFunc returns an OnPoolCapacityWake callback that persists
// the wake entry and publishes the Valkey Pub/Sub wake notification, logging
// any error without failing the caller's node request.
func NewPoolCapacityWakeFunc(slots SlotClientProvider, clock domain.Clock, logger *slog.Logger) func(context.Context, string) {
	return func(ctx context.Context, poolID string) {
		if poolID == "" {
			return
		}
		if err := EmitPoolCapacityWake(ctx, slots, clock, poolID); err != nil && logger != nil {
			logger.WarnContext(ctx, "node: valkey pool capacity wake emit failed", "pool_id", poolID, "error", err)
		}
	}
}

func publishPoolCapacityWake(ctx context.Context, slots SlotClientProvider, poolID string) error {
	c, err := slots.Cmdable(ctx, PoolBacklogWakePoolsKey())
	if err != nil {
		return err
	}
	if err := c.Publish(ctx, PoolBacklogWakeChannel(), poolID).Err(); err != nil {
		return fmt.Errorf("redisstore: publish pool capacity wake %q: %w", poolID, err)
	}
	return nil
}
