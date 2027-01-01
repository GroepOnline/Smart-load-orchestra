package ilbpolicy

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	StateKey               = "{tenant:ctl-ilb-policy}:ent:state"
	IndexKey               = "{tenant:ctl-ilb-policy}:idx"
	RevisionChannel        = "{tenant:ctl-ilb-policy}:rev"
	countersPrefix         = "{tenant:ctl-ilb-policy}:shadow:"
	defaultCounterTTL      = 7 * 24 * time.Hour
	pubSubBufferSize       = 32
	counterMaxDigestLength = 128
)

// SlotCmdableProvider resolves the go-redis Cmdable pinned to a Valkey slot key.
type SlotCmdableProvider interface {
	Cmdable(ctx context.Context, key string) (redis.Cmdable, error)
}

type pubSubCapableClient interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// CountersKey returns the single-slot Valkey hash key partitioning
// shadow/canary/active telemetry counters by policy digest and rollout epoch.
// Epoch 0 maps to the legacy digest-only key; positive epochs append :e<epoch>.
func CountersKey(digest string, epoch int64, errKey error) (string, error) {
	if epoch < 0 {
		return "", fmt.Errorf("%w: invalid ILB policy epoch %d", errKey, epoch)
	}
	if digest == "" || len(digest) > counterMaxDigestLength {
		return "", fmt.Errorf("%w: invalid ILB policy digest %q", errKey, digest)
	}
	for _, r := range digest {
		isHex := (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')
		if !isHex && r != '-' && r != '_' {
			return "", fmt.Errorf("%w: invalid ILB policy digest %q", errKey, digest)
		}
	}
	base := countersPrefix + strings.ToLower(digest)
	if epoch == 0 {
		return base, nil
	}
	return base + ":e" + strconv.FormatInt(epoch, 10), nil
}

// IncrCounters increments digest-and-epoch-partitioned ILB telemetry counters
// in a single best-effort pipeline within the {tenant:ctl-ilb-policy} slot.
func IncrCounters(ctx context.Context, slots SlotCmdableProvider, digest string, epoch int64, deltas map[string]int64, errKey error) error {
	if slots == nil || len(deltas) == 0 {
		return nil
	}
	key, err := CountersKey(digest, epoch, errKey)
	if err != nil {
		return err
	}
	c, err := slots.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	applied := 0
	for field, delta := range deltas {
		if field == "" || delta == 0 {
			continue
		}
		pipe.HIncrBy(ctx, key, field, delta)
		applied++
	}
	if applied == 0 {
		return nil
	}
	pipe.PExpire(ctx, key, defaultCounterTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redisstore: incr ILB counters %q: %w", key, err)
	}
	return nil
}

// LoadCounters loads all cluster-aggregated ILB telemetry counters for digest and epoch.
func LoadCounters(ctx context.Context, slots SlotCmdableProvider, digest string, epoch int64, errKey error) (map[string]int64, error) {
	key, err := CountersKey(digest, epoch, errKey)
	if err != nil {
		return nil, err
	}
	c, err := slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	raw, err := c.HGetAll(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return map[string]int64{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redisstore: load ILB counters %q: %w", key, err)
	}
	out := make(map[string]int64, len(raw))
	for k, v := range raw {
		n, parseErr := strconv.ParseInt(v, 10, 64)
		if parseErr != nil {
			continue
		}
		out[k] = n
	}
	return out, nil
}

// PublishUpdate broadcasts an ILB policy revision notification via Valkey Pub/Sub.
func PublishUpdate(ctx context.Context, slots SlotCmdableProvider, payload string) error {
	c, err := slots.Cmdable(ctx, StateKey)
	if err != nil {
		return err
	}
	if err := c.Publish(ctx, RevisionChannel, payload).Err(); err != nil {
		return fmt.Errorf("redisstore: publish ILB policy update: %w", err)
	}
	return nil
}

// SubscribeUpdates subscribes to Valkey Pub/Sub ILB policy revision notifications.
func SubscribeUpdates(ctx context.Context, slots SlotCmdableProvider) (<-chan string, func() error, error) {
	c, err := slots.Cmdable(ctx, StateKey)
	if err != nil {
		return nil, nil, err
	}
	psClient, ok := c.(pubSubCapableClient)
	if !ok {
		return nil, nil, fmt.Errorf("redisstore: client does not support Pub/Sub subscriptions")
	}
	sub := psClient.Subscribe(ctx, RevisionChannel)
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, nil, fmt.Errorf("redisstore: subscribe ILB policy updates: %w", err)
	}
	out := make(chan string, pubSubBufferSize)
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
