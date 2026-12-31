package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	ilbPolicyStateKey      = "{tenant:ctl-ilb-policy}:ent:state"
	ilbPolicyIndexKey      = "{tenant:ctl-ilb-policy}:idx"
	ilbPolicyRevChan       = "{tenant:ctl-ilb-policy}:rev"
	ilbPolicyCountersPref  = "{tenant:ctl-ilb-policy}:shadow:"
	defaultILBCounterTTL   = 7 * 24 * time.Hour
	ilbPubSubBufferSize    = 32
	ilbCounterMaxDigestLen = 128
)

// ILBPolicyStateKey returns the single-slot durable ILB policy state document key.
func ILBPolicyStateKey() string { return ilbPolicyStateKey }

// ILBPolicyIndexKey returns the single-slot index key for durable ILB policy state.
func ILBPolicyIndexKey() string { return ilbPolicyIndexKey }

// ILBPolicyRevisionChannel returns the canonical Valkey Pub/Sub channel for ILB policy revisions.
func ILBPolicyRevisionChannel() string { return ilbPolicyRevChan }

// ILBPolicyCountersKey returns the single-slot Valkey hash key partitioning
// shadow/canary/active telemetry counters by policy digest and rollout epoch.
// Epoch 0 maps to the legacy digest-only key; positive epochs append :e<epoch>.
func ILBPolicyCountersKey(digest string, epoch int64) (string, error) {
	if epoch < 0 {
		return "", fmt.Errorf("%w: invalid ILB policy epoch %d", ErrKey, epoch)
	}
	if digest == "" || len(digest) > ilbCounterMaxDigestLen {
		return "", fmt.Errorf("%w: invalid ILB policy digest %q", ErrKey, digest)
	}
	for _, r := range digest {
		isHex := (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')
		if !isHex && r != '-' && r != '_' {
			return "", fmt.Errorf("%w: invalid ILB policy digest %q", ErrKey, digest)
		}
	}
	base := ilbPolicyCountersPref + strings.ToLower(digest)
	if epoch == 0 {
		return base, nil
	}
	return base + ":e" + strconv.FormatInt(epoch, 10), nil
}

type ilbPolicyStore struct{ store *EntityStore }

type pubSubCapableClient interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
}

// LoadILBPolicyState reads the singleton durable ILB policy document and its revision.
func (s *ilbPolicyStore) LoadILBPolicyState(ctx context.Context) (json.RawMessage, int64, error) {
	return s.store.loadDoc(ctx, ILBPolicyStateKey())
}

// CreateILBPolicyState initializes the singleton durable ILB policy document (revision 1).
func (s *ilbPolicyStore) CreateILBPolicyState(ctx context.Context, payload json.RawMessage) error {
	return s.store.createDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), "state", payload)
}

// SaveILBPolicyState updates the singleton durable ILB policy document with If-Match CAS.
func (s *ilbPolicyStore) SaveILBPolicyState(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	return s.store.saveDoc(ctx, ILBPolicyStateKey(), ILBPolicyIndexKey(), "state", ifMatch, payload)
}

// IncrILBCounters increments digest-and-epoch-partitioned ILB telemetry counters
// in a single best-effort pipeline within the {tenant:ctl-ilb-policy} slot.
// It intentionally avoids MULTI/EXEC so acl_control and acl_exec stay
// least-privilege without +multi/+exec; callers treat counter writes as
// best-effort and never retry.
func IncrILBCounters(ctx context.Context, slots SlotClientProvider, digest string, epoch int64, deltas map[string]int64) error {
	if slots == nil || len(deltas) == 0 {
		return nil
	}
	key, err := ILBPolicyCountersKey(digest, epoch)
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
	pipe.PExpire(ctx, key, defaultILBCounterTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redisstore: incr ILB counters %q: %w", key, err)
	}
	return nil
}

// IncrILBCounters increments digest-and-epoch-partitioned ILB telemetry counters
// in a single best-effort pipeline within the {tenant:ctl-ilb-policy} slot.
func (s *ilbPolicyStore) IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error {
	return IncrILBCounters(ctx, s.store.pin, digest, epoch, deltas)
}

// LoadILBCounters loads all cluster-aggregated ILB telemetry counters for digest and epoch.
func (s *ilbPolicyStore) LoadILBCounters(ctx context.Context, digest string, epoch int64) (map[string]int64, error) {
	key, err := ILBPolicyCountersKey(digest, epoch)
	if err != nil {
		return nil, err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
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

// PublishILBPolicyUpdate broadcasts an ILB policy revision notification via Valkey Pub/Sub.
func (s *ilbPolicyStore) PublishILBPolicyUpdate(ctx context.Context, payload string) error {
	c, err := s.store.pin.Cmdable(ctx, ILBPolicyStateKey())
	if err != nil {
		return err
	}
	if err := c.Publish(ctx, ILBPolicyRevisionChannel(), payload).Err(); err != nil {
		return fmt.Errorf("redisstore: publish ILB policy update: %w", err)
	}
	return nil
}

// SubscribeILBPolicyUpdates subscribes to Valkey Pub/Sub ILB policy revision notifications.
// Returns a buffered message channel and a cleanup function.
func (s *ilbPolicyStore) SubscribeILBPolicyUpdates(ctx context.Context) (<-chan string, func() error, error) {
	c, err := s.store.pin.Cmdable(ctx, ILBPolicyStateKey())
	if err != nil {
		return nil, nil, err
	}
	psClient, ok := c.(pubSubCapableClient)
	if !ok {
		return nil, nil, fmt.Errorf("redisstore: client does not support Pub/Sub subscriptions")
	}
	sub := psClient.Subscribe(ctx, ILBPolicyRevisionChannel())
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, nil, fmt.Errorf("redisstore: subscribe ILB policy updates: %w", err)
	}
	out := make(chan string, ilbPubSubBufferSize)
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
