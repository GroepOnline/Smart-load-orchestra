package webhook

import (
	"context"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// DLQRetentionConfig bounds per-subscription webhook dead-letter depth and age.
// Zero values disable the corresponding bound (used only in low-level tests;
// production control-plane config requires positive limits).
type DLQRetentionConfig struct {
	MaxAge     time.Duration
	MaxEntries int64
}

// Validate checks that DLQ retention bounds are non-negative.
func (c DLQRetentionConfig) Validate() error {
	if c.MaxAge < 0 {
		return fmt.Errorf("webhook: dlq max age must be non-negative")
	}
	if c.MaxEntries < 0 {
		return fmt.Errorf("webhook: dlq max entries must be non-negative")
	}
	return nil
}

func (c DLQRetentionConfig) enabled() bool {
	return c.MaxAge > 0 || c.MaxEntries > 0
}

func (c DLQRetentionConfig) cutoffTimestamp(now time.Time) string {
	if c.MaxAge <= 0 {
		return ""
	}
	return now.UTC().Add(-c.MaxAge).Format("2006-01-02T15:04:05.000000000Z")
}

// DeadLetterQueueOption configures optional retention, clock, logging, and
// eviction metrics on NewRedisDeadLetterQueue.
type DeadLetterQueueOption func(*redisDeadLetterQueue) error

// WithDLQQueueRetention configures atomic per-subscription depth and age caps
// enforced during Put.
func WithDLQQueueRetention(cfg DLQRetentionConfig) DeadLetterQueueOption {
	return func(q *redisDeadLetterQueue) error {
		if err := cfg.Validate(); err != nil {
			return err
		}
		q.retention = cfg
		return nil
	}
}

// WithDLQQueueClock injects the clock used to compute age-based cutoff
// timestamps during Put.
func WithDLQQueueClock(now func() time.Time) DeadLetterQueueOption {
	return func(q *redisDeadLetterQueue) error {
		if now != nil {
			q.now = now
		}
		return nil
	}
}

// WithDLQQueueLogger attaches a structured logger for DLQ eviction events.
func WithDLQQueueLogger(logger *slog.Logger) DeadLetterQueueOption {
	return func(q *redisDeadLetterQueue) error {
		q.logger = logger
		return nil
	}
}

// WithDLQQueueEvictionObserver registers a callback invoked whenever Put
// atomically evicts one or more expired or excess dead-letter entries.
func WithDLQQueueEvictionObserver(fn func(subID string, evicted int64)) DeadLetterQueueOption {
	return func(q *redisDeadLetterQueue) error {
		q.onEvict = fn
		return nil
	}
}

// WithDLQRetention configures atomic per-subscription DLQ depth and age caps
// on SubscriptionDispatcher.
func WithDLQRetention(cfg DLQRetentionConfig) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if err := cfg.Validate(); err != nil {
			return err
		}
		d.dlqRetention = cfg
		return nil
	}
}

// WithDLQLogger attaches a structured logger for DLQ eviction events on
// SubscriptionDispatcher.
func WithDLQLogger(logger *slog.Logger) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		d.dlqLogger = logger
		return nil
	}
}

// WithDLQEvictionObserver registers a callback invoked whenever write-time DLQ
// retention evicts expired or excess entries for a subscription.
func WithDLQEvictionObserver(fn func(subID string, evicted int64)) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		d.dlqOnEvict = fn
		return nil
	}
}

func parseDLQPutEvicted(reply any) int64 {
	items, ok := reply.([]any)
	if !ok || len(items) != 2 {
		return 0
	}
	evicted, _ := items[1].(int64)
	return evicted
}

func (q *redisDeadLetterQueue) hasReapEligibleEntry(ctx context.Context, depth int64, cfg DLQRetentionConfig, cutoff string) (bool, error) {
	if depth == 0 {
		return false, nil
	}
	if cfg.MaxEntries > 0 && depth > cfg.MaxEntries {
		return true, nil
	}
	if cutoff == "" {
		return false, nil
	}
	c, err := q.client(ctx)
	if err != nil {
		return false, err
	}
	oldest, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   q.idxKey,
		Start: "-",
		Stop:  "+",
		ByLex: true,
		Count: 1,
	}).Result()
	if err != nil {
		return false, err
	}
	return len(oldest) > 0 && oldest[0] < cutoff+"|", nil
}

// ReapDeadLetterQueue atomically evicts up to limit expired or excess entries
// from "{dlq:<subId>}" and "{dlq:<subId>}:idx" for an idle subscription.
func ReapDeadLetterQueue(
	ctx context.Context,
	slots redisstore.SlotClientProvider,
	subID string,
	writePin redisstore.Pin,
	cfg DLQRetentionConfig,
	now time.Time,
	limit int,
) (int64, error) {
	if slots == nil {
		return 0, fmt.Errorf("webhook: nil slot client provider")
	}
	if err := writePin.Validate(); err != nil {
		return 0, fmt.Errorf("webhook: invalid dead-letter durability pin: %w", err)
	}
	if !writePin.Required() {
		return 0, fmt.Errorf("webhook: durable dead-letter reap requires a non-zero WAITAOF pin")
	}
	if err := cfg.Validate(); err != nil {
		return 0, err
	}
	if limit < 1 {
		return 0, fmt.Errorf("webhook: dead-letter reap limit must be positive")
	}
	if !cfg.enabled() {
		return 0, nil
	}
	q, err := newRedisDeadLetterQueue(slots, subID, writePin)
	if err != nil {
		return 0, err
	}
	depth, err := q.ensureIndexReady(ctx)
	if err != nil {
		return 0, err
	}
	if now.IsZero() {
		now = clock.NowUTC()
	}
	cutoff := cfg.cutoffTimestamp(now)
	eligible, err := q.hasReapEligibleEntry(ctx, depth, cfg, cutoff)
	if err != nil || !eligible {
		return 0, err
	}
	reply, err := slots.Run(
		ctx,
		redisstore.ControlWebhookDLQReap,
		[]string{q.key, q.idxKey, q.readyKey},
		[]any{cfg.MaxEntries, cutoff, limit},
		writePin,
	)
	if err != nil {
		return 0, err
	}
	evicted, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("webhook: unexpected dlq reap reply %T", reply)
	}
	return evicted, nil
}
