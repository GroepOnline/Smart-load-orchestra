package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// DeadLetterRetentionConfig configures per-subscription depth and age bounds
// enforced atomically during DeadLetterQueue.Put and periodic idle DLQ sweeps.
type DeadLetterRetentionConfig struct {
	MaxEntries int64
	MaxAge     time.Duration
	Clock      func() time.Time
	Metrics    *observability.RetentionMetrics
	Logger     *slog.Logger
}

// Validate checks that retention parameters are non-negative.
func (c DeadLetterRetentionConfig) Validate() error {
	if c.MaxEntries < 0 {
		return fmt.Errorf("webhook: dead-letter max entries must be non-negative")
	}
	if c.MaxAge < 0 {
		return fmt.Errorf("webhook: dead-letter max age must be non-negative")
	}
	return nil
}

func (c DeadLetterRetentionConfig) enabled() bool {
	return c.MaxEntries > 0 || c.MaxAge > 0
}

func (c DeadLetterRetentionConfig) nowUTC() time.Time {
	if c.Clock != nil {
		return c.Clock().UTC()
	}
	return time.Now().UTC()
}

func formatDeadLetterCutoffMember(now time.Time, maxAge time.Duration) string {
	if maxAge <= 0 {
		return ""
	}
	return now.UTC().Add(-maxAge).Format("2006-01-02T15:04:05.000000000Z") + "|"
}

// NewRedisDeadLetterQueueWithRetention constructs a per-subscription Valkey
// DeadLetterQueue that atomically enforces cfg.MaxEntries and cfg.MaxAge on
// every Put call.
func NewRedisDeadLetterQueueWithRetention(
	slots redisstore.SlotClientProvider,
	subID string,
	writePin redisstore.Pin,
	cfg DeadLetterRetentionConfig,
) (DeadLetterQueue, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	q, err := newRedisDeadLetterQueue(slots, subID, writePin)
	if err != nil {
		return nil, err
	}
	q.subID = subID
	q.retention = cfg
	return q, nil
}

// WithDeadLetterRetention configures atomic per-subscription depth and age
// limits for dead letters written by SubscriptionDispatcher.
func WithDeadLetterRetention(cfg DeadLetterRetentionConfig) SubscriptionDispatcherOption {
	return func(d *SubscriptionDispatcher) error {
		if err := cfg.Validate(); err != nil {
			return err
		}
		d.dlqRetention = cfg
		return nil
	}
}

// ReapDeadLetterQueue atomically evicts up to batchSize expired or excess
// oldest entries from one subscription's Valkey dead-letter queue.
func ReapDeadLetterQueue(
	ctx context.Context,
	slots redisstore.SlotClientProvider,
	writePin redisstore.Pin,
	subID string,
	maxEntries int64,
	maxAge time.Duration,
	now time.Time,
	batchSize int,
) (int64, error) {
	if slots == nil {
		return 0, fmt.Errorf("webhook: nil slot client provider")
	}
	if err := writePin.Validate(); err != nil || !writePin.Required() {
		return 0, fmt.Errorf("webhook: durable dead-letter reap requires a valid WAITAOF pin")
	}
	if maxEntries < 0 || maxAge < 0 || batchSize < 1 {
		return 0, fmt.Errorf("webhook: invalid dead-letter reap parameters")
	}
	if maxEntries == 0 && maxAge == 0 {
		return 0, nil
	}
	key, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		return 0, err
	}
	idxKey, err := redisstore.DeadLetterIndexKey(subID)
	if err != nil {
		return 0, err
	}
	readyKey, err := redisstore.DeadLetterIndexReadyKey(subID)
	if err != nil {
		return 0, err
	}
	cutoff := formatDeadLetterCutoffMember(now, maxAge)
	reply, err := slots.Run(
		ctx,
		redisstore.ControlWebhookDLQReap,
		[]string{key, idxKey, readyKey},
		[]any{maxEntries, cutoff, batchSize},
		writePin,
	)
	if err != nil {
		return 0, err
	}
	evicted, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("webhook: unexpected dead-letter reap reply %T", reply)
	}
	return evicted, nil
}
