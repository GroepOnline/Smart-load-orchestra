package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// ErrNotFound is returned by DeadLetterQueue.Get for an unknown delivery ID.
var ErrNotFound = errors.New("webhook: dead letter not found")

// DeadLetter records one failed outbound delivery for later authorized replay.
// It stores secret references, never resolved secret material, so replay can
// re-resolve current keys and re-sign with a fresh timestamp.
type DeadLetter struct {
	ID            string
	Endpoint      string
	EventType     string
	Payload       []byte
	SecretRefs    []string
	StatusCode    int
	LastError     string
	Attempts      int
	FirstFailedAt time.Time
	LastFailedAt  time.Time
}

// DeadLetterQueue is the storage port for failed deliveries.
type DeadLetterQueue interface {
	Put(ctx context.Context, d DeadLetter) error
	Get(ctx context.Context, id string) (DeadLetter, error)
	List(ctx context.Context) ([]DeadLetter, error)
	RecordRetry(ctx context.Context, id string, statusCode int, lastError string, failedAt time.Time) error
	Delete(ctx context.Context, id string) error
}

func sortDeadLetters(items []DeadLetter) {
	slices.SortFunc(items, func(a, b DeadLetter) int {
		if c := a.FirstFailedAt.Compare(b.FirstFailedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

type redisDeadLetterQueue struct {
	slots    redisstore.SlotClientProvider
	key      string
	writePin redisstore.Pin
}

// NewRedisDeadLetterQueue stores dead letters as JSON fields in one Valkey
// hash keyed by "{dlq:<subId>}". Hash-tagging per subscription isolates DLQ
// entries across subscriptions and matches the Valkey ACL contract.
func NewRedisDeadLetterQueue(slots redisstore.SlotClientProvider, subID string, writePin redisstore.Pin) (DeadLetterQueue, error) {
	if slots == nil {
		return nil, fmt.Errorf("webhook: nil slot client provider")
	}
	if err := writePin.Validate(); err != nil {
		return nil, fmt.Errorf("webhook: invalid dead-letter durability pin: %w", err)
	}
	if !writePin.Required() {
		return nil, fmt.Errorf("webhook: durable dead-letter writes require a non-zero WAITAOF pin")
	}
	key, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		return nil, err
	}
	return &redisDeadLetterQueue{slots: slots, key: key, writePin: writePin}, nil
}

// DeadLetterDepth returns the current number of dead-lettered entries stored
// under "{dlq:<subId>}".
func DeadLetterDepth(ctx context.Context, slots redisstore.SlotClientProvider, subID string) (int64, error) {
	if slots == nil {
		return 0, fmt.Errorf("webhook: nil slot client provider")
	}
	key, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		return 0, err
	}
	c, err := slots.Cmdable(ctx, key)
	if err != nil {
		return 0, err
	}
	return c.HLen(ctx, key).Result()
}

func (q *redisDeadLetterQueue) client(ctx context.Context) (redis.Cmdable, error) {
	return q.slots.Cmdable(ctx, q.key)
}

func (q *redisDeadLetterQueue) Put(ctx context.Context, d DeadLetter) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, err = q.slots.Run(ctx, redisstore.ControlWebhookDLQPut, []string{q.key}, []any{d.ID, string(raw)}, q.writePin)
	return err
}
func (q *redisDeadLetterQueue) Get(ctx context.Context, id string) (DeadLetter, error) {
	c, err := q.client(ctx)
	if err != nil {
		return DeadLetter{}, err
	}
	raw, err := c.HGet(ctx, q.key, id).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return DeadLetter{}, ErrNotFound
		}
		return DeadLetter{}, err
	}
	var out DeadLetter
	if err := json.Unmarshal(raw, &out); err != nil {
		return DeadLetter{}, err
	}
	return out, nil
}
func (q *redisDeadLetterQueue) List(ctx context.Context) ([]DeadLetter, error) {
	c, err := q.client(ctx)
	if err != nil {
		return nil, err
	}
	vals, err := c.HVals(ctx, q.key).Result()
	if err != nil {
		return nil, err
	}
	out := make([]DeadLetter, 0, len(vals))
	for _, raw := range vals {
		var d DeadLetter
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	sortDeadLetters(out)
	return out, nil
}
func (q *redisDeadLetterQueue) RecordRetry(ctx context.Context, id string, statusCode int, lastError string, failedAt time.Time) error {
	_, err := q.slots.Run(ctx, redisstore.ControlWebhookDLQUpdate, []string{q.key}, []any{
		id,
		failedAt.UTC().Format(time.RFC3339Nano),
		lastError,
		statusCode,
	}, q.writePin)
	return err
}

func (q *redisDeadLetterQueue) Delete(ctx context.Context, id string) error {
	_, err := q.slots.Run(ctx, redisstore.ControlWebhookDLQDelete, []string{q.key}, []any{id}, q.writePin)
	return err
}
