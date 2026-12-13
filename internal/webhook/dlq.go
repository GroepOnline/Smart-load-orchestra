package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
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

// DeadLetterQueue is the storage port for failed deliveries. The in-memory
// implementation is the v1 reference store; a durable backend can satisfy the
// same contract later without touching the dispatcher.
type DeadLetterQueue interface {
	Put(ctx context.Context, d DeadLetter) error
	Get(ctx context.Context, id string) (DeadLetter, error)
	List(ctx context.Context) ([]DeadLetter, error)
	Delete(ctx context.Context, id string) error
}

// memoryDeadLetterQueue is a concurrency-safe in-memory DeadLetterQueue. It
// deep-copies payloads and secret references on every boundary so callers can
// never mutate stored state through a shared slice.
type memoryDeadLetterQueue struct {
	mu    sync.RWMutex
	items map[string]DeadLetter
}

// NewMemoryDeadLetterQueue returns the reference in-memory dead-letter store.
func NewMemoryDeadLetterQueue() DeadLetterQueue {
	return &memoryDeadLetterQueue{items: make(map[string]DeadLetter)}
}

func cloneDeadLetter(d DeadLetter) DeadLetter {
	d.Payload = slices.Clone(d.Payload)
	d.SecretRefs = slices.Clone(d.SecretRefs)
	return d
}

func (q *memoryDeadLetterQueue) Put(_ context.Context, d DeadLetter) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items[d.ID] = cloneDeadLetter(d)
	return nil
}

func (q *memoryDeadLetterQueue) Get(_ context.Context, id string) (DeadLetter, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	d, ok := q.items[id]
	if !ok {
		return DeadLetter{}, ErrNotFound
	}
	return cloneDeadLetter(d), nil
}

func (q *memoryDeadLetterQueue) List(_ context.Context) ([]DeadLetter, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	out := make([]DeadLetter, 0, len(q.items))
	for _, d := range q.items {
		out = append(out, cloneDeadLetter(d))
	}
	slices.SortFunc(out, func(a, b DeadLetter) int {
		if c := a.FirstFailedAt.Compare(b.FirstFailedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Delete is idempotent: removing an unknown ID is not an error.
func (q *memoryDeadLetterQueue) Delete(_ context.Context, id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.items, id)
	return nil
}

type redisDeadLetterQueue struct {
	slots redisstore.SlotClientProvider
	key   string
}

// NewRedisDeadLetterQueue stores dead letters as JSON fields in one Valkey
// hash keyed by "{dlq:<subId>}". Hash-tagging per subscription isolates DLQ
// entries across subscriptions and matches the Valkey ACL contract.
func NewRedisDeadLetterQueue(slots redisstore.SlotClientProvider, subID string) (DeadLetterQueue, error) {
	if slots == nil {
		return nil, fmt.Errorf("webhook: nil slot client provider")
	}
	key, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		return nil, err
	}
	return &redisDeadLetterQueue{slots: slots, key: key}, nil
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
	c, err := q.client(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	return c.HSet(ctx, q.key, d.ID, raw).Err()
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
	return out, nil
}
func (q *redisDeadLetterQueue) Delete(ctx context.Context, id string) error {
	c, err := q.client(ctx)
	if err != nil {
		return err
	}
	return c.HDel(ctx, q.key, id).Err()
}
