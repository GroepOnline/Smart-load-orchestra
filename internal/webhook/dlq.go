package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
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
	RecordRetry(ctx context.Context, id string, statusCode int, lastError string, failedAt time.Time) error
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

// RecordRetry atomically increments the stored retry count. A missing entry is
// ignored because a concurrent successful replay may already have deleted it.
func (q *memoryDeadLetterQueue) RecordRetry(_ context.Context, id string, statusCode int, lastError string, failedAt time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	d, ok := q.items[id]
	if !ok {
		return nil
	}
	d.Attempts++
	d.StatusCode = statusCode
	d.LastError = lastError
	d.LastFailedAt = failedAt
	q.items[id] = d
	return nil
}

// Delete is idempotent: removing an unknown ID is not an error.
func (q *memoryDeadLetterQueue) Delete(_ context.Context, id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.items, id)
	return nil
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

type dlqDepthTarget struct {
	subID string
	key   string
}

type dlqMasterGroup struct {
	client redis.Cmdable
	items  []dlqDepthTarget
}

// DeadLetterDepths returns the current "{dlq:<subId>}" entry count for every
// subscription in subIDs by grouping keys per Valkey master client and
// pipelining HLen calls. Subscriptions that cannot be inspected are omitted
// and reported through the returned joined error.
func DeadLetterDepths(ctx context.Context, slots redisstore.SlotClientProvider, subIDs []string) (map[string]int64, error) {
	if slots == nil {
		return nil, fmt.Errorf("webhook: nil slot client provider")
	}
	out := make(map[string]int64, len(subIDs))
	if len(subIDs) == 0 {
		return out, nil
	}
	groups, errs := groupDLQTargets(ctx, slots, subIDs)
	for _, group := range groups {
		errs = append(errs, execDLQDepthGroup(ctx, group, out)...)
	}
	return out, errors.Join(errs...)
}

func groupDLQTargets(ctx context.Context, slots redisstore.SlotClientProvider, subIDs []string) ([]*dlqMasterGroup, []error) {
	var groups []*dlqMasterGroup
	var errs []error
	groupIdx := make(map[redis.Cmdable]int)
	for _, subID := range subIDs {
		key, err := redisstore.DeadLetterKey(subID)
		if err != nil {
			errs = append(errs, fmt.Errorf("subscription %s dlq depth: %w", subID, err))
			continue
		}
		c, err := slots.Cmdable(ctx, key)
		if err != nil {
			errs = append(errs, fmt.Errorf("subscription %s dlq depth: %w", subID, err))
			continue
		}
		target := dlqDepthTarget{subID: subID, key: key}
		if t := reflect.TypeOf(c); t != nil && t.Comparable() {
			if idx, ok := groupIdx[c]; ok {
				groups[idx].items = append(groups[idx].items, target)
				continue
			}
			groupIdx[c] = len(groups)
		}
		groups = append(groups, &dlqMasterGroup{client: c, items: []dlqDepthTarget{target}})
	}
	return groups, errs
}

func execDLQDepthGroup(ctx context.Context, group *dlqMasterGroup, out map[string]int64) []error {
	pipe := group.client.Pipeline()
	cmds := make([]*redis.IntCmd, len(group.items))
	for i, item := range group.items {
		cmds[i] = pipe.HLen(ctx, item.key)
	}
	_, execErr := pipe.Exec(ctx)
	var errs []error
	for i, item := range group.items {
		depth, err := cmds[i].Result()
		if err != nil {
			errs = append(errs, fmt.Errorf("subscription %s dlq depth: %w", item.subID, err))
			continue
		}
		out[item.subID] = depth
	}
	if execErr != nil && len(errs) == 0 {
		errs = append(errs, fmt.Errorf("dlq depth pipeline: %w", execErr))
	}
	return errs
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
