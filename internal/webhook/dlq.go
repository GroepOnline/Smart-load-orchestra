package webhook

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"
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
