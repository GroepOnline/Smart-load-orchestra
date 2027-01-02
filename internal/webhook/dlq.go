package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	Revision      int64 `json:",omitempty"`
	Endpoint      string
	EventType     string
	Payload       []byte
	SecretRefs    []string
	Auth          *domain.WebhookAuth              `json:",omitempty"`
	Headers       map[string]string                `json:",omitempty"`
	SecretHeaders map[string]string                `json:",omitempty"`
	Connector     *domain.WebhookConnectorTemplate `json:",omitempty"`
	StatusCode    int
	LastError     string
	Attempts      int
	FirstFailedAt time.Time
	LastFailedAt  time.Time
}

// DeadLetterCursor identifies the exclusive lower bound for paginated DLQ reads.
type DeadLetterCursor struct {
	FirstFailedAt time.Time
	ID            string
}

// DeadLetterPage holds one bounded oldest-first page of dead-letter entries.
type DeadLetterPage struct {
	Items      []DeadLetter
	HasMore    bool
	TotalDepth int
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

func formatDeadLetterIndexMember(firstFailedAt time.Time, id string) string {
	var buf [64]byte
	b := firstFailedAt.UTC().AppendFormat(buf[:0], "2006-01-02T15:04:05.000000000Z")
	b = append(b, '|')
	b = append(b, id...)
	return string(b)
}

type redisDeadLetterQueue struct {
	slots     redisstore.SlotClientProvider
	subID     string
	key       string
	idxKey    string
	readyKey  string
	writePin  redisstore.Pin
	retention DLQRetentionConfig
	now       func() time.Time
	logger    *slog.Logger
	onEvict   func(subID string, evicted int64)
}

func newRedisDeadLetterQueue(slots redisstore.SlotClientProvider, subID string, writePin redisstore.Pin, opts ...DeadLetterQueueOption) (*redisDeadLetterQueue, error) {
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
	idxKey, err := redisstore.DeadLetterIndexKey(subID)
	if err != nil {
		return nil, err
	}
	readyKey, err := redisstore.DeadLetterIndexReadyKey(subID)
	if err != nil {
		return nil, err
	}
	q := &redisDeadLetterQueue{
		slots:    slots,
		subID:    subID,
		key:      key,
		idxKey:   idxKey,
		readyKey: readyKey,
		writePin: writePin,
		now:      clock.Now,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(q); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// NewRedisDeadLetterQueue stores dead letters as JSON fields in one Valkey
// hash keyed by "{dlq:<subId>}" and maintains a same-slot lexicographic ZSET
// index at "{dlq:<subId>}:idx". Hash-tagging per subscription isolates DLQ
// entries across subscriptions and matches the Valkey ACL contract.
func NewRedisDeadLetterQueue(slots redisstore.SlotClientProvider, subID string, writePin redisstore.Pin, opts ...DeadLetterQueueOption) (DeadLetterQueue, error) {
	return newRedisDeadLetterQueue(slots, subID, writePin, opts...)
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

func dlqWriteTimeout(pin redisstore.Pin) time.Duration {
	if pin.Timeout <= 0 {
		return 0
	}
	if pin.Timeout > math.MaxInt64/2 {
		return time.Duration(math.MaxInt64)
	}
	return pin.Timeout * 2
}

func detachedDLQWriteContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	base := context.WithoutCancel(ctx)
	if timeout <= 0 {
		return base, func() {}
	}
	return context.WithTimeout(base, timeout)
}

func (q *redisDeadLetterQueue) Put(ctx context.Context, d DeadLetter) error {
	d.FirstFailedAt = d.FirstFailedAt.UTC()
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	member := formatDeadLetterIndexMember(d.FirstFailedAt, d.ID)
	args := []any{d.ID, string(raw), member}
	if q.retention.enabled() {
		now := clock.NowUTC()
		if q.now != nil {
			now = q.now().UTC()
		}
		args = append(args, q.retention.MaxEntries, q.retention.cutoffTimestamp(now))
	}
	dlqCtx, cancel := detachedDLQWriteContext(ctx, dlqWriteTimeout(q.writePin))
	defer cancel()
	reply, err := q.slots.Run(dlqCtx, redisstore.ControlWebhookDLQPut, []string{q.key, q.idxKey, q.readyKey}, args, q.writePin)
	if err != nil {
		return err
	}
	if evicted := parseDLQPutEvicted(reply); evicted > 0 {
		if q.onEvict != nil {
			q.onEvict(q.subID, evicted)
		}
		if q.logger != nil {
			q.logger.Info("webhook dead-letter entries evicted",
				"subscription_id", q.subID,
				"evicted", evicted,
				"max_entries", q.retention.MaxEntries,
				"max_age_ms", q.retention.MaxAge.Milliseconds(),
			)
		}
	}
	return nil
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

func (q *redisDeadLetterQueue) ListPage(ctx context.Context, cursor *DeadLetterCursor, limit int) (DeadLetterPage, error) {
	if limit < 1 {
		return DeadLetterPage{}, fmt.Errorf("webhook: dead-letter page limit must be positive")
	}
	c, err := q.client(ctx)
	if err != nil {
		return DeadLetterPage{}, err
	}
	totalDepth, err := c.HLen(ctx, q.key).Result()
	if err != nil {
		return DeadLetterPage{}, err
	}
	if totalDepth == 0 {
		return DeadLetterPage{Items: []DeadLetter{}}, nil
	}
	ready, err := c.Exists(ctx, q.readyKey).Result()
	if err != nil {
		return DeadLetterPage{}, err
	}
	if ready == 0 {
		entries, err := q.List(ctx)
		if err != nil {
			return DeadLetterPage{}, err
		}
		if len(entries) == 0 {
			return DeadLetterPage{Items: []DeadLetter{}}, nil
		}
		if err := q.backfillIndex(ctx, entries); err != nil {
			return listLegacyPage(entries, cursor, limit), nil //nolint:nilerr // fallback to legacy DLQ listing when index backfill fails
		}
		return q.listIndexedPage(ctx, c, cursor, limit, int(totalDepth))
	}
	return q.listIndexedPage(ctx, c, cursor, limit, int(totalDepth))
}

func (q *redisDeadLetterQueue) ensureIndexReady(ctx context.Context) (int64, error) {
	c, err := q.client(ctx)
	if err != nil {
		return 0, err
	}
	totalDepth, err := c.HLen(ctx, q.key).Result()
	if err != nil {
		return 0, err
	}
	if totalDepth == 0 {
		return 0, nil
	}
	ready, err := c.Exists(ctx, q.readyKey).Result()
	if err != nil {
		return 0, err
	}
	if ready != 0 {
		return totalDepth, nil
	}
	entries, err := q.List(ctx)
	if err != nil {
		return 0, err
	}
	if len(entries) == 0 {
		return 0, nil
	}
	if err := q.backfillIndex(ctx, entries); err != nil {
		return 0, err
	}
	return int64(len(entries)), nil
}

func (q *redisDeadLetterQueue) backfillIndex(ctx context.Context, entries []DeadLetter) error {
	keys := []string{q.key, q.idxKey, q.readyKey}
	chunkSize := 256
	for start := 0; start < len(entries); start += chunkSize {
		end := min(start+chunkSize, len(entries))
		markReady := "0"
		if end == len(entries) {
			markReady = "1"
		}
		args := make([]any, 1, 1+2*(end-start))
		args[0] = markReady
		for _, entry := range entries[start:end] {
			args = append(args, entry.ID, formatDeadLetterIndexMember(entry.FirstFailedAt, entry.ID))
		}
		if _, err := q.slots.Run(ctx, redisstore.ControlWebhookDLQBackfill, keys, args, q.writePin); err != nil {
			return err
		}
	}
	return nil
}

func listLegacyPage(entries []DeadLetter, cursor *DeadLetterCursor, limit int) DeadLetterPage {
	totalDepth := len(entries)
	start := 0
	if cursor != nil {
		cursorTime := cursor.FirstFailedAt.UTC()
		idx, found := slices.BinarySearchFunc(entries, *cursor, func(entry DeadLetter, target DeadLetterCursor) int {
			if c := entry.FirstFailedAt.UTC().Compare(cursorTime); c != 0 {
				return c
			}
			return cmp.Compare(entry.ID, target.ID)
		})
		if found {
			idx++
		}
		start = idx
	}
	remaining := entries[start:]
	hasMore := len(remaining) > limit
	if hasMore {
		remaining = remaining[:limit]
	}
	return DeadLetterPage{Items: remaining, HasMore: hasMore, TotalDepth: totalDepth}
}

func (q *redisDeadLetterQueue) listIndexedPage(ctx context.Context, c redis.Cmdable, cursor *DeadLetterCursor, limit, totalDepth int) (DeadLetterPage, error) {
	batch := int64(limit) + 1
	items := make([]DeadLetter, 0, limit)
	start := "-"
	if cursor != nil {
		start = "(" + formatDeadLetterIndexMember(cursor.FirstFailedAt, cursor.ID)
	}
	for {
		members, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:   q.idxKey,
			Start: start,
			Stop:  "+",
			ByLex: true,
			Count: batch,
		}).Result()
		if err != nil {
			return DeadLetterPage{}, err
		}
		if len(members) == 0 {
			return DeadLetterPage{Items: items, TotalDepth: totalDepth}, nil
		}
		var hasMore bool
		items, hasMore, err = q.appendIndexedMembers(ctx, c, members, items, limit)
		if err != nil {
			return DeadLetterPage{}, err
		}
		if hasMore {
			return DeadLetterPage{Items: items, HasMore: true, TotalDepth: totalDepth}, nil
		}
		if int64(len(members)) < batch {
			return DeadLetterPage{Items: items, TotalDepth: totalDepth}, nil
		}
		start = "(" + members[len(members)-1]
	}
}

func (q *redisDeadLetterQueue) appendIndexedMembers(ctx context.Context, c redis.Cmdable, members []string, items []DeadLetter, limit int) ([]DeadLetter, bool, error) {
	ids := make([]string, 0, len(members))
	for _, member := range members {
		if _, id, ok := strings.Cut(member, "|"); ok && id != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return items, false, nil
	}
	vals, err := c.HMGet(ctx, q.key, ids...).Result()
	if err != nil {
		return nil, false, err
	}
	for _, val := range vals {
		if val == nil {
			continue
		}
		raw, err := deadLetterRawBytes(val)
		if err != nil {
			return nil, false, err
		}
		var d DeadLetter
		if err := json.Unmarshal(raw, &d); err != nil {
			return nil, false, err
		}
		if len(items) == limit {
			return items, true, nil
		}
		items = append(items, d)
	}
	return items, false, nil
}

func deadLetterRawBytes(v any) ([]byte, error) {
	switch raw := v.(type) {
	case string:
		return []byte(raw), nil
	case []byte:
		return raw, nil
	default:
		return nil, fmt.Errorf("webhook: unexpected dead-letter value type %T", v)
	}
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
	_, err := q.slots.Run(ctx, redisstore.ControlWebhookDLQDelete, []string{q.key, q.idxKey, q.readyKey}, []any{id}, q.writePin)
	return err
}
