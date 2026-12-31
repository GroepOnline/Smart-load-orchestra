package telemetryapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/redis/go-redis/v9"
)

type TicketStore = wsticket.Store
type TicketRecord = wsticket.Record

// LogReader reads the pool-slot attempt log projection without exposing Redis to the service.
type LogReader interface {
	AttemptLogs(ctx context.Context, poolID, attemptID string) (map[string]string, error)
	AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error)
	AttemptRuntime(ctx context.Context, poolID, attemptID string) (map[string]string, error)
}

// LedgerReader reads immutable settled reservation records for one budget.
type LedgerReader interface {
	Settled(ctx context.Context, budgetID string) (map[string]string, error)
	SettledPage(ctx context.Context, budgetID, afterMember string, limit int) ([]SettledEntry, bool, error)
}

func NewRedisTicketStore(slots redisstore.SlotClientProvider, tenant string, clock domain.Clock) (TicketStore, error) {
	return wsticket.NewRedisStore(slots, tenant, clock)
}

type redisReadModel struct{ slots redisstore.SlotClientProvider }

func NewRedisReadModel(slots redisstore.SlotClientProvider) (LogReader, LedgerReader, error) {
	if slots == nil {
		return nil, nil, errors.New("telemetryapi: nil slot client provider")
	}
	r := redisReadModel{slots: slots}
	return r, r, nil
}

func (r redisReadModel) attemptHash(ctx context.Context, poolID, attemptID, suffix string) (map[string]string, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return nil, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return c.HGetAll(ctx, key+suffix).Result()
}

func (r redisReadModel) AttemptLogs(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	return r.attemptHash(ctx, poolID, attemptID, ":logs")
}

func attemptLogRangeFields(start int64, limit int) []string {
	count := limit + 1
	if maxExtra := int64(math.MaxInt) - start; int64(count-1) > maxExtra {
		count = int(maxExtra) + 1
	}
	fields := make([]string, count)
	for i := range count {
		fields[i] = strconv.FormatInt(start+int64(i), 10)
	}
	return fields
}

func parseContiguousLogPage(start int64, limit int, count int, vals []any) ([]telemetryhttp.LogRecord, bool) {
	items := make([]telemetryhttp.LogRecord, 0, min(limit, len(vals)))
	complete := len(vals) == count
	for i, v := range vals {
		if v == nil {
			complete = false
			break
		}
		msg, ok := v.(string)
		if !ok {
			msg = fmt.Sprint(v)
		}
		if i < limit {
			off := start + int64(i)
			if off < 0 || off > math.MaxInt {
				complete = false
				break
			}
			items = append(items, telemetryhttp.LogRecord{
				Offset:  int(off),
				Message: msg,
			})
		}
	}
	return items, complete
}

func paginateLogFields(fields map[string]string, after int64, limit int) ([]telemetryhttp.LogRecord, bool) {
	if limit <= 0 || len(fields) == 0 {
		return []telemetryhttp.LogRecord{}, false
	}
	offsets := make([]int, 0, len(fields))
	byOffset := make(map[int]string, len(fields))
	for raw, msg := range fields {
		off, err := strconv.Atoi(raw)
		if err != nil || off < 0 || int64(off) <= after {
			continue
		}
		offsets = append(offsets, off)
		byOffset[off] = msg
	}
	slices.Sort(offsets)
	items := make([]telemetryhttp.LogRecord, 0, min(limit, len(offsets)))
	for _, off := range offsets {
		if len(items) == limit {
			return items, true
		}
		items = append(items, telemetryhttp.LogRecord{Offset: off, Message: byOffset[off]})
	}
	return items, false
}

func attemptLogMaxOffset(ctx context.Context, c redis.Cmdable, key string) (int64, bool, error) {
	raw, err := c.HGet(ctx, key, "log_max_offset").Result()
	if errors.Is(err, redis.Nil) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	maxOff, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || maxOff < 0 {
		return 0, false, nil //nolint:nilerr // malformed cached offset treated as cache miss
	}
	return maxOff, true, nil
}

func tailShortCircuit(ctx context.Context, c redis.Cmdable, key string, start int64, items []telemetryhttp.LogRecord) ([]telemetryhttp.LogRecord, bool, error) {
	maxOff, ok, err := attemptLogMaxOffset(ctx, c, key)
	if err != nil || !ok {
		return nil, false, err
	}
	if start > maxOff {
		return []telemetryhttp.LogRecord{}, true, nil
	}
	if len(items) > 0 && start+int64(len(items))-1 == maxOff {
		return items, true, nil
	}
	return nil, false, nil
}

func attemptLogsFallback(ctx context.Context, c redis.Cmdable, logKey string, after, start int64, limit int, items []telemetryhttp.LogRecord) ([]telemetryhttp.LogRecord, bool, error) {
	total, err := c.HLen(ctx, logKey).Result()
	if err != nil {
		return nil, false, err
	}
	if total == 0 {
		return []telemetryhttp.LogRecord{}, false, nil
	}
	if start == 0 && int64(len(items)) == total {
		return items, false, nil
	}
	all, err := c.HGetAll(ctx, logKey).Result()
	if err != nil {
		return nil, false, err
	}
	paged, hasMore := paginateLogFields(all, after, limit)
	return paged, hasMore, nil
}

func (r redisReadModel) AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return nil, false, err
	}
	if limit <= 0 || after >= math.MaxInt {
		return []telemetryhttp.LogRecord{}, false, nil
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, false, err
	}
	start := max(after+1, 0)
	logKey := key + ":logs"
	fields := attemptLogRangeFields(start, limit)
	vals, err := c.HMGet(ctx, logKey, fields...).Result()
	if err != nil {
		return nil, false, err
	}
	items, complete := parseContiguousLogPage(start, limit, len(fields), vals)
	if complete {
		return items, len(fields) > limit, nil
	}
	if page, done, err := tailShortCircuit(ctx, c, key, start, items); err != nil || done {
		return page, false, err
	}
	return attemptLogsFallback(ctx, c, logKey, after, start, limit, items)
}

func (r redisReadModel) AttemptRuntime(ctx context.Context, poolID, attemptID string) (map[string]string, error) {
	return r.attemptHash(ctx, poolID, attemptID, "")
}

func (r redisReadModel) Settled(ctx context.Context, budgetID string) (map[string]string, error) {
	key, err := redisstore.BudgetSettledKey(budgetID)
	if err != nil {
		return nil, err
	}
	c, err := r.slots.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return c.HGetAll(ctx, key).Result()
}
