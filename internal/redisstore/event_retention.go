package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const retentionReapChunkSize = 64

// EventRetentionWatermark records the durable retention floor persisted in
// "{tenant:ctl-event}:arrival:meta" whenever KindEvent records are pruned.
type EventRetentionWatermark struct {
	FloorSeq int64
	FloorID  string
	PrunedMs int64
}

// EventRetentionWatermark reads the durable retention floor recorded in
// "{tenant:ctl-event}:arrival:meta". Zero values indicate no pruning has
// occurred yet.
func (s *EntityStore) EventRetentionWatermark(ctx context.Context) (EventRetentionWatermark, error) {
	key := EventArrivalMetaKey()
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return EventRetentionWatermark{}, err
	}
	vals, err := c.HMGet(ctx, key, "retention_floor_seq", "retention_floor_id", "retention_pruned_ms").Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return EventRetentionWatermark{}, nil
		}
		return EventRetentionWatermark{}, fmt.Errorf("redisstore: read event retention watermark: %w", err)
	}
	var wm EventRetentionWatermark
	if len(vals) > 0 && vals[0] != nil {
		seq, err := parseWatermarkInt64(vals[0], "retention_floor_seq")
		if err != nil {
			return EventRetentionWatermark{}, err
		}
		wm.FloorSeq = seq
	}
	if len(vals) > 1 && vals[1] != nil {
		id, ok := vals[1].(string)
		if !ok {
			return EventRetentionWatermark{}, fmt.Errorf("%w: malformed retention_floor_id %T", ErrBadInput, vals[1])
		}
		wm.FloorID = id
	}
	if len(vals) > 2 && vals[2] != nil {
		prunedMs, err := parseWatermarkInt64(vals[2], "retention_pruned_ms")
		if err != nil {
			return EventRetentionWatermark{}, err
		}
		wm.PrunedMs = prunedMs
	}
	return wm, nil
}

func parseWatermarkInt64(raw any, field string) (int64, error) {
	str, ok := raw.(string)
	if !ok {
		return 0, fmt.Errorf("%w: malformed %s %T", ErrBadInput, field, raw)
	}
	if str == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(str, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: malformed %s %q", ErrBadInput, field, str)
	}
	return v, nil
}

// ReapEvents atomically prunes up to batchSize expired or excess KindEvent
// records from "{tenant:ctl-event}", cleaning up entity hashes, lifecycle
// counters, canonical/arrival/secondary indexes, and advancing the durable
// retention watermark in "{tenant:ctl-event}:arrival:meta".
func (s *EntityStore) ReapEvents(ctx context.Context, maxAge time.Duration, maxEntries int64, batchSize int) (int64, error) {
	if maxAge < time.Millisecond || maxEntries < 1 || batchSize < 1 {
		return 0, ErrBadInput
	}
	ids, err := s.oldestEventCandidateIDs(ctx, batchSize)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	loaded, err := s.LoadEventsBatch(ctx, ids)
	if err != nil {
		return 0, err
	}
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return 0, err
	}
	arrivalKey := EventArrivalIndexKey()
	metaKey := EventArrivalMetaKey()
	nowMs := s.nowMs()
	maxAgeMs := maxAge.Milliseconds()

	var totalReaped int64
	for start := 0; start < len(loaded); start += retentionReapChunkSize {
		end := min(start+retentionReapChunkSize, len(loaded))
		chunk := loaded[start:end]
		reaped, err := s.reapEventChunk(ctx, idxKey, arrivalKey, metaKey, nowMs, maxAgeMs, maxEntries, chunk)
		if err != nil {
			return totalReaped, err
		}
		totalReaped += reaped
	}
	return totalReaped, nil
}

func (s *EntityStore) oldestEventCandidateIDs(ctx context.Context, limit int) ([]string, error) {
	arrivalKey := EventArrivalIndexKey()
	c, err := s.pin.Cmdable(ctx, arrivalKey)
	if err != nil {
		return nil, err
	}
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     arrivalKey,
		Start:   "-inf",
		Stop:    "+inf",
		ByScore: true,
		Offset:  0,
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: scan oldest event arrivals: %w", err)
	}
	if len(ids) > 0 {
		return ids, nil
	}
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return nil, err
	}
	ids, _, err = s.scanLexMembers(ctx, idxKey, "", limit)
	return ids, err
}

func (s *EntityStore) reapEventChunk(
	ctx context.Context,
	idxKey, arrivalKey, metaKey string,
	nowMs, maxAgeMs, maxEntries int64,
	chunk []LoadedEntity,
) (int64, error) {
	keys := make([]string, 0, 3+len(chunk)*4)
	args := make([]any, 0, 3+len(chunk))
	keys = append(keys, idxKey, arrivalKey, metaKey)
	args = append(args, nowMs, maxAgeMs, maxEntries)
	for _, ent := range chunk {
		entKey, err := EntitySlotKey(domain.KindEvent, ent.ID)
		if err != nil {
			return 0, err
		}
		lifeKey, err := EntityLifecycleKey(domain.KindEvent, ent.ID)
		if err != nil {
			return 0, err
		}
		secKeys := eventSecondaryIndexKeys{
			typeKey: EventTypeNoopIndexKey(),
			jobKey:  EventJobNoopIndexKey(),
		}
		if ent.Found && len(ent.Payload) > 0 {
			if parsed, parseErr := eventSecondaryIndexKeysFromPayload(ent.Payload); parseErr == nil {
				secKeys = parsed
			}
		}
		keys = append(keys, entKey, lifeKey, secKeys.typeKey, secKeys.jobKey)
		args = append(args, ent.ID)
	}
	reply, err := s.pin.Run(ctx, ControlEventReap, keys, args, s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// ReapDecisionTraces atomically prunes up to batchSize expired or excess
// KindDecisionTrace records from "{tenant:ctl-decision-trace}" starting after
// cursor, while preserving every trace within minRetention of now. It returns
// the number of reaped traces and the next scan cursor ("" when wrapped).
func (s *EntityStore) ReapDecisionTraces(
	ctx context.Context,
	cursor string,
	maxAge time.Duration,
	maxEntries int64,
	minRetention time.Duration,
	batchSize int,
) (int64, string, error) {
	if maxAge < time.Millisecond || maxEntries < 1 || minRetention < time.Millisecond || minRetention > maxAge || batchSize < 1 {
		return 0, cursor, ErrBadInput
	}
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return 0, cursor, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		return 0, cursor, err
	}
	ids, nextCursor, err := s.scanLexMembers(ctx, idxKey, cursor, batchSize)
	if err != nil {
		return 0, cursor, err
	}
	if len(ids) == 0 {
		return 0, "", nil
	}
	nowMs := s.nowMs()
	maxAgeMs := maxAge.Milliseconds()
	minRetentionMs := minRetention.Milliseconds()

	var totalReaped int64
	for start := 0; start < len(ids); start += retentionReapChunkSize {
		end := min(start+retentionReapChunkSize, len(ids))
		chunk := ids[start:end]
		reaped, err := s.reapDecisionTraceChunk(ctx, idxKey, nowMs, maxAgeMs, maxEntries, minRetentionMs, chunk)
		if err != nil {
			return totalReaped, nextCursor, err
		}
		totalReaped += reaped
	}
	return totalReaped, nextCursor, nil
}

func (s *EntityStore) reapDecisionTraceChunk(
	ctx context.Context,
	idxKey string,
	nowMs, maxAgeMs, maxEntries, minRetentionMs int64,
	ids []string,
) (int64, error) {
	keys := make([]string, 0, 1+len(ids)*2)
	args := make([]any, 0, 4+len(ids))
	keys = append(keys, idxKey)
	args = append(args, nowMs, maxAgeMs, maxEntries, minRetentionMs)
	for _, id := range ids {
		entKey, err := EntitySlotKey(domain.KindDecisionTrace, id)
		if err != nil {
			return 0, err
		}
		lifeKey, err := EntityLifecycleKey(domain.KindDecisionTrace, id)
		if err != nil {
			return 0, err
		}
		keys = append(keys, entKey, lifeKey)
		args = append(args, id)
	}
	reply, err := s.pin.Run(ctx, ControlDecisionTraceReap, keys, args, s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}
