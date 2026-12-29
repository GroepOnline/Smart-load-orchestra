package redisstore

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EventRetentionConfig bounds stored KindEvent history by age and entry count.
type EventRetentionConfig struct {
	MaxAge     time.Duration
	MaxEntries int64
}

// Validate checks that event retention parameters are non-negative.
func (c EventRetentionConfig) Validate() error {
	if c.MaxAge < 0 {
		return fmt.Errorf("%w: event max age must be non-negative", ErrBadInput)
	}
	if c.MaxEntries < 0 {
		return fmt.Errorf("%w: event max entries must be non-negative", ErrBadInput)
	}
	return nil
}

// DecisionTraceRetentionConfig bounds stored KindDecisionTrace history while
// preserving traces inside the active in-flight dispatch recovery window.
type DecisionTraceRetentionConfig struct {
	MaxAge       time.Duration
	MaxEntries   int64
	MinRetention time.Duration
}

// Validate checks that decision-trace retention parameters are non-negative and
// that MinRetention does not exceed MaxAge when MaxAge is enabled.
func (c DecisionTraceRetentionConfig) Validate() error {
	if c.MaxAge < 0 {
		return fmt.Errorf("%w: decision trace max age must be non-negative", ErrBadInput)
	}
	if c.MaxEntries < 0 {
		return fmt.Errorf("%w: decision trace max entries must be non-negative", ErrBadInput)
	}
	if c.MinRetention < 0 {
		return fmt.Errorf("%w: decision trace min retention must be non-negative", ErrBadInput)
	}
	if c.MaxAge > 0 && c.MinRetention > c.MaxAge {
		return fmt.Errorf("%w: decision trace min retention must not exceed max age", ErrBadInput)
	}
	return nil
}

// EventReapResult summarizes one atomic KindEvent retention reap batch.
type EventReapResult struct {
	Reaped   int64
	FloorSeq int64
	FloorID  string
}

func (s *EntityStore) selectEventReapCandidates(ctx context.Context, limit int) ([]string, error) {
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
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: scan event arrival reap candidates: %w", err)
	}
	if len(ids) > 0 {
		return ids, nil
	}
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return nil, err
	}
	ids, err = c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   idxKey,
		Start: "-",
		Stop:  "+",
		ByLex: true,
		Count: int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: scan event canonical reap candidates: %w", err)
	}
	return ids, nil
}

func parseEventReapReply(reply any) (EventReapResult, error) {
	items, ok := reply.([]any)
	if !ok || len(items) != 3 {
		return EventReapResult{}, fmt.Errorf("redisstore: malformed event reap reply %T", reply)
	}
	reaped, err := int64Reply(items[0])
	if err != nil {
		return EventReapResult{}, err
	}
	floorSeq, err := int64Reply(items[1])
	if err != nil {
		return EventReapResult{}, err
	}
	floorID, ok := items[2].(string)
	if !ok {
		return EventReapResult{}, fmt.Errorf("redisstore: malformed event reap floor id %T", items[2])
	}
	return EventReapResult{
		Reaped:   reaped,
		FloorSeq: floorSeq,
		FloorID:  floorID,
	}, nil
}

func (s *EntityStore) buildEventReapKeysAndArgs(ids []string, loaded []LoadedEntity, cfg EventRetentionConfig) ([]string, []any, error) {
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, 3+len(ids)*4)
	args := make([]any, 0, 3+len(ids))
	keys = append(keys, idxKey, EventArrivalIndexKey(), EventArrivalMetaKey())
	args = append(args, s.nowMs(), cfg.MaxAge.Milliseconds(), cfg.MaxEntries)

	for i, id := range ids {
		entKey, err := EntitySlotKey(domain.KindEvent, id)
		if err != nil {
			return nil, nil, err
		}
		lifeKey, err := EntityLifecycleKey(domain.KindEvent, id)
		if err != nil {
			return nil, nil, err
		}
		secKeys := eventSecondaryIndexKeys{
			typeKey: EventTypeNoopIndexKey(),
			jobKey:  EventJobNoopIndexKey(),
		}
		if i < len(loaded) && loaded[i].Found {
			if parsed, parseErr := eventSecondaryIndexKeysFromPayload(loaded[i].Payload); parseErr == nil {
				secKeys = parsed
			}
		}
		keys = append(keys, entKey, lifeKey, secKeys.typeKey, secKeys.jobKey)
		args = append(args, id)
	}
	return keys, args, nil
}

// ReapEvents atomically prunes up to limit oldest expired or excess KindEvent
// entities along with their lifecycle counters and all same-slot secondary
// indexes, advancing the durable retention floor in {tenant:ctl-event}:arrival:meta.
func (s *EntityStore) ReapEvents(ctx context.Context, cfg EventRetentionConfig, limit int) (EventReapResult, error) {
	if err := cfg.Validate(); err != nil {
		return EventReapResult{}, err
	}
	if limit < 1 {
		return EventReapResult{}, ErrBadInput
	}
	if cfg.MaxAge == 0 && cfg.MaxEntries == 0 {
		return EventReapResult{}, nil
	}
	ids, err := s.selectEventReapCandidates(ctx, limit)
	if err != nil {
		return EventReapResult{}, err
	}
	if len(ids) == 0 {
		return EventReapResult{}, nil
	}
	loaded, err := s.LoadEventsBatch(ctx, ids)
	if err != nil {
		return EventReapResult{}, err
	}
	keys, args, err := s.buildEventReapKeysAndArgs(ids, loaded, cfg)
	if err != nil {
		return EventReapResult{}, err
	}
	reply, err := s.pin.Run(ctx, ControlEventReap, keys, args, s.writePin)
	if err != nil {
		return EventReapResult{}, translateControl(err)
	}
	return parseEventReapReply(reply)
}

// ReapDecisionTraces atomically prunes up to limit expired or excess
// KindDecisionTrace entities starting strictly after cursor while preserving
// any trace younger than cfg.MinRetention.
func (s *EntityStore) ReapDecisionTraces(ctx context.Context, cfg DecisionTraceRetentionConfig, cursor string, limit int) (int64, string, error) {
	if err := cfg.Validate(); err != nil {
		return 0, "", err
	}
	if limit < 1 {
		return 0, "", ErrBadInput
	}
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return 0, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	if cfg.MaxAge == 0 && cfg.MaxEntries == 0 {
		return 0, "", nil
	}
	idxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		return 0, "", err
	}
	ids, nextCursor, err := s.scanLexMembers(ctx, idxKey, cursor, limit)
	if err != nil {
		return 0, "", err
	}
	if len(ids) == 0 {
		return 0, "", nil
	}
	keys := make([]string, 0, 1+len(ids)*2)
	args := make([]any, 0, 4+len(ids))
	keys = append(keys, idxKey)
	args = append(args, s.nowMs(), cfg.MaxAge.Milliseconds(), cfg.MaxEntries, cfg.MinRetention.Milliseconds())
	for _, id := range ids {
		entKey, err := EntitySlotKey(domain.KindDecisionTrace, id)
		if err != nil {
			return 0, "", err
		}
		lifeKey, err := EntityLifecycleKey(domain.KindDecisionTrace, id)
		if err != nil {
			return 0, "", err
		}
		keys = append(keys, entKey, lifeKey)
		args = append(args, id)
	}
	reply, err := s.pin.Run(ctx, ControlDecisionTraceReap, keys, args, s.writePin)
	if err != nil {
		return 0, "", translateControl(err)
	}
	reaped, err := int64Reply(reply)
	if err != nil {
		return 0, "", err
	}
	return reaped, nextCursor, nil
}

// EventIndexCard returns the number of entries in {tenant:ctl-event}:idx.
// Used by diagnostics and tests to verify bounded cardinality.
func (s *EntityStore) EventIndexCard(ctx context.Context) (int64, error) {
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return 0, err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return 0, err
	}
	return c.ZCard(ctx, idxKey).Result()
}

var _ = redis.Nil
