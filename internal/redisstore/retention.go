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

func resolveEntitySlotKeys(kind domain.EntityKind, ids []string) ([]string, error) {
	entKeys := make([]string, len(ids))
	for i, id := range ids {
		entKey, err := EntitySlotKey(kind, id)
		if err != nil {
			return nil, err
		}
		entKeys[i] = entKey
	}
	return entKeys, nil
}

func eventReapCandidateQualifies(entKey, raw string, err error, nowMs, maxAgeMs, maxEntries, total int64) (bool, error) {
	if errors.Is(err, redis.Nil) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read event created_ms %q: %w", entKey, err)
	}
	createdMs, parseErr := strconv.ParseInt(raw, 10, 64)
	expired := maxAgeMs > 0 && parseErr == nil && (nowMs-createdMs) > maxAgeMs
	excess := maxEntries > 0 && total > maxEntries
	return expired || excess, nil
}

func filterEligibleEventReapCandidates(ctx context.Context, s *EntityStore, ids []string, cfg EventRetentionConfig) ([]string, error) {
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return nil, err
	}
	entKeys, err := resolveEntitySlotKeys(domain.KindEvent, ids)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	pipe := c.Pipeline()
	idxCardCmd := pipe.ZCard(ctx, idxKey)
	arrCardCmd := pipe.ZCard(ctx, EventArrivalIndexKey())
	createdCmds := make([]*redis.StringCmd, len(ids))
	for i, entKey := range entKeys {
		createdCmds[i] = pipe.HGet(ctx, entKey, "created_ms")
	}
	_, execErr := pipe.Exec(ctx)

	idxTotal, err := idxCardCmd.Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read event index card: %w", err)
	}
	arrTotal, err := arrCardCmd.Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read event arrival card: %w", err)
	}
	total := max(idxTotal, arrTotal)
	nowMs := s.nowMs()
	maxAgeMs := cfg.MaxAge.Milliseconds()

	eligible := make([]string, 0, len(ids))
	for i, cmd := range createdCmds {
		raw, cmdErr := cmd.Result()
		qualifies, qErr := eventReapCandidateQualifies(entKeys[i], raw, cmdErr, nowMs, maxAgeMs, cfg.MaxEntries, total)
		if qErr != nil {
			return nil, qErr
		}
		if qualifies {
			eligible = append(eligible, ids[i])
			if total > 0 {
				total--
			}
		}
	}
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, fmt.Errorf("redisstore: event reap preflight pipeline: %w", execErr)
	}
	return eligible, nil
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
	eligible, err := filterEligibleEventReapCandidates(ctx, s, ids, cfg)
	if err != nil || len(eligible) == 0 {
		return EventReapResult{}, err
	}
	loaded, err := s.LoadEventsBatch(ctx, eligible)
	if err != nil {
		return EventReapResult{}, err
	}
	keys, args, err := s.buildEventReapKeysAndArgs(eligible, loaded, cfg)
	if err != nil {
		return EventReapResult{}, err
	}
	reply, err := s.pin.Run(ctx, ControlEventReap, keys, args, s.writePin)
	if err != nil {
		return EventReapResult{}, translateControl(err)
	}
	return parseEventReapReply(reply)
}

func runDecisionTraceReap(ctx context.Context, s *EntityStore, idxKey string, ids []string, cfg DecisionTraceRetentionConfig) (int64, error) {
	keys := make([]string, 0, 2+len(ids)*2)
	args := make([]any, 0, 4+len(ids))
	keys = append(keys, idxKey, DecisionTraceCreatedIndexKey())
	args = append(args, s.nowMs(), cfg.MaxAge.Milliseconds(), cfg.MaxEntries, cfg.MinRetention.Milliseconds())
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

// ReapDecisionTraces atomically prunes up to limit expired or excess
// KindDecisionTrace entities while preserving any trace younger than
// cfg.MinRetention. When the creation-time index backfill is complete,
// candidates are selected in O(log N + batch) by created_ms score; otherwise
// it falls back to read-only metadata filtering over the canonical lex index.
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
	eligible, nextCursor, err := selectDecisionTraceReapCandidates(ctx, s, idxKey, cfg, cursor, limit)
	if err != nil || len(eligible) == 0 {
		return 0, nextCursor, err
	}
	reaped, err := runDecisionTraceReap(ctx, s, idxKey, eligible, cfg)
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
