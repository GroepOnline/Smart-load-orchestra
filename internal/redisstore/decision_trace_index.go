package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const decisionTraceCreatedIndexBackfillMarkerVersion = "1"

// DecisionTraceCreatedIndexKey returns the same-slot creation-time sorted set
// "{tenant:ctl-decision-trace}:idx:created" tracking decision-trace IDs scored
// by created_ms so retention can select oldest eligible traces in O(log N + batch).
func DecisionTraceCreatedIndexKey() string {
	return "{tenant:ctl-decision-trace}:idx:created"
}

// DecisionTraceCreatedIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time decision-trace creation-time startup backfill.
func DecisionTraceCreatedIndexBackfillCompleteKey() string {
	return "{tenant:ctl-decision-trace}:idx-created-backfill-complete"
}

// DecisionTraceCreatedIndexMigrationReport summarizes one startup backfill pass
// for "{tenant:ctl-decision-trace}:idx:created".
type DecisionTraceCreatedIndexMigrationReport struct {
	ScannedTraces    int
	IndexedTraces    int
	AlreadyCompleted bool
}

// DecisionTraceCreatedIndexBackfillCompleted reports whether the durable
// decision-trace creation-time startup backfill completion marker is set.
func (s *decisionTraceIndexStore) DecisionTraceCreatedIndexBackfillCompleted(ctx context.Context) (bool, error) {
	key := DecisionTraceCreatedIndexBackfillCompleteKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read decision trace created index backfill completion: %w", err)
	}
	if raw == decisionTraceCreatedIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed decision trace created index backfill completion marker", ErrBadInput)
}

// BackfillDecisionTraceCreatedIndex performs a one-time idempotent startup
// backfill indexing pre-existing KindDecisionTrace entities into
// "{tenant:ctl-decision-trace}:idx:created" scored by created_ms, then writes
// the durable completion marker in the same slot.
func (s *decisionTraceIndexStore) BackfillDecisionTraceCreatedIndex(ctx context.Context, scanLimit int) (DecisionTraceCreatedIndexMigrationReport, error) {
	var report DecisionTraceCreatedIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completed, err := s.DecisionTraceCreatedIndexBackfillCompleted(ctx)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	idxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		return report, err
	}
	createdIdxKey := DecisionTraceCreatedIndexKey()
	cursor := ""
	for {
		ids, next, err := s.store.scanLexMembers(ctx, idxKey, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, id := range ids {
			report.ScannedTraces++
			entKey, err := EntitySlotKey(domain.KindDecisionTrace, id)
			if err != nil {
				return report, err
			}
			reply, err := s.store.pin.Run(ctx, ControlDecisionTraceCreatedBackfillEntry,
				[]string{entKey, createdIdxKey},
				[]any{id},
				s.store.writePin)
			if err != nil {
				return report, translateControl(err)
			}
			indexed, err := int64Reply(reply)
			if err != nil {
				return report, err
			}
			if indexed == 1 {
				report.IndexedTraces++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	completeKey := DecisionTraceCreatedIndexBackfillCompleteKey()
	if _, err := s.store.pin.Run(ctx, ControlDecisionTraceCreatedBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}

func selectDecisionTraceReapCandidates(ctx context.Context, s *EntityStore, idxKey string, cfg DecisionTraceRetentionConfig, cursor string, limit int) ([]string, string, error) {
	backfilled, err := s.DecisionTraceCreatedIndexBackfillCompleted(ctx)
	if err != nil {
		return nil, "", err
	}
	if backfilled {
		eligible, err := selectIndexedDecisionTraceReapCandidates(ctx, s, idxKey, cfg, limit)
		return eligible, "", err
	}
	ids, nextCursor, err := s.scanLexMembers(ctx, idxKey, cursor, limit)
	if err != nil || len(ids) == 0 {
		return nil, "", err
	}
	eligible, err := filterFallbackDecisionTraceReapCandidates(ctx, s, idxKey, ids, cfg)
	if err != nil {
		return nil, "", err
	}
	return eligible, nextCursor, nil
}

func decisionTraceIndexedStopScore(nowMs int64, cfg DecisionTraceRetentionConfig, total int64) (string, bool) {
	maxAgeMs := cfg.MaxAge.Milliseconds()
	minRetMs := cfg.MinRetention.Milliseconds()
	if cfg.MaxEntries > 0 && total > cfg.MaxEntries {
		if minRetMs > 0 {
			return strconv.FormatInt(nowMs-minRetMs, 10), true
		}
		return "+inf", true
	}
	if maxAgeMs == 0 {
		return "", false
	}
	return "(" + strconv.FormatInt(nowMs-maxAgeMs, 10), true
}

func filterIndexedDecisionTraceEntries(entries []redis.Z, nowMs int64, cfg DecisionTraceRetentionConfig, total int64) []string {
	maxAgeMs := cfg.MaxAge.Milliseconds()
	minRetMs := cfg.MinRetention.Milliseconds()
	eligible := make([]string, 0, len(entries))
	for _, entry := range entries {
		id, ok := entry.Member.(string)
		if !ok || id == "" {
			continue
		}
		ageMs := max(int64(0), nowMs-int64(entry.Score))
		if minRetMs > 0 && ageMs < minRetMs {
			continue
		}
		expired := maxAgeMs > 0 && ageMs > maxAgeMs
		excess := cfg.MaxEntries > 0 && total > cfg.MaxEntries
		if !expired && !excess {
			break
		}
		eligible = append(eligible, id)
		if total > 0 {
			total--
		}
	}
	return eligible
}

func selectIndexedDecisionTraceReapCandidates(ctx context.Context, s *EntityStore, idxKey string, cfg DecisionTraceRetentionConfig, limit int) ([]string, error) {
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	total, err := c.ZCard(ctx, idxKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read decision trace index card: %w", err)
	}
	if total == 0 {
		return nil, nil
	}
	nowMs := s.nowMs()
	stopScore, ok := decisionTraceIndexedStopScore(nowMs, cfg, total)
	if !ok {
		return nil, nil
	}
	entries, err := c.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
		Key:     DecisionTraceCreatedIndexKey(),
		Start:   "-inf",
		Stop:    stopScore,
		ByScore: true,
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: scan decision trace created index: %w", err)
	}
	if len(entries) == 0 {
		return nil, nil
	}
	return filterIndexedDecisionTraceEntries(entries, nowMs, cfg, total), nil
}

func parseInt64(raw string) (int64, bool) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func fallbackDecisionTraceQualifies(entKey, raw string, err error, entExists bool, nowMs int64, cfg DecisionTraceRetentionConfig, overCap bool) (bool, error) {
	if errors.Is(err, redis.Nil) {
		return !entExists || cfg.MinRetention.Milliseconds() <= 0, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read decision trace created_ms %q: %w", entKey, err)
	}
	createdMs, ok := parseInt64(raw)
	ageMs := int64(0)
	if ok && nowMs > createdMs {
		ageMs = nowMs - createdMs
	}
	minRetMs := cfg.MinRetention.Milliseconds()
	if minRetMs > 0 && (!ok || ageMs < minRetMs) {
		return false, nil
	}
	maxAgeMs := cfg.MaxAge.Milliseconds()
	expired := maxAgeMs > 0 && ok && ageMs > maxAgeMs
	return expired || overCap, nil
}

func filterFallbackDecisionTraceReapCandidates(ctx context.Context, s *EntityStore, idxKey string, ids []string, cfg DecisionTraceRetentionConfig) ([]string, error) {
	entKeys, err := resolveEntitySlotKeys(domain.KindDecisionTrace, ids)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	pipe := c.Pipeline()
	totalCmd := pipe.ZCard(ctx, idxKey)
	existsCmds := make([]*redis.IntCmd, len(ids))
	createdCmds := make([]*redis.StringCmd, len(ids))
	for i, entKey := range entKeys {
		existsCmds[i] = pipe.Exists(ctx, entKey)
		createdCmds[i] = pipe.HGet(ctx, entKey, "created_ms")
	}
	_, execErr := pipe.Exec(ctx)

	total, err := totalCmd.Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read decision trace index card: %w", err)
	}
	nowMs := s.nowMs()
	overCap := cfg.MaxEntries > 0 && total > cfg.MaxEntries

	eligible := make([]string, 0, len(ids))
	for i, cmd := range createdCmds {
		existsN, existsErr := existsCmds[i].Result()
		if existsErr != nil {
			return nil, fmt.Errorf("redisstore: check decision trace existence %q: %w", entKeys[i], existsErr)
		}
		raw, cmdErr := cmd.Result()
		qualifies, qErr := fallbackDecisionTraceQualifies(entKeys[i], raw, cmdErr, existsN > 0, nowMs, cfg, overCap)
		if qErr != nil {
			return nil, qErr
		}
		if qualifies {
			eligible = append(eligible, ids[i])
		}
	}
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, fmt.Errorf("redisstore: decision trace reap preflight pipeline: %w", execErr)
	}
	return eligible, nil
}
