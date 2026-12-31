package redisstore

import (
	"context"
	"errors"
	"fmt"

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
