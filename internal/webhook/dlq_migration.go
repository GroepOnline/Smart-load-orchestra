package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

var (
	dlqIndexBackfillMarkerField   = "version"
	dlqIndexBackfillMarkerVersion = "1"
)

// DeadLetterDestinationScanner enumerates configured webhook destinations
// stored under "{tenant:ctl-webhook-destination}:*".
type DeadLetterDestinationScanner interface {
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// DeadLetterIndexMigrationReport summarizes one idempotent startup backfill
// pass for per-subscription "{dlq:<subId>}:idx" ZSET indexes.
type DeadLetterIndexMigrationReport struct {
	ScannedDestinations int
	BackfilledQueues    int
	ScannedEntries      int
	IndexedEntries      int
	AlreadyCompleted    bool
}

func deadLetterIndexBackfillCompleted(ctx context.Context, slots redisstore.SlotClientProvider, key string) (bool, error) {
	c, err := slots.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.HGet(ctx, key, dlqIndexBackfillMarkerField).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("webhook: read dead-letter index backfill completion: %w", err)
	}
	if raw == dlqIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("webhook: malformed dead-letter index backfill completion marker %q", raw)
}

func deadLetterIndexMembersFromHScan(dlqKey string, kvs []string) ([]redis.Z, error) {
	if len(kvs)%2 != 0 {
		return nil, fmt.Errorf("webhook: malformed HSCAN reply length %d for %q", len(kvs), dlqKey)
	}
	members := make([]redis.Z, 0, len(kvs)/2)
	for i := 0; i < len(kvs); i += 2 {
		fieldID, raw := kvs[i], kvs[i+1]
		var entry DeadLetter
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			return nil, fmt.Errorf("webhook: decode dead letter %q in %q during index backfill: %w", fieldID, dlqKey, err)
		}
		id := entry.ID
		if id == "" {
			id = fieldID
		}
		members = append(members, redis.Z{
			Score:  0,
			Member: formatDeadLetterIndexMember(entry.FirstFailedAt, id),
		})
	}
	return members, nil
}

func backfillOneDeadLetterQueue(
	ctx context.Context,
	slots redisstore.SlotClientProvider,
	subID string,
	batchSize int,
	report *DeadLetterIndexMigrationReport,
) error {
	dlqKey, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		return err
	}
	idxKey, err := redisstore.DeadLetterIndexKey(subID)
	if err != nil {
		return err
	}
	c, err := slots.Cmdable(ctx, dlqKey)
	if err != nil {
		return err
	}
	totalDepth, err := c.HLen(ctx, dlqKey).Result()
	if err != nil {
		return fmt.Errorf("webhook: check dead-letter depth for %q: %w", subID, err)
	}
	if totalDepth == 0 {
		return nil
	}
	report.BackfilledQueues++
	var hscanCursor uint64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		kvs, nextCursor, err := c.HScan(ctx, dlqKey, hscanCursor, "", int64(batchSize)).Result()
		if err != nil {
			return fmt.Errorf("webhook: scan dead-letter hash %q: %w", dlqKey, err)
		}
		members, err := deadLetterIndexMembersFromHScan(dlqKey, kvs)
		if err != nil {
			return err
		}
		if len(members) > 0 {
			added, err := c.ZAdd(ctx, idxKey, members...).Result()
			if err != nil {
				return fmt.Errorf("webhook: backfill dead-letter index %q: %w", idxKey, err)
			}
			report.ScannedEntries += len(members)
			report.IndexedEntries += int(added)
		}
		hscanCursor = nextCursor
		if hscanCursor == 0 {
			break
		}
	}
	return nil
}

// BackfillDeadLetterIndexes performs a one-time idempotent startup backfill
// that enumerates configured webhook destinations from
// "{tenant:ctl-webhook-destination}:*", scans each non-empty "{dlq:<subId>}"
// hash in bounded HSCAN batches, populates missing members in
// "{dlq:<subId>}:idx", and writes a versioned completion marker.
func BackfillDeadLetterIndexes(
	ctx context.Context,
	destinations DeadLetterDestinationScanner,
	slots redisstore.SlotClientProvider,
	batchSize int,
) (DeadLetterIndexMigrationReport, error) {
	var report DeadLetterIndexMigrationReport
	if err := validateDeadLetterBackfillArgs(destinations, slots, batchSize); err != nil {
		return report, err
	}
	completeKey := redisstore.DeadLetterIndexBackfillCompleteKey()
	completed, err := deadLetterIndexBackfillCompleted(ctx, slots, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		raws, next, err := destinations.Scan(ctx, domain.KindWebhookDestination, cursor, batchSize)
		if err != nil {
			return report, fmt.Errorf("webhook: scan webhook destinations during dead-letter index backfill: %w", err)
		}
		for _, raw := range raws {
			var dest struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(raw, &dest); err != nil {
				return report, fmt.Errorf("webhook: decode webhook destination during dead-letter index backfill: %w", err)
			}
			if dest.ID == "" {
				return report, fmt.Errorf("webhook: webhook destination missing id during dead-letter index backfill")
			}
			report.ScannedDestinations++
			if err := backfillOneDeadLetterQueue(ctx, slots, dest.ID, batchSize, &report); err != nil {
				return report, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	c, err := slots.Cmdable(ctx, completeKey)
	if err != nil {
		return report, err
	}
	if err := c.HSet(ctx, completeKey, dlqIndexBackfillMarkerField, dlqIndexBackfillMarkerVersion).Err(); err != nil {
		return report, fmt.Errorf("webhook: mark dead-letter index backfill complete: %w", err)
	}
	return report, nil
}

func validateDeadLetterBackfillArgs(
	destinations DeadLetterDestinationScanner,
	slots redisstore.SlotClientProvider,
	batchSize int,
) error {
	if destinations == nil {
		return fmt.Errorf("webhook: destination scanner is required")
	}
	if slots == nil {
		return fmt.Errorf("webhook: slot client provider is required")
	}
	if batchSize < 1 {
		return fmt.Errorf("webhook: dead-letter index backfill batch size must be positive")
	}
	return nil
}
