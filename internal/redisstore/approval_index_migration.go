package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ApprovalSecondaryIndexMigrationReport summarizes one startup backfill pass
// for the same-slot approval secondary indexes.
type ApprovalSecondaryIndexMigrationReport struct {
	ScannedApprovals       int
	IndexedActiveApprovals int
	IndexedConsumedTokens  int
	AlreadyCompleted       bool
}

const approvalSecondaryIndexBackfillMarkerVersion = "1"

func approvalSecondaryIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read approval secondary index backfill completion: %w", err)
	}
	if raw == approvalSecondaryIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed approval secondary index backfill completion marker", ErrBadInput)
}

type approvalBackfillOutcome struct {
	activeIndexed   bool
	consumedIndexed bool
	retry           bool
}

func parseApprovalBackfillOutcome(reply any) (approvalBackfillOutcome, error) {
	items, ok := reply.([]any)
	if !ok || len(items) != 3 {
		return approvalBackfillOutcome{}, fmt.Errorf("redisstore: malformed approval secondary index backfill reply %T", reply)
	}
	var flags [3]bool
	for i, item := range items {
		n, ok := item.(int64)
		if !ok || (n != 0 && n != 1) {
			return approvalBackfillOutcome{}, fmt.Errorf("redisstore: malformed approval secondary index backfill reply element %d: %T", i, item)
		}
		flags[i] = n == 1
	}
	return approvalBackfillOutcome{
		activeIndexed:   flags[0],
		consumedIndexed: flags[1],
		retry:           flags[2],
	}, nil
}

func (s *approvalIndexStore) backfillOneApprovalSecondaryIndexes(ctx context.Context, raw json.RawMessage, report *ApprovalSecondaryIndexMigrationReport) error {
	curRaw := raw
	const maxAttempts = 3
	var lastApprovalID string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var a domain.Approval
		if err := json.Unmarshal(curRaw, &a); err != nil {
			return fmt.Errorf("%w: decode approval during secondary index backfill: %v", ErrBadInput, err)
		}
		lastApprovalID = a.ID
		spec, err := approvalIndexSpecFromApproval(a)
		if err != nil {
			return err
		}
		entKey, err := EntitySlotKey(domain.KindApproval, a.ID)
		if err != nil {
			return err
		}
		expectedToken := ""
		if a.Consumption != nil {
			expectedToken = a.Consumption.Token
		}
		reply, err := s.store.pin.Run(
			ctx,
			ControlApprovalIndexBackfillEntry,
			[]string{entKey, spec.activeKey, ApprovalConsumedIndexKey()},
			[]any{a.ID, string(a.Action), a.ResourceID, string(a.Status), expectedToken},
			s.store.writePin,
		)
		if err != nil {
			return translateControl(err)
		}
		out, err := parseApprovalBackfillOutcome(reply)
		if err != nil {
			return err
		}
		if out.retry {
			if attempt+1 == maxAttempts {
				break
			}
			reloaded, _, loadErr := s.store.Load(ctx, domain.KindApproval, a.ID)
			if errors.Is(loadErr, ErrNotFound) {
				return nil
			}
			if loadErr != nil {
				return loadErr
			}
			curRaw = reloaded
			continue
		}
		if out.activeIndexed {
			report.IndexedActiveApprovals++
		}
		if out.consumedIndexed {
			report.IndexedConsumedTokens++
		}
		return nil
	}
	return fmt.Errorf("%w: approval %s changed concurrently during secondary index backfill after %d attempts", ErrRevisionMismatch, lastApprovalID, maxAttempts)
}

// BackfillApprovalSecondaryIndexes performs a one-time idempotent startup
// backfill populating {tenant:ctl-approval}:idx:active:<sha256> and
// {tenant:ctl-approval}:idx:consumed from pre-existing KindApproval records,
// and records a durable completion marker in {tenant:ctl-approval}.
func (s *approvalIndexStore) BackfillApprovalSecondaryIndexes(ctx context.Context, scanLimit int) (ApprovalSecondaryIndexMigrationReport, error) {
	var report ApprovalSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := ApprovalSecondaryIndexBackfillCompleteKey()
	completed, err := approvalSecondaryIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindApproval, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedApprovals++
			if err := s.store.backfillOneApprovalSecondaryIndexes(ctx, raw, &report); err != nil {
				return report, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if _, err := s.store.pin.Run(ctx, ControlApprovalIndexBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}
