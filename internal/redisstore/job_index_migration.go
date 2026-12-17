package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobSecondaryIndexMigrationReport summarizes one startup backfill pass for
// the same-slot job secondary indexes.
type JobSecondaryIndexMigrationReport struct {
	ScannedJobs              int
	IndexedConcurrencyGroups int
	IndexedPullRequestJobs   int
	IndexedDedupeJobs        int
	AlreadyCompleted         bool
}

func jobSecondaryIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read job secondary index backfill completion: %w", err)
	}
	if raw != "1" {
		return false, fmt.Errorf("%w: malformed job secondary index backfill completion marker", ErrBadInput)
	}
	return true, nil
}

func jobSecondaryIndexNonterminal(state domain.JobState) bool {
	return state == domain.JobQueued || state == domain.JobDispatching ||
		state == domain.JobRunning || state == domain.JobReconciling
}

func parseBackfillEntryReply(reply any) (prIndexed, dedupeIndexed, concIndexed bool, err error) {
	items, ok := reply.([]any)
	if !ok || len(items) != 3 {
		return false, false, false, fmt.Errorf("redisstore: malformed job secondary index backfill reply %T", reply)
	}
	var flags [3]bool
	for i, item := range items {
		n, ok := item.(int64)
		if !ok || (n != 0 && n != 1) {
			return false, false, false, fmt.Errorf("redisstore: malformed job secondary index backfill reply element %d: %T", i, item)
		}
		flags[i] = n == 1
	}
	return flags[0], flags[1], flags[2], nil
}

func (s *EntityStore) backfillOneJobSecondaryIndexes(ctx context.Context, raw json.RawMessage, seenConc map[string]struct{}, report *JobSecondaryIndexMigrationReport) error {
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("%w: decode job during secondary index backfill: %v", ErrBadInput, err)
	}
	if !jobSecondaryIndexNonterminal(job.State) {
		return nil
	}
	idxKeys, err := jobSecondaryIndexKeysFromJob(job)
	if err != nil {
		return err
	}
	entKey, err := EntitySlotKey(domain.KindJob, job.ID)
	if err != nil {
		return err
	}
	reply, err := s.pin.Run(
		ctx,
		ControlJobIndexBackfillEntry,
		[]string{entKey, idxKeys.prKey, idxKeys.dedupeKey, JobConcurrencyQueuedIndexKey()},
		[]any{job.ID, idxKeys.concGroupMember},
		s.writePin,
	)
	if err != nil {
		return translateControl(err)
	}
	prIndexed, dedupeIndexed, concIndexed, err := parseBackfillEntryReply(reply)
	if err != nil {
		return err
	}
	if prIndexed {
		report.IndexedPullRequestJobs++
	}
	if dedupeIndexed {
		report.IndexedDedupeJobs++
	}
	if concIndexed {
		if _, seen := seenConc[idxKeys.concGroupMember]; !seen {
			seenConc[idxKeys.concGroupMember] = struct{}{}
			report.IndexedConcurrencyGroups++
		}
	}
	return nil
}

// BackfillJobSecondaryIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-job}:idx:conc_queued, {tenant:ctl-job}:idx:pr:<sha256>,
// and {tenant:ctl-job}:idx:dedupe:<sha256> from pre-existing non-terminal jobs.
func (s *EntityStore) BackfillJobSecondaryIndexes(ctx context.Context, scanLimit int) (JobSecondaryIndexMigrationReport, error) {
	var report JobSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := JobSecondaryIndexBackfillCompleteKey()
	completed, err := jobSecondaryIndexBackfillCompleted(ctx, s, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	seenConc := map[string]struct{}{}
	cursor := ""
	for {
		raws, next, err := s.Scan(ctx, domain.KindJob, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedJobs++
			if err := s.backfillOneJobSecondaryIndexes(ctx, raw, seenConc, &report); err != nil {
				return report, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if _, err := s.pin.Run(ctx, ControlJobIndexBackfillComplete, []string{completeKey}, nil, s.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}
