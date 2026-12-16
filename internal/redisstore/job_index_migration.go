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

func backfillOneJobSecondaryIndexes(ctx context.Context, c redis.Cmdable, raw json.RawMessage, seenConc map[string]struct{}, report *JobSecondaryIndexMigrationReport) error {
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
	if idxKeys.prKey != JobPullRequestNoopIndexKey() {
		if err := c.ZAdd(ctx, idxKeys.prKey, redis.Z{Score: 0, Member: job.ID}).Err(); err != nil {
			return fmt.Errorf("redisstore: backfill pull-request index for %q: %w", job.ID, err)
		}
		report.IndexedPullRequestJobs++
	}
	if job.State == domain.JobQueued && idxKeys.dedupeKey != JobDedupeNoopIndexKey() {
		if err := c.ZAdd(ctx, idxKeys.dedupeKey, redis.Z{Score: 0, Member: job.ID}).Err(); err != nil {
			return fmt.Errorf("redisstore: backfill dedupe index for %q: %w", job.ID, err)
		}
		report.IndexedDedupeJobs++
	}
	if job.State == domain.JobQueued && idxKeys.concGroupMember != "" {
		if err := c.ZAdd(ctx, JobConcurrencyQueuedIndexKey(), redis.Z{Score: 0, Member: idxKeys.concGroupMember}).Err(); err != nil {
			return fmt.Errorf("redisstore: backfill concurrency index for %q: %w", job.ID, err)
		}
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
	c, err := s.pin.Cmdable(ctx, completeKey)
	if err != nil {
		return report, err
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
			if err := backfillOneJobSecondaryIndexes(ctx, c, raw, seenConc, &report); err != nil {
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
