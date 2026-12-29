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
	IndexedFilterJobs        int
	AlreadyCompleted         bool
}

const jobSecondaryIndexBackfillMarkerVersion = "2"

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
	switch raw {
	case jobSecondaryIndexBackfillMarkerVersion:
		return true, nil
	case "1":
		// Legacy v1 marker completed PR/dedupe/concurrency backfill before filter
		// indexes existed; re-run idempotently to populate state/tenant/repo/pool.
		return false, nil
	default:
		return false, fmt.Errorf("%w: malformed job secondary index backfill completion marker", ErrBadInput)
	}
}

type backfillEntryOutcome struct {
	prIndexed     bool
	dedupeIndexed bool
	concIndexed   bool
	filterIndexed bool
	retry         bool
}

func parseBackfillEntryReply(reply any) (prIndexed, dedupeIndexed, concIndexed bool, err error) {
	out, err := parseBackfillEntryOutcome(reply)
	if err != nil {
		return false, false, false, err
	}
	return out.prIndexed, out.dedupeIndexed, out.concIndexed, nil
}

func parseBackfillEntryOutcome(reply any) (backfillEntryOutcome, error) {
	items, ok := reply.([]any)
	if !ok || (len(items) != 3 && len(items) != 5) {
		return backfillEntryOutcome{}, fmt.Errorf("redisstore: malformed job secondary index backfill reply %T", reply)
	}
	var flags [5]bool
	for i, item := range items {
		n, ok := item.(int64)
		if !ok || (n != 0 && n != 1) {
			return backfillEntryOutcome{}, fmt.Errorf("redisstore: malformed job secondary index backfill reply element %d: %T", i, item)
		}
		flags[i] = n == 1
	}
	return backfillEntryOutcome{
		prIndexed:     flags[0],
		dedupeIndexed: flags[1],
		concIndexed:   flags[2],
		filterIndexed: flags[3],
		retry:         flags[4],
	}, nil
}

func jobBackfillExpectedRepoID(job domain.Job) int64 {
	if job.Impact == nil || job.Impact.RepositoryID < 1 {
		return 0
	}
	return job.Impact.RepositoryID
}

func (s *jobIndexStore) backfillOneJobSecondaryIndexes(ctx context.Context, raw json.RawMessage, seenConc map[string]struct{}, report *JobSecondaryIndexMigrationReport) error {
	curRaw := raw
	const maxAttempts = 3
	var lastJobID string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var job domain.Job
		if err := json.Unmarshal(curRaw, &job); err != nil {
			return fmt.Errorf("%w: decode job during secondary index backfill: %v", ErrBadInput, err)
		}
		lastJobID = job.ID
		idxKeys, err := jobSecondaryIndexKeysFromJob(job)
		if err != nil {
			return err
		}
		entKey, err := EntitySlotKey(domain.KindJob, job.ID)
		if err != nil {
			return err
		}
		reply, err := s.store.pin.Run(
			ctx,
			ControlJobIndexBackfillEntry,
			[]string{
				entKey, idxKeys.prKey, idxKeys.dedupeKey, JobConcurrencyQueuedIndexKey(),
				idxKeys.stateKey, idxKeys.tenantKey, idxKeys.repoKey, idxKeys.poolKey,
			},
			[]any{
				job.ID, idxKeys.concGroupMember,
				string(job.State), job.TenantID, jobBackfillExpectedRepoID(job), job.PoolID,
			},
			s.store.writePin,
		)
		if err != nil {
			return translateControl(err)
		}
		out, err := parseBackfillEntryOutcome(reply)
		if err != nil {
			return err
		}
		if out.retry {
			if attempt+1 == maxAttempts {
				break
			}
			reloaded, _, loadErr := s.store.Load(ctx, domain.KindJob, job.ID)
			if errors.Is(loadErr, ErrNotFound) {
				return nil
			}
			if loadErr != nil {
				return loadErr
			}
			curRaw = reloaded
			continue
		}
		recordBackfillEntryOutcome(out, idxKeys.concGroupMember, seenConc, report)
		return nil
	}
	return fmt.Errorf("%w: job %s changed concurrently during secondary index backfill after %d attempts", ErrRevisionMismatch, lastJobID, maxAttempts)
}

func recordBackfillEntryOutcome(out backfillEntryOutcome, concGroupMember string, seenConc map[string]struct{}, report *JobSecondaryIndexMigrationReport) {
	if out.prIndexed {
		report.IndexedPullRequestJobs++
	}
	if out.dedupeIndexed {
		report.IndexedDedupeJobs++
	}
	if out.concIndexed {
		if _, seen := seenConc[concGroupMember]; !seen {
			seenConc[concGroupMember] = struct{}{}
			report.IndexedConcurrencyGroups++
		}
	}
	if out.filterIndexed {
		report.IndexedFilterJobs++
	}
}

// BackfillJobSecondaryIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-job}:idx:conc_queued, {tenant:ctl-job}:idx:pr:<sha256>,
// {tenant:ctl-job}:idx:dedupe:<sha256>, and the filter indexes (state, tenant,
// repository, pool) from pre-existing jobs.
func (s *jobIndexStore) BackfillJobSecondaryIndexes(ctx context.Context, scanLimit int) (JobSecondaryIndexMigrationReport, error) {
	var report JobSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := JobSecondaryIndexBackfillCompleteKey()
	completed, err := jobSecondaryIndexBackfillCompleted(ctx, s.store, completeKey)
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
		raws, next, err := s.store.Scan(ctx, domain.KindJob, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedJobs++
			if err := s.store.backfillOneJobSecondaryIndexes(ctx, raw, seenConc, &report); err != nil {
				return report, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if _, err := s.store.pin.Run(ctx, ControlJobIndexBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}
