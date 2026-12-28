package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ScheduleTickReport summarizes one leader-elected scheduler tick pass.
type ScheduleTickReport struct {
	Scanned   int
	Admitted  int
	Skipped   int
	Buffered  int
	Cancelled int
	Errors    int
}

type scheduleFireOutcome struct {
	outcome   string
	jobID     *string
	cancelled bool
	updated   *domain.Schedule
}

func scheduleIdempotencyKey(scheduleID string, scheduledAt time.Time) string {
	return fmt.Sprintf("sched:%s:%d", scheduleID, scheduledAt.UTC().Unix())
}

// RunScheduleTick scans up to batchSize due schedules from "{tenant:ctl-schedule}:idx:due",
// enforces catchup windows, Source.cron_priority_cap, and overlap policies, and admits
// jobs through Service.CreateJob with deterministic Idempotency-Key values.
func (s *Service) RunScheduleTick(ctx context.Context, batchSize int) (ScheduleTickReport, error) {
	var report ScheduleTickReport
	if batchSize < 1 {
		batchSize = s.cfg.DefaultPageLimit
	}
	now := s.nowUTC()
	ids, err := s.deps.Aux.ListDueScheduleIDs(ctx, now, batchSize)
	if err != nil {
		return report, translateError(err)
	}
	if len(ids) == 0 {
		return report, nil
	}
	loaded, err := s.deps.Aux.LoadSchedulesBatch(ctx, ids)
	if err != nil {
		return report, translateError(err)
	}
	for i, item := range loaded {
		id := ids[i]
		if !item.Found {
			_ = s.deps.Aux.SyncScheduleDueIndex(ctx, id, nil, true)
			continue
		}
		var sched domain.Schedule
		if err := json.Unmarshal(item.Payload, &sched); err != nil {
			report.Errors++
			continue
		}
		report.Scanned++
		s.processDueSchedule(ctx, sched, now, &report)
	}
	return report, nil
}

func (s *Service) processDueSchedule(ctx context.Context, sched domain.Schedule, now time.Time, report *ScheduleTickReport) {
	if sched.Paused {
		_ = s.syncScheduleDueProjection(ctx, sched)
		return
	}
	dueAt := sched.DueAt()
	if dueAt == nil || dueAt.After(now) {
		_ = s.syncScheduleDueProjection(ctx, sched)
		return
	}

	// Determine whether we are firing a buffered run or the scheduled next_run_at.
	isBuffered := sched.BufferedScheduledAt != nil && !sched.BufferedScheduledAt.After(now)
	scheduledAt := *dueAt
	if isBuffered {
		scheduledAt = sched.BufferedScheduledAt.UTC()
	}

	// Catchup window check applies to non-buffered ticks.
	if !isBuffered && sched.CatchupWindowSec > 0 && now.Sub(scheduledAt) > time.Duration(sched.CatchupWindowSec)*time.Second {
		if err := s.advanceScheduleCursor(ctx, sched, now, nil, nil, false); err != nil {
			report.Errors++
			return
		}
		report.Skipped++
		return
	}

	// Enforce Source.cron_priority_cap before admission.
	if err := s.enforceSourceCronPriorityCap(ctx, sched.JobTemplate.SourceID, sched.JobTemplate.Priority); err != nil {
		_ = s.advanceScheduleCursor(ctx, sched, now, nil, nil, isBuffered)
		report.Errors++
		return
	}

	fireRes, err := s.fireScheduleInstance(ctx, sched, scheduledAt, sched.OverlapPolicy, scheduleIdempotencyKey(sched.ID, scheduledAt), false, true)
	if err != nil {
		report.Errors++
		return
	}
	if fireRes.cancelled {
		report.Cancelled++
	}
	switch fireRes.outcome {
	case "admitted":
		report.Admitted++
	case "buffered":
		report.Buffered++
	default:
		report.Skipped++
	}
}

func (s *Service) fireScheduleInstance(
	ctx context.Context,
	sched domain.Schedule,
	scheduledAt time.Time,
	policy domain.ScheduleOverlapPolicy,
	idemKey string,
	dryRun bool,
	advanceNext bool,
) (scheduleFireOutcome, error) {
	activeJob, isActive, err := s.loadActiveScheduleJob(ctx, sched.LastJobID)
	if err != nil {
		return scheduleFireOutcome{}, err
	}

	var cancelled bool
	if isActive {
		switch policy {
		case domain.OverlapSkip:
			if advanceNext && !dryRun {
				if err := s.advanceScheduleCursor(ctx, sched, scheduledAt, nil, nil, false); err != nil {
					return scheduleFireOutcome{}, err
				}
			}
			return scheduleFireOutcome{outcome: "skipped"}, nil

		case domain.OverlapBufferOne:
			if !dryRun {
				bufTime := scheduledAt.UTC()
				if sched.BufferedScheduledAt != nil {
					bufTime = sched.BufferedScheduledAt.UTC()
				}
				if err := s.advanceScheduleCursor(ctx, sched, scheduledAt, nil, &bufTime, false); err != nil {
					return scheduleFireOutcome{}, err
				}
			}
			return scheduleFireOutcome{outcome: "buffered"}, nil

		case domain.OverlapCancelOther:
			if !dryRun {
				if _, _, err := s.CancelJob(ctx, MutateOptions{
					IdempotencyKey: idemKey + ":cancel",
					TenantID:       activeJob.TenantID,
				}, activeJob.ID); err != nil {
					return scheduleFireOutcome{}, err
				}
				cancelled = true
			}

		case domain.OverlapAllow:
			// Proceed with admission alongside the active job.
		}
	}

	job := buildScheduledJob(sched, idemKey)
	created, _, err := s.CreateJob(ctx, MutateOptions{
		IdempotencyKey: idemKey,
		TenantID:       sched.JobTemplate.TenantID,
		DryRun:         dryRun,
	}, job)
	if err != nil {
		return scheduleFireOutcome{}, err
	}
	jobID := created.ID
	if dryRun {
		return scheduleFireOutcome{outcome: "admitted", jobID: &jobID, cancelled: cancelled}, nil
	}

	now := s.nowUTC()
	nextSched := sched
	nextSched.LastRunAt = &now
	nextSched.LastJobID = &jobID
	if sched.BufferedScheduledAt != nil && sched.BufferedScheduledAt.UTC().Equal(scheduledAt.UTC()) {
		nextSched.BufferedScheduledAt = nil
	}
	if advanceNext && !nextSched.Paused {
		base := scheduledAt
		if nextSched.NextRunAt != nil && nextSched.NextRunAt.After(base) {
			base = *nextSched.NextRunAt
		}
		if nextSched.NextRunAt == nil || !nextSched.NextRunAt.After(now) {
			nextFire, err := nextSched.NextFireAfter(base)
			if err != nil {
				return scheduleFireOutcome{}, translateError(err)
			}
			nextSched.NextRunAt = &nextFire
		}
	}
	ifMatch := domain.ETag(sched.Revision)
	updated, _, err := s.PutSchedule(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched)
	if err != nil {
		return scheduleFireOutcome{}, err
	}
	return scheduleFireOutcome{
		outcome:   "admitted",
		jobID:     &jobID,
		cancelled: cancelled,
		updated:   &updated,
	}, nil
}

func (s *Service) advanceScheduleCursor(ctx context.Context, sched domain.Schedule, after time.Time, lastJobID *string, buffered *time.Time, clearBuffered bool) error {
	nextSched := sched
	if lastJobID != nil {
		nextSched.LastJobID = lastJobID
	}
	if clearBuffered {
		nextSched.BufferedScheduledAt = nil
	} else if buffered != nil {
		b := buffered.UTC()
		nextSched.BufferedScheduledAt = &b
	}
	if !nextSched.Paused {
		base := after
		if nextSched.NextRunAt != nil && nextSched.NextRunAt.After(base) {
			base = *nextSched.NextRunAt
		}
		nextFire, err := nextSched.NextFireAfter(base)
		if err != nil {
			return translateError(err)
		}
		nextSched.NextRunAt = &nextFire
	}
	ifMatch := domain.ETag(sched.Revision)
	_, _, err := s.PutSchedule(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched)
	return err
}

func (s *Service) loadActiveScheduleJob(ctx context.Context, lastJobID *string) (domain.Job, bool, error) {
	if lastJobID == nil || *lastJobID == "" {
		return domain.Job{}, false, nil
	}
	job, _, err := s.GetJob(ctx, *lastJobID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return domain.Job{}, false, nil
		}
		return domain.Job{}, false, err
	}
	return job, jobCancellableActive(job.State), nil
}

func buildScheduledJob(sched domain.Schedule, idemKey string) domain.Job {
	tpl := sched.JobTemplate
	var resOverride *domain.Resources
	if tpl.ResourcesOverride != nil {
		copied := *tpl.ResourcesOverride
		if copied.DiskBytes != nil {
			d := *copied.DiskBytes
			copied.DiskBytes = &d
		}
		resOverride = &copied
	}
	var budgetID *string
	if tpl.BudgetID != nil {
		b := *tpl.BudgetID
		budgetID = &b
	}
	return domain.Job{
		TenantID:          tpl.TenantID,
		PoolID:            tpl.PoolID,
		SourceID:          tpl.SourceID,
		ProfileID:         tpl.ProfileID,
		Priority:          tpl.Priority,
		TrustTier:         tpl.TrustTier,
		HandoffMode:       tpl.HandoffMode,
		EstimatedUnits:    tpl.EstimatedUnits,
		ResourcesOverride: resOverride,
		IdempotencyKey:    idemKey,
		BudgetID:          budgetID,
		State:             domain.JobQueued,
	}
}
