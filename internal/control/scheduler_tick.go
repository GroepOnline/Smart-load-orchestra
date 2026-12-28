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
	scheduledAt, isBuffered, ok := resolveDueScheduleTick(sched, now)
	if !ok {
		_ = s.syncScheduleDueProjection(ctx, sched)
		return
	}
	if isDueScheduleStale(sched, scheduledAt, now, isBuffered) {
		if _, err := s.advanceScheduleCursor(ctx, sched, now, nil, nil, false, true); err != nil {
			report.Errors++
			return
		}
		report.Skipped++
		return
	}
	if err := s.enforceSourceCronPriorityCap(ctx, sched.JobTemplate.SourceID, sched.JobTemplate.Priority); err != nil {
		_, _ = s.advanceScheduleCursor(ctx, sched, now, nil, nil, isBuffered, true)
		report.Errors++
		return
	}
	fireRes, err := s.fireScheduleInstance(ctx, sched, scheduledAt, sched.OverlapPolicy, scheduleIdempotencyKey(sched.ID, scheduledAt), false, true)
	if err != nil {
		report.Errors++
		return
	}
	recordScheduleFireReport(report, fireRes)
}

func resolveDueScheduleTick(sched domain.Schedule, now time.Time) (time.Time, bool, bool) {
	if sched.Paused {
		return time.Time{}, false, false
	}
	dueAt := sched.DueAt()
	if dueAt == nil || dueAt.After(now) {
		return time.Time{}, false, false
	}
	if sched.BufferedScheduledAt != nil && !sched.BufferedScheduledAt.After(now) {
		return sched.BufferedScheduledAt.UTC(), true, true
	}
	return *dueAt, false, true
}

func isDueScheduleStale(sched domain.Schedule, scheduledAt, now time.Time, isBuffered bool) bool {
	return !isBuffered && sched.CatchupWindowSec > 0 && now.Sub(scheduledAt) > time.Duration(sched.CatchupWindowSec)*time.Second
}

func recordScheduleFireReport(report *ScheduleTickReport, fireRes scheduleFireOutcome) {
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
	cancelled := false
	if isActive {
		res, handled, err := s.handleActiveScheduleOverlap(ctx, sched, activeJob, scheduledAt, policy, idemKey, dryRun, advanceNext)
		if err != nil || handled {
			return res, err
		}
		cancelled = res.cancelled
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
	updated, err := s.updateScheduleAfterFire(ctx, sched, scheduledAt, jobID, advanceNext)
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

func (s *Service) handleActiveScheduleOverlap(
	ctx context.Context,
	sched domain.Schedule,
	activeJob domain.Job,
	scheduledAt time.Time,
	policy domain.ScheduleOverlapPolicy,
	idemKey string,
	dryRun bool,
	advanceNext bool,
) (scheduleFireOutcome, bool, error) {
	now := s.nowUTC()
	switch policy {
	case domain.OverlapSkip:
		if advanceNext && !dryRun {
			updated, err := s.advanceScheduleCursor(ctx, sched, now, nil, nil, sched.BufferedScheduledAt != nil, true)
			if err != nil {
				return scheduleFireOutcome{}, true, err
			}
			return scheduleFireOutcome{outcome: "skipped", updated: &updated}, true, nil
		}
		return scheduleFireOutcome{outcome: "skipped"}, true, nil

	case domain.OverlapBufferOne:
		return s.handleBufferOneOverlap(ctx, sched, scheduledAt, now, dryRun, advanceNext)

	case domain.OverlapCancelOther:
		if !dryRun {
			if _, _, err := s.CancelJob(ctx, MutateOptions{
				IdempotencyKey: idemKey + ":cancel",
				TenantID:       activeJob.TenantID,
			}, activeJob.ID); err != nil {
				return scheduleFireOutcome{}, true, err
			}
			return scheduleFireOutcome{cancelled: true}, false, nil
		}
		return scheduleFireOutcome{}, false, nil

	default:
		return scheduleFireOutcome{}, false, nil
	}
}

func (s *Service) handleBufferOneOverlap(ctx context.Context, sched domain.Schedule, scheduledAt, now time.Time, dryRun, advanceNext bool) (scheduleFireOutcome, bool, error) {
	if dryRun {
		return scheduleFireOutcome{outcome: "buffered"}, true, nil
	}
	bufTime := scheduledAt.UTC()
	if sched.BufferedScheduledAt != nil {
		bufTime = sched.BufferedScheduledAt.UTC()
	}
	needSetBuffered := sched.BufferedScheduledAt == nil
	needAdvanceNext := advanceNext && !sched.Paused && (sched.NextRunAt == nil || !sched.NextRunAt.After(now))
	if !needSetBuffered && !needAdvanceNext {
		return scheduleFireOutcome{outcome: "buffered"}, true, nil
	}
	updated, err := s.advanceScheduleCursor(ctx, sched, now, nil, &bufTime, false, needAdvanceNext)
	if err != nil {
		return scheduleFireOutcome{}, true, err
	}
	return scheduleFireOutcome{outcome: "buffered", updated: &updated}, true, nil
}

func (s *Service) updateScheduleAfterFire(ctx context.Context, sched domain.Schedule, scheduledAt time.Time, jobID string, advanceNext bool) (domain.Schedule, error) {
	now := s.nowUTC()
	nextSched := sched
	nextSched.LastRunAt = &now
	nextSched.LastJobID = &jobID
	if sched.BufferedScheduledAt != nil && sched.BufferedScheduledAt.UTC().Equal(scheduledAt.UTC()) {
		nextSched.BufferedScheduledAt = nil
	}
	if advanceNext && !nextSched.Paused && (nextSched.NextRunAt == nil || !nextSched.NextRunAt.After(now)) {
		base := scheduledAt
		if nextSched.NextRunAt != nil && nextSched.NextRunAt.After(base) {
			base = *nextSched.NextRunAt
		}
		nextFire, err := nextSched.NextFireAfter(base)
		if err != nil {
			return domain.Schedule{}, translateError(err)
		}
		nextSched.NextRunAt = &nextFire
	}
	ifMatch := domain.ETag(sched.Revision)
	updated, _, err := s.PutSchedule(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched)
	return updated, err
}

func (s *Service) advanceScheduleCursor(ctx context.Context, sched domain.Schedule, after time.Time, lastJobID *string, buffered *time.Time, clearBuffered, advanceNext bool) (domain.Schedule, error) {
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
	if advanceNext && !nextSched.Paused && (nextSched.NextRunAt == nil || !nextSched.NextRunAt.After(after)) {
		base := after
		if nextSched.NextRunAt != nil && nextSched.NextRunAt.After(base) {
			base = *nextSched.NextRunAt
		}
		nextFire, err := nextSched.NextFireAfter(base)
		if err != nil {
			return domain.Schedule{}, translateError(err)
		}
		nextSched.NextRunAt = &nextFire
	}
	ifMatch := domain.ETag(sched.Revision)
	updated, _, err := s.PutSchedule(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched)
	return updated, err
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
