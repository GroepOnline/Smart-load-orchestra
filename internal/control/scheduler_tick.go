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
	jobIDs    []string
	cancelled bool
	updated   *domain.Schedule
}

type prefetchedSource struct {
	found bool
	src   domain.Source
}

type prefetchedJob struct {
	found bool
	job   domain.Job
}

type scheduleTickPrefetch struct {
	sources map[string]prefetchedSource
	jobs    map[string]prefetchedJob
}

func (s *schedulerService) prefetchSingleScheduleSource(ctx context.Context, sourceID string) (*scheduleTickPrefetch, error) {
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, sourceID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return &scheduleTickPrefetch{
				sources: map[string]prefetchedSource{sourceID: {found: false}},
			}, nil
		}
		return nil, err
	}
	return &scheduleTickPrefetch{
		sources: map[string]prefetchedSource{sourceID: {found: true, src: src}},
	}, nil
}

func scheduleIdempotencyKey(scheduleID string, scheduledAt time.Time) string {
	return fmt.Sprintf("sched:%s:%d", scheduleID, scheduledAt.UTC().Unix())
}

// RunScheduleTick scans up to batchSize due schedules from "{tenant:ctl-schedule}:idx:due",
// runs periodic bounded recovery over parked BUFFER_ONE schedules, prefetches
// deduplicated sources and non-ALLOW active jobs in batch, enforces catchup
// windows, Source.cron_priority_cap, and overlap policies, and admits jobs
// through Service.CreateJob with deterministic Idempotency-Key values.
func (s *schedulerService) RunScheduleTick(ctx context.Context, batchSize int) (ScheduleTickReport, error) {
	var report ScheduleTickReport
	if batchSize < 1 {
		batchSize = s.svc.cfg.DefaultPageLimit
	}
	now := s.svc.nowUTC()
	s.svc.maybeSweepBufferedSchedules(ctx, now, batchSize)
	ids, err := s.svc.deps.Aux.ListDueScheduleIDs(ctx, now, batchSize)
	if err != nil {
		return report, translateError(err)
	}
	if len(ids) == 0 {
		return report, nil
	}
	loaded, err := s.svc.deps.Aux.LoadSchedulesBatch(ctx, ids)
	if err != nil {
		return report, translateError(err)
	}
	schedules := make([]domain.Schedule, 0, len(loaded))
	for i, item := range loaded {
		id := ids[i]
		if !item.Found {
			_ = s.svc.clearDeletedScheduleProjection(ctx, id)
			continue
		}
		var sched domain.Schedule
		if err := json.Unmarshal(item.Payload, &sched); err != nil {
			report.Errors++
			continue
		}
		schedules = append(schedules, sched)
	}
	prefetch, err := s.svc.prefetchScheduleTickEntities(ctx, schedules, now)
	if err != nil {
		return report, translateError(err)
	}
	for _, sched := range schedules {
		report.Scanned++
		s.svc.processDueSchedule(ctx, sched, now, prefetch, &report)
	}
	return report, nil
}

func (s *schedulerService) prefetchScheduleTickEntities(ctx context.Context, schedules []domain.Schedule, now time.Time) (*scheduleTickPrefetch, error) {
	sourceIDs := make([]string, 0, len(schedules))
	seenSources := make(map[string]struct{}, len(schedules))
	jobIDs := make([]string, 0, len(schedules))
	seenJobs := make(map[string]struct{}, len(schedules))

	for _, sched := range schedules {
		scheduledAt, isBuffered, ok := resolveDueScheduleTick(sched, now)
		if !ok || isDueScheduleStale(sched, scheduledAt, now, isBuffered) {
			continue
		}
		sourceIDs = collectTemplateSourceIDs(sched.JobTemplate, sched.WorkflowTemplate, sourceIDs, seenSources)
		if sched.OverlapPolicy != domain.OverlapAllow {
			for _, jid := range scheduleLastRunJobIDs(sched) {
				if _, seen := seenJobs[jid]; !seen {
					seenJobs[jid] = struct{}{}
					jobIDs = append(jobIDs, jid)
				}
			}
		}
	}

	prefetch := &scheduleTickPrefetch{
		sources: make(map[string]prefetchedSource, len(sourceIDs)),
		jobs:    make(map[string]prefetchedJob, len(jobIDs)),
	}
	if err := s.svc.populatePrefetchedSources(ctx, sourceIDs, prefetch.sources); err != nil {
		return nil, err
	}
	if err := s.svc.populatePrefetchedJobs(ctx, jobIDs, prefetch.jobs); err != nil {
		return nil, err
	}
	return prefetch, nil
}

func (s *schedulerService) populatePrefetchedSources(ctx context.Context, sourceIDs []string, dst map[string]prefetchedSource) error {
	if len(sourceIDs) == 0 {
		return nil
	}
	loaded, err := s.svc.deps.Aux.LoadSourcesBatch(ctx, sourceIDs)
	if err != nil {
		return err
	}
	for i, item := range loaded {
		id := sourceIDs[i]
		if !item.Found {
			dst[id] = prefetchedSource{found: false}
			continue
		}
		var src domain.Source
		if err := json.Unmarshal(item.Payload, &src); err != nil {
			return fmt.Errorf("control: decode prefetched source %q: %w", id, err)
		}
		dst[id] = prefetchedSource{found: true, src: src}
	}
	return nil
}

func (s *schedulerService) populatePrefetchedJobs(ctx context.Context, jobIDs []string, dst map[string]prefetchedJob) error {
	if len(jobIDs) == 0 {
		return nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, jobIDs)
	if err != nil {
		return err
	}
	for i, item := range loaded {
		id := jobIDs[i]
		if !item.Found {
			dst[id] = prefetchedJob{found: false}
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(item.Payload, &job); err != nil {
			return fmt.Errorf("control: decode prefetched job %q: %w", id, err)
		}
		dst[id] = prefetchedJob{found: true, job: job}
	}
	return nil
}

func (s *schedulerService) processDueSchedule(ctx context.Context, sched domain.Schedule, now time.Time, prefetch *scheduleTickPrefetch, report *ScheduleTickReport) {
	scheduledAt, isBuffered, ok := resolveDueScheduleTick(sched, now)
	if !ok {
		_ = s.svc.syncScheduleProjectionWithPrefetch(ctx, nil, sched, prefetch)
		return
	}
	if isDueScheduleStale(sched, scheduledAt, now, isBuffered) {
		if _, err := s.svc.advanceScheduleCursor(ctx, sched, now, nil, nil, false, true, prefetch); err != nil {
			report.Errors++
			return
		}
		report.Skipped++
		return
	}
	if err := s.svc.enforceTemplateConstraintsWithPrefetch(ctx, sched.JobTemplate, sched.WorkflowTemplate, prefetch); err != nil {
		_, _ = s.svc.advanceScheduleCursor(ctx, sched, now, nil, nil, isBuffered, true, prefetch)
		report.Errors++
		return
	}
	fireRes, err := s.svc.fireScheduleInstance(ctx, sched, scheduledAt, sched.OverlapPolicy, scheduleIdempotencyKey(sched.ID, scheduledAt), false, true, prefetch)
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

func (s *schedulerService) fireScheduleInstance(
	ctx context.Context,
	sched domain.Schedule,
	scheduledAt time.Time,
	policy domain.ScheduleOverlapPolicy,
	idemKey string,
	dryRun bool,
	advanceNext bool,
	prefetch *scheduleTickPrefetch,
) (scheduleFireOutcome, error) {
	var (
		activeJobs []domain.Job
		err        error
	)
	if policy != domain.OverlapAllow {
		activeJobs, err = s.svc.loadActiveScheduleJobsWithPrefetch(ctx, sched, prefetch)
		if err != nil {
			return scheduleFireOutcome{}, err
		}
	}
	isActive := len(activeJobs) > 0
	if isActive {
		res, handled, err := s.svc.handleActiveScheduleOverlap(ctx, sched, activeJobs, scheduledAt, policy, dryRun, advanceNext, prefetch)
		if err != nil || handled {
			return res, err
		}
	}

	triggerCtx := buildScheduleTriggerContext(sched, scheduledAt)
	singleJobID, jobIDs, err := s.svc.admitWorkflowOrJobWithTrigger(ctx, sched.JobTemplate, sched.WorkflowTemplate, idemKey, dryRun, triggerCtx, nil)
	if err != nil {
		return scheduleFireOutcome{}, err
	}
	cancelled := false
	if isActive && policy == domain.OverlapCancelOther && !dryRun {
		cancelled, err = s.svc.cancelActiveScheduleJobs(ctx, sched, activeJobs, idemKey)
		if err != nil {
			return scheduleFireOutcome{}, err
		}
	}
	if dryRun {
		return scheduleFireOutcome{outcome: "admitted", jobID: singleJobID, jobIDs: jobIDs, cancelled: cancelled}, nil
	}
	updated, err := s.svc.updateScheduleAfterFire(ctx, sched, scheduledAt, singleJobID, jobIDs, advanceNext, prefetch)
	if err != nil {
		return scheduleFireOutcome{}, err
	}
	return scheduleFireOutcome{
		outcome:   "admitted",
		jobID:     singleJobID,
		jobIDs:    jobIDs,
		cancelled: cancelled,
		updated:   &updated,
	}, nil
}

func (s *schedulerService) handleActiveScheduleOverlap(
	ctx context.Context,
	sched domain.Schedule,
	activeJobs []domain.Job,
	scheduledAt time.Time,
	policy domain.ScheduleOverlapPolicy,
	dryRun bool,
	advanceNext bool,
	prefetch *scheduleTickPrefetch,
) (scheduleFireOutcome, bool, error) {
	now := s.svc.nowUTC()
	switch policy {
	case domain.OverlapSkip:
		if advanceNext && !dryRun {
			updated, err := s.svc.advanceScheduleCursor(ctx, sched, now, nil, nil, sched.BufferedScheduledAt != nil, true, prefetch)
			if err != nil {
				return scheduleFireOutcome{}, true, err
			}
			return scheduleFireOutcome{outcome: "skipped", updated: &updated}, true, nil
		}
		return scheduleFireOutcome{outcome: "skipped"}, true, nil

	case domain.OverlapBufferOne:
		return s.svc.handleBufferOneOverlap(ctx, sched, activeJobs, scheduledAt, now, dryRun, advanceNext, prefetch)

	default:
		return scheduleFireOutcome{}, false, nil
	}
}

func (s *schedulerService) handleBufferOneOverlap(ctx context.Context, sched domain.Schedule, activeJobs []domain.Job, scheduledAt, now time.Time, dryRun, advanceNext bool, prefetch *scheduleTickPrefetch) (scheduleFireOutcome, bool, error) {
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
		parkJobID := ""
		if len(activeJobs) > 0 {
			parkJobID = activeJobs[0].ID
		} else if ids := scheduleLastRunJobIDs(sched); len(ids) > 0 {
			parkJobID = ids[0]
		}
		if parkJobID != "" {
			if err := s.svc.deps.Aux.ParkScheduleBufferedWait(ctx, sched.ID, parkJobID); err != nil {
				return scheduleFireOutcome{}, true, translateError(err)
			}
		}
		return scheduleFireOutcome{outcome: "buffered"}, true, nil
	}
	updated, err := s.svc.advanceScheduleCursor(ctx, sched, now, nil, &bufTime, false, needAdvanceNext, prefetch)
	if err != nil {
		return scheduleFireOutcome{}, true, err
	}
	return scheduleFireOutcome{outcome: "buffered", updated: &updated}, true, nil
}

func (s *schedulerService) updateScheduleAfterFire(ctx context.Context, sched domain.Schedule, scheduledAt time.Time, singleJobID *string, jobIDs []string, advanceNext bool, prefetch *scheduleTickPrefetch) (domain.Schedule, error) {
	now := s.svc.nowUTC()
	nextSched := sched
	nextSched.LastRunAt = &now
	nextSched.LastJobID = singleJobID
	nextSched.LastRunJobIDs = append([]string(nil), jobIDs...)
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
	updated, _, err := s.svc.putScheduleInternal(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched, prefetch, false)
	return updated, err
}

func (s *schedulerService) advanceScheduleCursor(ctx context.Context, sched domain.Schedule, after time.Time, lastJobID *string, buffered *time.Time, clearBuffered, advanceNext bool, prefetch *scheduleTickPrefetch) (domain.Schedule, error) {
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
	updated, _, err := s.svc.putScheduleInternal(ctx, sched.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, nextSched, prefetch, false)
	return updated, err
}

func (s *schedulerService) loadActiveScheduleJobsWithPrefetch(ctx context.Context, sched domain.Schedule, prefetch *scheduleTickPrefetch) ([]domain.Job, error) {
	ids := scheduleLastRunJobIDs(sched)
	if len(ids) == 0 {
		return nil, nil
	}
	missing := missingPrefetchedJobIDs(ids, prefetch)
	loaded, err := s.svc.loadMissingPrefetchedJobs(ctx, missing)
	if err != nil {
		return nil, err
	}
	active := make([]domain.Job, 0, len(ids))
	for _, id := range ids {
		pj, ok := lookupPrefetchedJob(id, prefetch, loaded)
		if ok && pj.found && jobCancellableActive(pj.job.State) {
			active = append(active, pj.job)
		}
	}
	return active, nil
}

func missingPrefetchedJobIDs(ids []string, prefetch *scheduleTickPrefetch) []string {
	if prefetch == nil {
		return ids
	}
	missing := make([]string, 0)
	for _, id := range ids {
		if _, ok := prefetch.jobs[id]; !ok {
			missing = append(missing, id)
		}
	}
	return missing
}

func (s *schedulerService) loadMissingPrefetchedJobs(ctx context.Context, missing []string) (map[string]prefetchedJob, error) {
	loaded := make(map[string]prefetchedJob, len(missing))
	if len(missing) == 1 {
		job, _, err := s.svc.GetJob(ctx, missing[0])
		if err != nil {
			if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeNotFound {
				return nil, err
			}
			return loaded, nil
		}
		loaded[missing[0]] = prefetchedJob{found: true, job: job}
		return loaded, nil
	}
	if len(missing) > 1 {
		if err := s.svc.populatePrefetchedJobs(ctx, missing, loaded); err != nil {
			return nil, translateError(err)
		}
	}
	return loaded, nil
}

func lookupPrefetchedJob(id string, prefetch *scheduleTickPrefetch, loaded map[string]prefetchedJob) (prefetchedJob, bool) {
	if prefetch != nil {
		if pj, ok := prefetch.jobs[id]; ok {
			return pj, true
		}
	}
	pj, ok := loaded[id]
	return pj, ok
}
