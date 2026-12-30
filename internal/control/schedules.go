package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	defaultScheduleBackfillMaxFires          = 100
	defaultScheduleBufferedWaitSweepInterval = 5 * time.Minute
)

// ScheduleTriggerResult captures the synchronous outcome of TriggerSchedule.
type ScheduleTriggerResult struct {
	ScheduleID  string    `json:"schedule_id"`
	Outcome     string    `json:"outcome"`
	ScheduledAt time.Time `json:"scheduled_at"`
	JobID       *string   `json:"job_id,omitempty"`
	JobIDs      []string  `json:"job_ids,omitempty"`
}

// ScheduleBackfillRequest defines a bounded historical replay window for a Schedule.
type ScheduleBackfillRequest struct {
	StartAt       time.Time                     `json:"start_at"`
	EndAt         time.Time                     `json:"end_at"`
	OverlapPolicy *domain.ScheduleOverlapPolicy `json:"overlap_policy,omitempty"`
}

// ScheduleBackfillResult summarizes a bounded BackfillSchedule execution.
type ScheduleBackfillResult struct {
	ScheduleID   string    `json:"schedule_id"`
	StartAt      time.Time `json:"start_at"`
	EndAt        time.Time `json:"end_at"`
	FiredCount   int       `json:"fired_count"`
	SkippedCount int       `json:"skipped_count"`
	JobIDs       []string  `json:"job_ids"`
}

func (s *scheduleService) scheduleBackfillMaxFires() int {
	if s.svc.cfg.ScheduleBackfillMaxFires > 0 {
		return s.svc.cfg.ScheduleBackfillMaxFires
	}
	return defaultScheduleBackfillMaxFires
}

func (s *scheduleService) scheduleBufferedWaitSweepInterval() time.Duration {
	if s.svc.cfg.ScheduleBufferedWaitSweepInterval > 0 {
		return s.svc.cfg.ScheduleBufferedWaitSweepInterval
	}
	return defaultScheduleBufferedWaitSweepInterval
}

func (s *scheduleService) syncScheduleDueProjection(ctx context.Context, sched domain.Schedule) error {
	return s.svc.syncScheduleProjectionWithPrefetch(ctx, nil, sched, nil)
}

func (s *scheduleService) clearDeletedScheduleProjection(ctx context.Context, id string) error {
	if err := s.svc.deps.Aux.SyncScheduleDueIndex(ctx, id, nil, true); err != nil {
		return translateError(err)
	}
	return translateError(s.svc.deps.Aux.ClearScheduleBufferedWait(ctx, id))
}

func scheduleHasBufferedWaitTarget(sched domain.Schedule) bool {
	return !sched.Paused &&
		sched.OverlapPolicy == domain.OverlapBufferOne &&
		sched.BufferedScheduledAt != nil &&
		len(scheduleLastRunJobIDs(sched)) > 0
}

func (s *scheduleService) syncScheduleProjectionWithPrefetch(ctx context.Context, prev *domain.Schedule, next domain.Schedule, prefetch *scheduleTickPrefetch) error {
	if next.Paused || next.DueAt() == nil {
		return s.svc.clearDeletedScheduleProjection(ctx, next.ID)
	}
	if scheduleHasBufferedWaitTarget(next) {
		return s.svc.syncBufferedWaitScheduleProjection(ctx, next, prefetch)
	}
	if prev == nil || prev.OverlapPolicy == domain.OverlapBufferOne || prev.BufferedScheduledAt != nil {
		if err := s.svc.deps.Aux.ClearScheduleBufferedWait(ctx, next.ID); err != nil {
			return translateError(err)
		}
	}
	return translateError(s.svc.deps.Aux.SyncScheduleDueIndex(ctx, next.ID, next.DueAt(), false))
}

func (s *scheduleService) syncBufferedWaitScheduleProjection(ctx context.Context, next domain.Schedule, prefetch *scheduleTickPrefetch) error {
	activeJobs, err := s.svc.loadActiveScheduleJobsWithPrefetch(ctx, next, prefetch)
	if err != nil {
		return err
	}
	if len(activeJobs) > 0 {
		return translateError(s.svc.deps.Aux.ParkScheduleBufferedWait(ctx, next.ID, activeJobs[0].ID))
	}
	if err := s.svc.deps.Aux.ClearScheduleBufferedWait(ctx, next.ID); err != nil {
		return translateError(err)
	}
	return translateError(s.svc.deps.Aux.SyncScheduleDueIndex(ctx, next.ID, next.DueAt(), false))
}

func (s *scheduleService) enforceSourceCronPriorityCapWithPrefetch(ctx context.Context, sourceID string, priority int64, prefetch *scheduleTickPrefetch) error {
	if prefetch != nil {
		if ps, ok := prefetch.sources[sourceID]; ok {
			if !ps.found {
				return nil
			}
			return checkSourceCronPriorityCap(sourceID, ps.src, priority)
		}
	}
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, sourceID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return nil
		}
		return err
	}
	return checkSourceCronPriorityCap(sourceID, src, priority)
}

func checkSourceCronPriorityCap(sourceID string, src domain.Source, priority int64) error {
	if src.CronPriorityCap > 0 && priority > src.CronPriorityCap {
		return unprocessable(
			ErrCodeUnprocessable,
			fmt.Sprintf("priority %d exceeds source %q cron_priority_cap %d", priority, sourceID, src.CronPriorityCap),
			nil,
		)
	}
	return nil
}

// ListSchedules lists Schedule records with cursor pagination.
func (s *scheduleService) ListSchedules(ctx context.Context, cursor string, limit int) (ListPage[domain.Schedule], error) {
	return listEntities[domain.Schedule](ctx, s.svc, domain.KindSchedule, cursor, limit)
}

// GetSchedule loads a Schedule by ID.
func (s *scheduleService) GetSchedule(ctx context.Context, id string) (domain.Schedule, int64, error) {
	return getEntity[domain.Schedule](ctx, s.svc, domain.KindSchedule, id)
}

// CreateSchedule validates and persists a Schedule, enforces Source.cron_priority_cap,
// computes the initial next_run_at when unpaused, and indexes it in Valkey.
func (s *scheduleService) CreateSchedule(ctx context.Context, opts MutateOptions, sched domain.Schedule) (domain.Schedule, int64, error) {
	if err := s.svc.prepareScheduleNextRun(&sched, true); err != nil {
		return domain.Schedule{}, 0, err
	}
	guard := func(ctx context.Context) error {
		return s.svc.enforceTemplateConstraintsWithPrefetch(ctx, sched.JobTemplate, sched.WorkflowTemplate, nil)
	}
	return createEntity(ctx, s.svc, domain.KindSchedule, opts, sched,
		func(v *domain.Schedule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Schedule) error {
			if err := s.svc.syncScheduleDueProjection(ctx, created); err != nil {
				// Best-effort rollback so a failed due-index write never leaves an
				// unscheduled orphan schedule in the entity store.
				_ = s.svc.deps.Entities.Remove(ctx, domain.KindSchedule, created.ID, created.Revision)
				return err
			}
			return nil
		},
		guard,
	)
}

// PutSchedule updates a Schedule with If-Match CAS, enforces Source.cron_priority_cap,
// recomputes next_run_at when unpaused, and synchronizes the Valkey due index.
func (s *scheduleService) PutSchedule(ctx context.Context, id string, opts MutateOptions, sched domain.Schedule) (domain.Schedule, int64, error) {
	return s.svc.putScheduleInternal(ctx, id, opts, sched, nil, true)
}

func (s *scheduleService) putScheduleInternal(
	ctx context.Context,
	id string,
	opts MutateOptions,
	sched domain.Schedule,
	prefetch *scheduleTickPrefetch,
	checkCronChange bool,
) (domain.Schedule, int64, error) {
	if checkCronChange && !sched.Paused && sched.NextRunAt != nil {
		if cur, _, err := s.svc.GetSchedule(ctx, id); err == nil {
			if cur.CronExpression != sched.CronExpression || cur.Timezone != sched.Timezone || cur.Paused {
				sched.NextRunAt = nil
			}
		}
	}
	if err := s.svc.prepareScheduleNextRun(&sched, false); err != nil {
		return domain.Schedule{}, 0, err
	}
	guard := func(ctx context.Context) error {
		return s.svc.enforceTemplateConstraintsWithPrefetch(ctx, sched.JobTemplate, sched.WorkflowTemplate, prefetch)
	}
	return putEntity(ctx, s.svc, domain.KindSchedule, id, opts, sched,
		func(v *domain.Schedule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.Schedule) error {
			return s.svc.syncScheduleProjectionWithPrefetch(ctx, &prev, next, prefetch)
		},
		guard,
	)
}

// DeleteSchedule deletes a Schedule with If-Match CAS and removes it from the
// due and buffered-wait indexes.
func (s *scheduleService) DeleteSchedule(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindSchedule, id, opts, func(ctx context.Context, _ json.RawMessage) error {
		return s.svc.clearDeletedScheduleProjection(ctx, id)
	})
}

func (s *scheduleService) prepareScheduleNextRun(sched *domain.Schedule, isCreate bool) error {
	if sched.Paused {
		sched.NextRunAt = nil
		return nil
	}
	if !isCreate && sched.NextRunAt != nil {
		t := sched.NextRunAt.UTC()
		sched.NextRunAt = &t
		return nil
	}
	if sched.CronExpression == "" || sched.Timezone == "" {
		// Let schema + domain validation report the exact field error.
		return nil
	}
	next, err := sched.NextFireAfter(s.svc.nowUTC())
	if err != nil {
		// Let domain validation surface structured validation errors.
		return nil //nolint:nilerr // defer invalid cron reporting to domain validation
	}
	sched.NextRunAt = &next
	return nil
}

// PauseSchedule pauses a Schedule under If-Match + Idempotency-Key and removes
// it from the Valkey due index.
func (s *scheduleService) PauseSchedule(ctx context.Context, id string, opts MutateOptions) (domain.Schedule, int64, error) {
	return s.svc.toggleSchedulePause(ctx, id, opts, true)
}

// ResumeSchedule unpauses a Schedule under If-Match + Idempotency-Key, computes
// its next fire instant, and re-indexes it in the Valkey due index.
func (s *scheduleService) ResumeSchedule(ctx context.Context, id string, opts MutateOptions) (domain.Schedule, int64, error) {
	return s.svc.toggleSchedulePause(ctx, id, opts, false)
}

func (s *scheduleService) toggleSchedulePause(ctx context.Context, id string, opts MutateOptions, pause bool) (domain.Schedule, int64, error) {
	var zero domain.Schedule
	if err := domain.ValidateEntityID(domain.KindSchedule, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	op := "schedule:resume"
	if pause {
		op = "schedule:pause"
	}
	reqPayload := map[string]any{"id": id, "paused": pause, "if_match": domain.ETag(pre.revision)}
	res, err := runIdempotent(ctx, s.svc, opts, op, id, reqPayload, id+"#rev:"+strconv.FormatInt(pre.revision, 10), "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[domain.Schedule], error) {
			var out idemOutcome[domain.Schedule]
			cur, curRev, err := s.svc.GetSchedule(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if curRev != pre.revision {
				return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil))
			}
			next := cur
			next.Paused = pause
			if pause {
				next.NextRunAt = nil
			} else {
				fireAt, err := next.NextFireAfter(s.svc.nowUTC())
				if err != nil {
					return out, beforeSideEffects(translateError(err))
				}
				next.NextRunAt = &fireAt
			}
			ifMatch := domain.ETag(curRev)
			updated, newRev, err := s.svc.PutSchedule(ctx, id, MutateOptions{
				Precondition: Precondition{IfMatch: &ifMatch},
				DryRun:       opts.DryRun,
			}, next)
			if err != nil {
				return out, err
			}
			return idemOutcome[domain.Schedule]{Value: updated, Revision: newRev, Status: 200}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

// TriggerSchedule immediately triggers one run of a Schedule under If-Match +
// Idempotency-Key, enforcing Source.cron_priority_cap and overlap policy.
func (s *scheduleService) TriggerSchedule(ctx context.Context, id string, opts MutateOptions) (ScheduleTriggerResult, error) {
	var zero ScheduleTriggerResult
	if err := domain.ValidateEntityID(domain.KindSchedule, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, err
	}
	reqPayload := map[string]any{"id": id, "action": "trigger", "if_match": domain.ETag(pre.revision)}
	res, err := runIdempotent(ctx, s.svc, opts, "schedule:trigger", id, reqPayload, id+"#trigger:"+opts.IdempotencyKey, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[ScheduleTriggerResult], error) {
			var out idemOutcome[ScheduleTriggerResult]
			cur, curRev, err := s.svc.GetSchedule(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if curRev != pre.revision {
				return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil))
			}
			if err := s.svc.enforceTemplateConstraintsWithPrefetch(ctx, cur.JobTemplate, cur.WorkflowTemplate, nil); err != nil {
				return out, beforeSideEffects(err)
			}
			now := s.svc.nowUTC()
			fireRes, err := s.svc.fireScheduleInstance(ctx, cur, now, cur.OverlapPolicy, s.svc.triggerScheduleIdempotencyKey(cur.ID, opts, now), opts.DryRun, false, nil)
			if err != nil {
				return out, err
			}
			result := ScheduleTriggerResult{
				ScheduleID:  cur.ID,
				Outcome:     fireRes.outcome,
				ScheduledAt: now,
				JobID:       fireRes.jobID,
			}
			if cur.WorkflowTemplate != nil && len(fireRes.jobIDs) > 0 {
				result.JobIDs = fireRes.jobIDs
			}
			return idemOutcome[ScheduleTriggerResult]{Value: result, Revision: curRev, Status: 201}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *scheduleService) triggerScheduleIdempotencyKey(scheduleID string, opts MutateOptions, now time.Time) string {
	if opts.IdempotencyKey != "" {
		return fmt.Sprintf("sched:trigger:%s:%s", scheduleID, opts.IdempotencyKey)
	}
	if s.svc.deps.IDs != nil {
		if token, err := s.svc.deps.IDs.New(); err == nil {
			return fmt.Sprintf("sched:trigger:%s:%s", scheduleID, token)
		}
	}
	return fmt.Sprintf("sched:trigger:%s:%d", scheduleID, now.UnixNano())
}

// BackfillSchedule replays a bounded historical window [start_at, end_at] for a
// Schedule under If-Match + Idempotency-Key, capping fires to ScheduleBackfillMaxFires.
func (s *scheduleService) BackfillSchedule(ctx context.Context, id string, opts MutateOptions, req ScheduleBackfillRequest) (ScheduleBackfillResult, error) {
	var zero ScheduleBackfillResult
	if err := domain.ValidateEntityID(domain.KindSchedule, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, err
	}
	if req.OverlapPolicy != nil && !req.OverlapPolicy.Valid() {
		return zero, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("invalid overlap_policy %q", *req.OverlapPolicy), nil)
	}
	reqPayload := map[string]any{
		"id":             id,
		"if_match":       domain.ETag(pre.revision),
		"start_at":       req.StartAt.UTC().Format(time.RFC3339Nano),
		"end_at":         req.EndAt.UTC().Format(time.RFC3339Nano),
		"overlap_policy": req.OverlapPolicy,
	}
	res, err := runIdempotent(ctx, s.svc, opts, "schedule:backfill", id, reqPayload, id+"#backfill:"+opts.IdempotencyKey, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[ScheduleBackfillResult], error) {
			var out idemOutcome[ScheduleBackfillResult]
			cur, curRev, err := s.svc.GetSchedule(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if curRev != pre.revision {
				return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil))
			}
			result, finalRev, err := s.svc.executeScheduleBackfill(ctx, cur, req, opts.DryRun)
			if err != nil {
				return out, err
			}
			return idemOutcome[ScheduleBackfillResult]{Value: result, Revision: finalRev, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *scheduleService) executeScheduleBackfill(ctx context.Context, cur domain.Schedule, req ScheduleBackfillRequest, dryRun bool) (ScheduleBackfillResult, int64, error) {
	var zero ScheduleBackfillResult
	prefetch, err := s.svc.prefetchScheduleSources(ctx, cur)
	if err != nil {
		return zero, 0, beforeSideEffects(err)
	}
	if err := s.svc.enforceTemplateConstraintsWithPrefetch(ctx, cur.JobTemplate, cur.WorkflowTemplate, prefetch); err != nil {
		return zero, 0, beforeSideEffects(err)
	}
	spec, err := domain.ParseCron(cur.CronExpression)
	if err != nil {
		return zero, 0, beforeSideEffects(translateError(err))
	}
	loc, err := time.LoadLocation(cur.Timezone)
	if err != nil {
		return zero, 0, beforeSideEffects(unprocessable(ErrCodeUnprocessable, err.Error(), err))
	}
	ticks, err := spec.Between(req.StartAt.UTC(), req.EndAt.UTC(), loc, s.svc.scheduleBackfillMaxFires())
	if err != nil {
		return zero, 0, beforeSideEffects(translateError(err))
	}
	policy := cur.OverlapPolicy
	if req.OverlapPolicy != nil {
		policy = *req.OverlapPolicy
	}
	result := ScheduleBackfillResult{
		ScheduleID: cur.ID,
		StartAt:    req.StartAt.UTC(),
		EndAt:      req.EndAt.UTC(),
		JobIDs:     make([]string, 0, len(ticks)),
	}
	working := cur
	for _, tick := range ticks {
		fireRes, err := s.svc.fireScheduleInstance(ctx, working, tick, policy, scheduleIdempotencyKey(cur.ID, tick), dryRun, false, prefetch)
		if err != nil {
			return zero, 0, err
		}
		if fireRes.updated != nil {
			working = *fireRes.updated
		}
		if len(fireRes.jobIDs) > 0 {
			result.FiredCount++
			result.JobIDs = append(result.JobIDs, fireRes.jobIDs...)
		} else {
			result.SkippedCount++
		}
	}
	return result, working.Revision, nil
}

func (s *scheduleService) cancelActiveScheduleJobs(ctx context.Context, sched domain.Schedule, activeJobs []domain.Job, idemKey string) (bool, error) {
	singleLegacyCancel := len(activeJobs) == 1 && sched.WorkflowTemplate == nil && len(sched.LastRunJobIDs) <= 1
	cancelled := false
	var errs []error
	for _, activeJob := range activeJobs {
		cancelKey := idemKey + ":cancel:" + activeJob.ID
		if singleLegacyCancel {
			cancelKey = idemKey + ":cancel"
		}
		if _, _, err := s.svc.CancelJob(ctx, MutateOptions{
			IdempotencyKey: cancelKey,
			TenantID:       activeJob.TenantID,
		}, activeJob.ID); err != nil {
			errs = append(errs, err)
			continue
		}
		cancelled = true
	}
	return cancelled, errors.Join(errs...)
}
