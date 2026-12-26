package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListJobs lists Job records with optional indexed filters and cursor pagination.
func (s *Service) ListJobs(ctx context.Context, filter JobListFilter, cursor string, limit int) (ListPage[domain.Job], error) {
	return listJobs(ctx, s, filter, cursor, limit)
}

// GetJob loads a Job by ID.
func (s *Service) GetJob(ctx context.Context, id string) (domain.Job, int64, error) {
	return getEntity[domain.Job](ctx, s, domain.KindJob, id)
}

// PutJob updates a Job with If-Match CAS and moves tenant admission counters atomically.
func (s *Service) PutJob(ctx context.Context, id string, opts MutateOptions, j domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, mutationID, err := preparePutEntity(s, domain.KindJob, id, opts, j, func(v *domain.Job) *domain.Envelope { return &v.Envelope })
	if err != nil {
		return zero, 0, err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s, domain.KindJob, id, mutationID, opts.DryRun, s.afterJobPutSave); handled {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s, domain.KindJob, id, mutationID, opts.DryRun, s.afterJobPutSave); handled {
		return recovered, rev, recErr
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	var prev domain.Job
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return zero, 0, fmt.Errorf("control: decode existing job %q: %w", id, err)
	}
	if err := validateJobConcurrencyImmutable(prev, j); err != nil {
		return zero, 0, err
	}
	j.ID = id
	j.SchemaVersion = domain.SchemaV1
	j.Revision = curRev + 1
	j.CreatedAt = prev.CreatedAt
	j.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(j)
	if err != nil {
		return zero, 0, err
	}
	if err := s.validateJobAdmission(ctx, raw, j); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return j, curRev + 1, nil
	}
	return executeJobPutMutation(ctx, s, id, pre.revision, curRev, prevRaw, raw, mutationID, lifecycle, prev, j)
}

// DeleteJob deletes a Job with If-Match CAS and releases its tenant admission counter atomically.
func (s *Service) DeleteJob(ctx context.Context, id string, opts MutateOptions) error {
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	mutationID, err := mutationEventID(opts, "delete", domain.KindJob, id, pre.revision, struct{}{})
	if err != nil {
		return err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) && !opts.DryRun {
			if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
				return recErr
			}
			// See deleteEntity: once no journal is retained, keep the documented
			// 404 rather than an undocumented 409 for an absent job.
		}
		return translateError(err)
	}
	if !opts.DryRun {
		if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
			return recErr
		}
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	if opts.DryRun {
		return nil
	}
	var prev domain.Job
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return fmt.Errorf("control: decode existing job %q: %w", id, err)
	}
	return executeJobDeleteMutation(ctx, s, id, pre.revision, curRev, prevRaw, mutationID, lifecycle, prev)
}

func jobCancellableActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return true
	default:
		return false
	}
}

func jobRetryableTerminal(state domain.JobState) bool {
	switch state {
	case domain.JobSucceeded, domain.JobFailed, domain.JobCancelled:
		return true
	default:
		return false
	}
}

func retryableJobCancellationError(err error) bool {
	switch controlErrorCode(err) {
	case ErrCodeNotFound, ErrCodeStateConflict, ErrCodePreconditionFailed:
		return true
	default:
		return false
	}
}

func preWriteControlError(err error) bool {
	switch controlErrorCode(err) {
	case ErrCodeBadRequest, ErrCodeUnprocessable, ErrCodePreconditionRequired, ErrCodePreconditionFailed, ErrCodeNotFound, ErrCodeStateConflict:
		return true
	default:
		return false
	}
}

func (s *Service) jobCancellationMaxAttempts(ctx context.Context) (int, error) {
	pol, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return s.cfg.JobCancellationMaxAttempts, nil
		}
		return 0, err
	}
	for _, limit := range pol.Limits {
		if limit.Name == "job_cancellation_max_attempts" && limit.Unit == "attempts" && limit.Value > 0 {
			return int(limit.Value), nil
		}
	}
	return s.cfg.JobCancellationMaxAttempts, nil
}

func (s *Service) cancelJobWithCAS(ctx context.Context, initial domain.Job, dryRun bool) (domain.Job, int64, bool, error) {
	var zero domain.Job
	maxAttempts, err := s.jobCancellationMaxAttempts(ctx)
	if err != nil {
		return zero, 0, false, beforeSideEffects(err)
	}
	current := initial
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if !jobCancellableActive(current.State) {
			return current, current.Revision, false, nil
		}
		next := current
		next.State = domain.JobCancelled
		ifMatch := domain.ETag(current.Revision)
		updated, newRev, err := s.PutJob(ctx, current.ID, MutateOptions{
			Precondition: Precondition{IfMatch: &ifMatch},
			DryRun:       dryRun,
		}, next)
		if err == nil {
			return updated, newRev, true, nil
		}
		if !retryableJobCancellationError(err) {
			if preWriteControlError(err) {
				return zero, 0, false, beforeSideEffects(err)
			}
			return zero, 0, false, err
		}
		lastErr = err
		reread, _, err := s.GetJob(ctx, current.ID)
		if err != nil {
			return zero, 0, false, beforeSideEffects(err)
		}
		current = reread
	}
	if !jobCancellableActive(current.State) {
		return current, current.Revision, false, nil
	}
	return zero, 0, false, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("control job %q cancellation exhausted revision retry budget", current.ID), lastErr))
}

// CancelJob idempotently transitions an active Job to cancelled via
// revision-bound PutJob CAS, fencing active attempt leases and releasing
// tenant admission counters while preserving the job record and audit trail.
func (s *Service) CancelJob(ctx context.Context, opts MutateOptions, id string) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s, opts, "cancel:job", id, struct{}{}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[domain.Job], error) {
			var out idemOutcome[domain.Job]
			current, curRev, err := s.GetJob(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if current.State == domain.JobCancelled {
				return idemOutcome[domain.Job]{Value: current, Revision: curRev, Status: 200}, nil
			}
			if !jobCancellableActive(current.State) {
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", id, current.State), nil))
			}
			updated, newRev, transitioned, err := s.cancelJobWithCAS(ctx, current, opts.DryRun)
			if err != nil {
				return out, err
			}
			if !transitioned {
				if updated.State == domain.JobCancelled {
					return idemOutcome[domain.Job]{Value: updated, Revision: newRev, Status: 200}, nil
				}
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", id, updated.State), nil))
			}
			return idemOutcome[domain.Job]{Value: updated, Revision: newRev, Status: 200}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

// RetryJob clones the immutable specification of a terminal Job into a new
// queued Job linked via retry_of_job_id and routes it through CreateJob
// admission so budgets, tenant quotas, dedupe policy, and CD freshness apply.
func (s *Service) RetryJob(ctx context.Context, opts MutateOptions, id string) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, 0, err
	}
	reqPayload := struct {
		ExpectedDispatchMode *domain.DispatchMode `json:"expected_dispatch_mode,omitempty"`
	}{
		ExpectedDispatchMode: opts.ExpectedDispatchMode,
	}
	res, err := runIdempotent(ctx, s, opts, "retry:job", id, reqPayload, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
			var out idemOutcome[domain.Job]
			if recovering {
				if existing, rev, getErr := s.GetJob(ctx, assignedID); getErr == nil {
					return idemOutcome[domain.Job]{Value: existing, Revision: rev, Status: 201}, nil
				}
			}
			source, _, err := s.GetJob(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if !jobRetryableTerminal(source.State) {
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in active state %q and cannot be retried", id, source.State), nil))
			}
			cloned := cloneJobForRetry(source, opts.IdempotencyKey)
			cloned.ID = assignedID
			createOpts := opts
			createOpts.TenantID = source.TenantID
			created, rev, err := s.CreateJob(ctx, createOpts, cloned)
			if err != nil {
				return out, err
			}
			return idemOutcome[domain.Job]{Value: created, Revision: rev, Status: 201}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func cloneJobForRetry(source domain.Job, idempotencyKey string) domain.Job {
	sourceID := source.ID
	cloned := domain.Job{
		TenantID:       source.TenantID,
		PoolID:         source.PoolID,
		SourceID:       source.SourceID,
		ProfileID:      source.ProfileID,
		Priority:       source.Priority,
		TrustTier:      source.TrustTier,
		HandoffMode:    source.HandoffMode,
		EstimatedUnits: source.EstimatedUnits,
		IdempotencyKey: idempotencyKey,
		State:          domain.JobQueued,
		RetryOfJobID:   &sourceID,
		Impact:         source.Impact,
	}
	if source.ResourcesOverride != nil {
		override := *source.ResourcesOverride
		cloned.ResourcesOverride = &override
	}
	if source.BudgetID != nil {
		budgetID := *source.BudgetID
		cloned.BudgetID = &budgetID
	}
	return cloned
}

// ReceiveWebhook validates sourceId, enforces Idempotency-Key, and emits an inbound event.
func (s *Service) ReceiveWebhook(ctx context.Context, opts MutateOptions, sourceID string, payload map[string]any) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSource, sourceID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	if payload == nil {
		return zero, badRequest("webhook payload must be a JSON object", nil)
	}
	candidateEventID, err := s.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s, opts, "webhook:in", sourceID, payload, candidateEventID, "",
		func(ctx context.Context, eventID string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			src, _, err := getEntity[domain.Source](ctx, s, domain.KindSource, sourceID)
			if err != nil {
				return out, err
			}
			if prio, ok := payload["priority"].(float64); ok {
				if math.Trunc(prio) != prio || prio >= 9223372036854775808.0 || prio < -9223372036854775808.0 {
					return out, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("priority %.0f is outside the signed integer range", prio), nil)
				}
				if int64(prio) > src.CronPriorityCap && src.CronPriorityCap > 0 {
					return out, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("priority %.0f exceeds source cron_priority_cap %d", prio, src.CronPriorityCap), nil)
				}
			}
			if !opts.DryRun {
				now := s.nowUTC()
				ev := domain.Event{
					Envelope: domain.Envelope{
						ID:            eventID,
						SchemaVersion: domain.SchemaV1,
						Revision:      1,
						CreatedAt:     now,
						UpdatedAt:     now,
					},
					Type:  "webhook.received",
					Shard: s.shardFor(sourceID),
					Data:  map[string]any{"source_id": sourceID, "payload": payload},
				}
				if err := s.deps.Outbox.Append(ctx, ev); err != nil {
					return out, translateError(err)
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: eventID, State: "accepted"}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}
