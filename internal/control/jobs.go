package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/webhookin"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListJobs lists Job records with optional indexed filters and cursor pagination.
func (s *jobLifecycleService) ListJobs(ctx context.Context, filter JobListFilter, cursor string, limit int) (ListPage[domain.Job], error) {
	return listJobs(ctx, s.svc, filter, cursor, limit)
}

// GetJob loads a Job by ID and populates latest_attempt_id when an attempt exists.
func (s *jobLifecycleService) GetJob(ctx context.Context, id string) (domain.Job, int64, error) {
	return s.svc.getJobWithLatestAttempt(ctx, id)
}

// PutJob updates a Job with If-Match CAS and moves tenant admission counters atomically.
func (s *jobLifecycleService) PutJob(ctx context.Context, id string, opts MutateOptions, j domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, mutationID, err := preparePutEntity(s.svc, domain.KindJob, id, opts, j, func(v *domain.Job) *domain.Envelope { return &v.Envelope })
	if err != nil {
		return zero, 0, err
	}
	prevRaw, curRev, lifecycle, err := s.svc.deps.Entities.LoadWithLifecycle(ctx, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s.svc, domain.KindJob, id, mutationID, opts.DryRun, s.svc.afterJobPutSave); handled {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s.svc, domain.KindJob, id, mutationID, opts.DryRun, s.svc.afterJobPutSave); handled {
		return recovered, rev, recErr
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	var prev domain.Job
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return zero, 0, fmt.Errorf("control: decode existing job %q: %w", id, err)
	}
	if err := validateJobImmutableFields(prev, j); err != nil {
		return zero, 0, err
	}
	if err := validateJobKindImmutable(prev, j); err != nil {
		return zero, 0, err
	}
	j.ID = id
	j.SchemaVersion = domain.SchemaV1
	j.Revision = curRev + 1
	j.CreatedAt = prev.CreatedAt
	j.UpdatedAt = s.svc.nowUTC()
	raw, err := json.Marshal(j)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.validateJobAdmission(ctx, raw, j); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return j, curRev + 1, nil
	}
	return executeJobPutMutation(ctx, s.svc, id, pre.revision, curRev, prevRaw, raw, mutationID, lifecycle, prev, j)
}

func validateJobImmutableFields(prev, next domain.Job) error {
	if err := validateJobConcurrencyImmutable(prev, next); err != nil {
		return err
	}
	if err := validateJobDependsOnImmutable(prev, next); err != nil {
		return err
	}
	if err := validateJobTrustTierImmutable(prev, next); err != nil {
		return err
	}
	return validateJobMatrixImmutable(prev, next)
}

// DeleteJob deletes a Job with If-Match CAS and releases its tenant admission counter atomically.
func (s *jobLifecycleService) DeleteJob(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntityWithCustomMutation[domain.Job](ctx, s.svc, domain.KindJob, id, opts, nil, executeJobDeleteMutation)
}

func jobCancellableActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobAwaitingApproval, domain.JobDispatching, domain.JobRunning, domain.JobReconciling, domain.JobRetryWait:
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

func (s *jobLifecycleService) jobCancellationMaxAttempts(ctx context.Context) (int, error) {
	pol, _, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return s.svc.cfg.JobCancellationMaxAttempts, nil
		}
		return 0, err
	}
	for _, limit := range pol.Limits {
		if limit.Name == "job_cancellation_max_attempts" && limit.Unit == "attempts" && limit.Value > 0 {
			return int(limit.Value), nil
		}
	}
	return s.svc.cfg.JobCancellationMaxAttempts, nil
}

func (s *jobLifecycleService) cancelJobWithCAS(ctx context.Context, initial domain.Job, dryRun bool) (domain.Job, int64, bool, error) {
	return s.svc.cancelJobWithCASAttempts(ctx, initial, dryRun, 0)
}

func (s *jobLifecycleService) cancelJobWithCASAttempts(ctx context.Context, initial domain.Job, dryRun bool, maxAttempts int) (domain.Job, int64, bool, error) {
	var zero domain.Job
	if maxAttempts <= 0 {
		var err error
		maxAttempts, err = s.svc.jobCancellationMaxAttempts(ctx)
		if err != nil {
			return zero, 0, false, beforeSideEffects(err)
		}
	}
	current := initial
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if !jobCancellableActive(current.State) {
			return current, current.Revision, false, nil
		}
		next := current
		next.State = domain.JobCancelled
		next.NextRetryAt = nil
		ifMatch := domain.ETag(current.Revision)
		updated, newRev, err := s.svc.PutJob(ctx, current.ID, MutateOptions{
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
		reread, _, err := s.svc.GetJob(ctx, current.ID)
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
func (s *jobLifecycleService) CancelJob(ctx context.Context, opts MutateOptions, id string) (domain.Job, int64, error) {
	return s.svc.cancelJobWithInitial(ctx, opts, id, nil, 0)
}

func (s *jobLifecycleService) cancelJobWithInitial(ctx context.Context, opts MutateOptions, id string, prefetched *domain.Job, maxAttempts int) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s.svc, opts, "cancel:job", id, struct{}{}, id, "",
		func(ctx context.Context, _ string, recovering bool) (idemOutcome[domain.Job], error) {
			var out idemOutcome[domain.Job]
			var current domain.Job
			var curRev int64
			if prefetched != nil && !recovering {
				current = *prefetched
				curRev = current.Revision
			} else {
				var err error
				current, curRev, err = s.svc.GetJob(ctx, id)
				if err != nil {
					return out, beforeSideEffects(err)
				}
			}
			if current.State == domain.JobCancelled {
				return idemOutcome[domain.Job]{Value: current, Revision: curRev, Status: 200}, nil
			}
			if !jobCancellableActive(current.State) {
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", id, current.State), nil))
			}
			updated, newRev, transitioned, err := s.svc.cancelJobWithCASAttempts(ctx, current, opts.DryRun, maxAttempts)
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
// queued Job linked via retry_of_job_id, applying any validated overrides, and
// routes it through CreateJob admission so budgets, tenant quotas, dedupe
// policy, and CD freshness apply.
func (s *jobLifecycleService) RetryJob(ctx context.Context, opts MutateOptions, id string, overrides ...RetryJobOverrides) (domain.Job, int64, error) {
	return s.svc.retryJobWithInitial(ctx, opts, id, nil, overrides...)
}

func (s *jobLifecycleService) retryJobWithInitial(ctx context.Context, opts MutateOptions, id string, prefetched *domain.Job, overrides ...RetryJobOverrides) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	override, err := resolveAndValidateRetryJobOverrides(overrides)
	if err != nil {
		return zero, 0, err
	}
	candidateID, err := s.svc.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, 0, err
	}
	reqPayload := retryJobRequestPayload(opts.ExpectedDispatchMode, override)
	res, err := runIdempotent(ctx, s.svc, opts, "retry:job", id, reqPayload, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
			return executeRetryJob(ctx, s.svc, opts, id, prefetched, override, assignedID, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func executeRetryJob(ctx context.Context, svc *Service, opts MutateOptions, id string, prefetched *domain.Job, override RetryJobOverrides, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
	var out idemOutcome[domain.Job]
	var source domain.Job
	if prefetched != nil && !recovering {
		source = *prefetched
	} else {
		var err error
		source, _, err = svc.GetJob(ctx, id)
		if err != nil {
			if recovering && (errors.Is(err, redisstore.ErrNotFound) || controlErrorCode(err) == ErrCodeNotFound) {
				if recovered, ok, recErr := recoverRetryJobWithoutSource(ctx, svc, opts, assignedID, override); recErr != nil {
					return out, recErr
				} else if ok {
					return recovered, nil
				}
			}
			return out, beforeSideEffects(err)
		}
	}
	if !jobRetryableTerminal(source.State) {
		return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in active state %q and cannot be retried", id, source.State), nil))
	}
	cloned, changedFields, err := applyRetryJobOverrides(source, opts.IdempotencyKey, override)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	cloned.ID = assignedID
	createOpts := opts
	createOpts.TenantID = source.TenantID
	createOpts.retryOverrideFields = changedFields
	created, rev, err := svc.CreateJob(ctx, createOpts, cloned)
	if err != nil {
		return out, err
	}
	return idemOutcome[domain.Job]{Value: created, Revision: rev, Status: 201}, nil
}

func recoverRetryJobWithoutSource(ctx context.Context, svc *Service, opts MutateOptions, assignedID string, override RetryJobOverrides) (idemOutcome[domain.Job], bool, error) {
	existing, _, err := svc.GetJob(ctx, assignedID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) || controlErrorCode(err) == ErrCodeNotFound {
			return idemOutcome[domain.Job]{}, false, nil
		}
		return idemOutcome[domain.Job]{}, false, err
	}
	policy, err := svc.admissionPolicy(ctx)
	if err != nil {
		return idemOutcome[domain.Job]{}, false, err
	}
	if opts.ExpectedDispatchMode != nil && *opts.ExpectedDispatchMode != policy.DispatchMode {
		return idemOutcome[domain.Job]{}, false, conflict(ErrCodeStateConflict, fmt.Sprintf("active dispatch mode %q does not match expected mode %q", policy.DispatchMode, *opts.ExpectedDispatchMode), nil)
	}
	createOpts := opts
	createOpts.TenantID = existing.TenantID
	eventID := sagaEventID(createOpts, "create:job", "")
	// Source job is already deleted, so exact diffing against source is not
	// possible; fall back to the request-hash-bound supplied override keys.
	return svc.recoverCreatedJobOutcomeWithOverrides(ctx, eventID, existing.PoolID, assignedID, true, policy, suppliedRetryOverrideFieldNames(override))
}

// ReceiveWebhook validates sourceId, enforces Idempotency-Key, and emits an inbound event.
func (s *jobLifecycleService) ReceiveWebhook(ctx context.Context, opts MutateOptions, sourceID string, payload map[string]any) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSource, sourceID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	if payload == nil {
		return zero, badRequest("webhook payload must be a JSON object", nil)
	}
	candidateEventID, err := s.svc.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "webhook:in", sourceID, payload, candidateEventID, "",
		func(ctx context.Context, eventID string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, sourceID)
			if err != nil {
				return out, err
			}
			if prio, ok := payload["priority"].(float64); ok {
				if msg := webhookin.CheckPriorityCap(src.CronPriorityCap, prio); msg != "" {
					return out, unprocessable(ErrCodeUnprocessable, msg, nil)
				}
			}
			if !opts.DryRun {
				now := s.svc.nowUTC()
				ev := domain.Event{
					ID: eventID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
					Type: "webhook.received", Provenance: domain.EventProvenanceWebhook, Shard: s.svc.shardFor(sourceID),
					Data: map[string]any{"source_id": sourceID, "payload": payload},
				}
				if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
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

// ReceiveSignedWebhook verifies inbound signatures fail-closed on raw bytes,
// normalizes vendor payloads, binds _chef_webhook_trigger to Source.TenantID, and appends to outbox.
func (s *registrationLeaseService) ReceiveSignedWebhook(ctx context.Context, opts MutateOptions, sourceID string, rawBody []byte, header http.Header) (AcceptedResult, error) {
	if err := domain.ValidateEntityID(domain.KindSource, sourceID); err != nil {
		return AcceptedResult{}, badRequest(err.Error(), err)
	}
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, sourceID)
	if err != nil {
		return AcceptedResult{}, err
	}
	prep, kind, msg, cause := webhookin.PrepareSignedDelivery(ctx, s.svc.deps.SecretResolver, src, rawBody, header, s.svc.nowUTC())
	if kind != webhookin.ErrNone {
		return AcceptedResult{}, mapWebhookInErr(kind, msg, cause)
	}
	if strings.TrimSpace(opts.IdempotencyKey) == "" {
		opts.IdempotencyKey = prep.RawDeliveryID
	}
	if prep.TenantID != "" {
		opts.TenantID = prep.TenantID
	}
	cid := domain.DeterministicEntityID(domain.KindEvent, "webhook-in:"+sourceID, opts.IdempotencyKey)
	res, err := runIdempotent(ctx, s.svc, opts, "webhook:in", sourceID, prep.RequestFingerprint, cid, "",
		func(ctx context.Context, eventID string, _ bool) (idemOutcome[AcceptedResult], error) {
			if !opts.DryRun {
				if err := s.svc.deps.Outbox.Append(ctx, webhookin.BuildOutboxEvent(prep, eventID, s.svc.nowUTC(), s.svc.shardFor)); err != nil {
					return idemOutcome[AcceptedResult]{}, translateError(err)
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: eventID, State: "accepted"}, Status: 202}, nil
		})
	return res.Value, err
}

// PreviewSourceIngest performs dry-run inbound normalization without writing to the outbox.
func (s *registrationLeaseService) PreviewSourceIngest(ctx context.Context, id string, input SourceIngestPreviewInput) (SourceIngestPreviewResult, error) {
	if err := domain.ValidateEntityID(domain.KindSource, id); err != nil {
		return SourceIngestPreviewResult{}, badRequest(err.Error(), err)
	}
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, id)
	if err != nil {
		return SourceIngestPreviewResult{}, err
	}
	res, kind, msg, cause := webhookin.PreviewSource(src, input)
	if kind != webhookin.ErrNone {
		return SourceIngestPreviewResult{}, mapWebhookInErr(kind, msg, cause)
	}
	return res, nil
}

func mapWebhookInErr(kind webhookin.ErrKind, msg string, cause error) error {
	switch kind {
	case webhookin.ErrUnauthorized:
		return unauthorized(msg)
	case webhookin.ErrForbidden:
		return forbidden(msg)
	case webhookin.ErrUnprocessable:
		return unprocessable(ErrCodeUnprocessable, msg, cause)
	default:
		return badRequest(msg, cause)
	}
}
