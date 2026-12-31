package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// RetrySweepReport summarizes one bounded SweepDueRetries pass.
type RetrySweepReport struct {
	Scanned    int
	Dispatched int
	Deferred   int
	Pruned     int
	Skipped    int
	Errors     int
}

type resolvedProfileCtxKey struct{}

func withResolvedExecutionProfile(ctx context.Context, profile *domain.ExecutionProfile) context.Context {
	if profile == nil {
		return ctx
	}
	return context.WithValue(ctx, resolvedProfileCtxKey{}, *profile)
}

func resolvedExecutionProfileFromContext(ctx context.Context, profileID string) (domain.ExecutionProfile, bool) {
	p, ok := ctx.Value(resolvedProfileCtxKey{}).(domain.ExecutionProfile)
	if !ok || p.ID != profileID {
		return domain.ExecutionProfile{}, false
	}
	return p, true
}

func (s *jobRetryService) resolveEffectiveJobRetryPolicy(ctx context.Context, job *domain.Job) (*domain.ExecutionProfile, error) {
	if job == nil || job.IsApprovalGate() || job.RetryPolicy != nil || job.ProfileID == "" {
		return nil, nil
	}
	if domain.ValidateEntityID(domain.KindExecutionProfile, job.ProfileID) != nil {
		return nil, nil //nolint:nilerr // invalid profile_id is deferred to validateJobAdmission for canonical field validation
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return nil, nil
		}
		return nil, err
	}
	if profile.RetryPolicy != nil {
		job.RetryPolicy = profile.RetryPolicy.Clone()
	}
	return &profile, nil
}

// SweepDueRetries claims up to limit jobs whose next_retry_at <= now from the
// same-slot Valkey retry index, transitions each retry_wait job back to queued
// via revision-bound CAS, and dispatches the next numbered attempt.
func (s *jobRetryService) SweepDueRetries(ctx context.Context, limit int) (RetrySweepReport, error) {
	var report RetrySweepReport
	if limit < 1 {
		limit = s.svc.cfg.DefaultPageLimit
	}
	now := s.svc.nowUTC()
	ids, err := s.svc.deps.Aux.ListDueJobRetryIDs(ctx, now, limit)
	if err != nil {
		return report, translateError(err)
	}
	if len(ids) == 0 {
		return report, nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return report, translateError(err)
	}
	if len(loaded) != len(ids) {
		return report, fmt.Errorf("control: unexpected batch job load count %d for %d due retry ids", len(loaded), len(ids))
	}
	policy, err := s.svc.admissionPolicy(ctx)
	if err != nil {
		return report, err
	}
	for i, entry := range loaded {
		jobID := ids[i]
		report.Scanned++
		if !entry.Found {
			if err := s.svc.deps.Aux.RemoveJobRetry(ctx, jobID); err != nil {
				slog.WarnContext(ctx, "control: prune missing retry index entry failed", "job_id", jobID, "error", err)
			}
			report.Pruned++
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			report.Errors++
			continue
		}
		s.sweepOneDueRetryJob(ctx, job, entry.Revision, policy, now, &report)
	}
	return report, nil
}

func (s *jobRetryService) sweepOneDueRetryJob(ctx context.Context, job domain.Job, revision int64, policy domain.PlatformPolicy, now time.Time, report *RetrySweepReport) {
	if job.State != domain.JobRetryWait {
		if err := s.svc.deps.Aux.RemoveJobRetry(ctx, job.ID); err != nil {
			slog.WarnContext(ctx, "control: prune non-retry_wait index entry failed", "job_id", job.ID, "state", string(job.State), "error", err)
		}
		report.Pruned++
		return
	}
	if job.NextRetryAt != nil && job.NextRetryAt.After(now) {
		if err := s.svc.deps.Aux.EnqueueJobRetry(ctx, job.ID, *job.NextRetryAt); err != nil {
			slog.WarnContext(ctx, "control: reschedule future retry index entry failed", "job_id", job.ID, "error", err)
		}
		report.Skipped++
		return
	}
	next := job
	if err := next.Apply(domain.JobRequeue); err != nil {
		report.Errors++
		return
	}
	next.NextRetryAt = nil
	next.Revision = revision + 1
	next.UpdatedAt = now
	if err := next.Validate(); err != nil {
		report.Errors++
		return
	}
	raw, err := json.Marshal(next)
	if err != nil {
		report.Errors++
		return
	}
	if _, err := s.svc.deps.Aux.SaveJobAdmission(ctx, raw, revision, next.TenantID, jobAdmissionClass(job.State), jobAdmissionClass(next.State)); err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			report.Skipped++
			return
		}
		report.Errors++
		return
	}
	if err := s.svc.deps.Aux.RemoveJobRetry(ctx, next.ID); err != nil {
		slog.WarnContext(ctx, "control: remove claimed retry index entry failed", "job_id", next.ID, "error", err)
	}
	s.dispatchClaimedRetryJob(ctx, next, policy, report)
}

func (s *jobRetryService) dispatchClaimedRetryJob(ctx context.Context, next domain.Job, policy domain.PlatformPolicy, report *RetrySweepReport) {
	attemptNumber := max(next.AttemptCount+1, 1)
	if _, err := s.svc.dispatchAcceptedJobForAttempt(ctx, next, policy, nil, attemptNumber); err != nil {
		if isTransientCapacitySaturation(err) {
			deferErr := s.svc.handleSaturatedAdmission(ctx, next, policy, err)
			if deferErr == nil {
				report.Deferred++
				return
			}
			slog.WarnContext(ctx, "control: defer saturated retry job to backlog failed", "job_id", next.ID, "error", deferErr)
		}
		if _, blErr := s.svc.deps.Aux.EnqueuePoolBacklog(ctx, next.PoolID, next.ID, next.TenantID, next.Priority, true); blErr != nil {
			slog.WarnContext(ctx, "control: restore retry job to pool backlog failed", "job_id", next.ID, "pool_id", next.PoolID, "error", blErr)
		}
		report.Errors++
		return
	}
	report.Dispatched++
}
