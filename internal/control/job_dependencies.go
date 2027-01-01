package control

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/depoutputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type skipDepPruneKey struct{}

func withSkipDepPrune(ctx context.Context) context.Context { return context.WithValue(ctx, skipDepPruneKey{}, true) }
func skipDepPruneFromContext(ctx context.Context) bool       { skip, _ := ctx.Value(skipDepPruneKey{}).(bool); return skip }

type depEvalState int

const (
	depEvalReady depEvalState = iota
	depEvalPending
	depEvalFailed
)

type depEvaluation struct {
	state                                 depEvalState
	failedUpstreamID, failedUpstreamState string
}

func jobDependencyEqual(a, b domain.JobDependency) bool {
	return a.JobID == b.JobID && a.AllowFailure == b.AllowFailure && slices.Equal(a.ArtifactInputs, b.ArtifactInputs) && slices.Equal(a.OutputInputs, b.OutputInputs)
}

func validateJobDependsOnImmutable(prev, next domain.Job) error {
	if !slices.EqualFunc(prev.DependsOn, next.DependsOn, jobDependencyEqual) {
		return unprocessable(ErrCodeUnprocessable, "job depends_on is immutable", nil)
	}
	return nil
}

func validateJobTrustTierImmutable(prev, next domain.Job) error {
	if prev.TrustTier != next.TrustTier {
		return unprocessable(ErrCodeUnprocessable, "job trust_tier is immutable", nil)
	}
	return nil
}

func jobDependencyUpstreamIDs(deps []domain.JobDependency) []string {
	if len(deps) == 0 {
		return nil
	}
	ids := make([]string, len(deps))
	for i, dep := range deps {
		ids[i] = dep.JobID
	}
	return ids
}

func validateDirectUpstreamJob(job, upstream domain.Job, upstreamID string) error {
	if upstream.TenantID != job.TenantID {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q belongs to a different tenant", upstreamID), nil)
	}
	if upstream.TrustTier != job.TrustTier {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q has trust_tier %q, expected %q", upstreamID, upstream.TrustTier, job.TrustTier), nil)
	}
	return nil
}

func appendUpstreamParents(jobID, upstreamID string, parents []domain.JobDependency, visited map[string]struct{}, nextFrontier []string) ([]string, error) {
	for _, parent := range parents {
		if parent.JobID == jobID {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job %q dependency cycle detected via %q", jobID, upstreamID), nil)
		}
		if _, seen := visited[parent.JobID]; !seen {
			visited[parent.JobID] = struct{}{}
			nextFrontier = append(nextFrontier, parent.JobID)
		}
	}
	return nextFrontier, nil
}

func (s *jobGraphService) validateJobDependencies(ctx context.Context, job domain.Job) error {
	if len(job.DependsOn) == 0 {
		return nil
	}
	if len(job.DependsOn) > domain.MaxJobDependencies {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job depends_on exceeds maximum of %d entries", domain.MaxJobDependencies), nil)
	}
	frontier, visited, directLevel := jobDependencyUpstreamIDs(job.DependsOn), map[string]struct{}{job.ID: {}}, true
	for len(frontier) > 0 {
		loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, frontier)
		if err != nil {
			return translateError(err)
		}
		if len(loaded) != len(frontier) {
			return fmt.Errorf("control: unexpected batch job load count %d for %d dependency ids", len(loaded), len(frontier))
		}
		var nextFrontier []string
		for i, entry := range loaded {
			upstreamID := frontier[i]
			if !entry.Found {
				if directLevel {
					return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown upstream dependency job %q", upstreamID), nil)
				}
				continue
			}
			var upstream domain.Job
			if err := json.Unmarshal(entry.Payload, &upstream); err != nil {
				return fmt.Errorf("control: decode upstream job %q: %w", upstreamID, err)
			}
			if directLevel {
				if err := validateDirectUpstreamJob(job, upstream, upstreamID); err != nil {
					return err
				}
			}
			visited[upstreamID] = struct{}{}
			if nextFrontier, err = appendUpstreamParents(job.ID, upstreamID, upstream.DependsOn, visited, nextFrontier); err != nil {
				return err
			}
		}
		directLevel, frontier = false, nextFrontier
	}
	return nil
}

func (s *jobGraphService) registerJobDependencies(ctx context.Context, job domain.Job) error {
	if len(job.DependsOn) == 0 {
		return nil
	}
	return translateError(s.svc.deps.Aux.RegisterJobDependencies(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn)))
}

func (s *jobGraphService) loadJobsIntoCache(ctx context.Context, ids []string, cache map[string]*domain.Job) error {
	var missing []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, cached := cache[id]; !cached {
			if _, queued := seen[id]; !queued {
				seen[id], missing = struct{}{}, append(missing, id)
			}
		}
	}
	if len(missing) == 0 {
		return nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, missing)
	if err != nil {
		return translateError(err)
	}
	if len(loaded) != len(missing) {
		return fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(missing))
	}
	for i, entry := range loaded {
		if !entry.Found {
			cache[missing[i]] = nil
			continue
		}
		var upstream domain.Job
		if err := json.Unmarshal(entry.Payload, &upstream); err != nil {
			return fmt.Errorf("control: decode upstream job %q: %w", missing[i], err)
		}
		cache[missing[i]] = &upstream
	}
	return nil
}

func (s *jobGraphService) evaluateJobDependencies(ctx context.Context, job domain.Job, cache map[string]*domain.Job) (depEvaluation, error) {
	if len(job.DependsOn) == 0 {
		return depEvaluation{state: depEvalReady}, nil
	}
	if cache == nil {
		cache = make(map[string]*domain.Job, len(job.DependsOn))
	}
	if err := s.svc.loadJobsIntoCache(ctx, jobDependencyUpstreamIDs(job.DependsOn), cache); err != nil {
		return depEvaluation{}, err
	}
	hasPending := false
	for _, dep := range job.DependsOn {
		upstream := cache[dep.JobID]
		if upstream == nil {
			if !dep.AllowFailure {
				return depEvaluation{state: depEvalFailed, failedUpstreamID: dep.JobID, failedUpstreamState: "missing"}, nil
			}
			continue
		}
		switch upstream.State {
		case domain.JobSucceeded:
			continue
		case domain.JobFailed, domain.JobCancelled:
			if !dep.AllowFailure {
				return depEvaluation{state: depEvalFailed, failedUpstreamID: dep.JobID, failedUpstreamState: string(upstream.State)}, nil
			}
		default:
			hasPending = true
		}
	}
	if hasPending {
		return depEvaluation{state: depEvalPending}, nil
	}
	return depEvaluation{state: depEvalReady}, nil
}

func (s *jobGraphService) jobDependenciesSatisfied(ctx context.Context, job domain.Job) (bool, error) {
	if len(job.DependsOn) == 0 {
		return true, nil
	}
	eval, err := s.svc.evaluateJobDependencies(ctx, job, nil)
	return eval.state == depEvalReady, err
}

func (s *jobGraphService) dispatchAllowedByPolicy(job domain.Job, policy domain.PlatformPolicy) bool {
	return policy.DispatchMode == domain.DispatchLive || policy.DispatchMode == domain.DispatchCanary ||
		(policy.DispatchMode == domain.DispatchShadow && job.HandoffMode == domain.HandoffJITEphemeral)
}

func (s *jobGraphService) dispatchWaitingDependentJob(ctx context.Context, job domain.Job, policy domain.PlatformPolicy) (dispatched, shouldPrune bool, err error) {
	decision, err := s.svc.recoverWorkflowAdmissionDecision(ctx, job)
	if err != nil || !s.svc.dispatchAllowedByPolicy(job, policy) {
		return false, false, err
	}
	ok, err := s.svc.dispatchAcceptedJobNewly(ctx, job, policy, decision)
	return ok, err == nil, err
}

func (s *jobGraphService) emitDependencyFailedEvent(ctx context.Context, job domain.Job, eval depEvaluation) error {
	evID := deterministicEntityID(domain.KindEvent, "dep-failed", job.ID, eval.failedUpstreamID)
	return s.svc.emitEventWithID(ctx, evID, "job.dependency_failed", job.ID, nil, nil, map[string]any{
		"job_id": job.ID, "upstream_job_id": eval.failedUpstreamID, "upstream_state": eval.failedUpstreamState, "reason": "upstream_dependency_failed",
	})
}

func (s *jobGraphService) cancelFailedDependentJob(ctx context.Context, job domain.Job, eval depEvaluation) (domain.Job, error) {
	cancelled, _, err := s.svc.CancelJob(withSkipDepPrune(ctx), MutateOptions{IdempotencyKey: "dep-cancel:" + job.ID, TenantID: job.TenantID}, job.ID)
	if err != nil {
		return domain.Job{}, err
	}
	if err := s.svc.emitDependencyFailedEvent(ctx, job, eval); err != nil {
		return domain.Job{}, err
	}
	if _, err := s.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
		return domain.Job{}, translateError(err)
	}
	return cancelled, nil
}

func (s *jobGraphService) resolveAndAttachJobOutputs(ctx context.Context, job domain.Job, cache map[string]*domain.Job) (domain.Job, bool, error) {
	if depoutputs.HasInputs(job.DependsOn) {
		if cache == nil {
			cache = make(map[string]*domain.Job, len(job.DependsOn))
		}
		if err := s.svc.loadJobsIntoCache(ctx, jobDependencyUpstreamIDs(job.DependsOn), cache); err != nil {
			return job, false, err
		}
	}
	return depoutputs.ResolveAndAttach(ctx, job, cache, depoutputs.AttachOps{
		LoadJob:     func(ctx context.Context, id string) (domain.Job, error) { j, _, err := s.svc.GetJob(ctx, id); return j, err },
		IsNotFound:  func(err error) bool { ce, ok := AsControlError(err); return ok && ce.Code == ErrCodeNotFound },
		IsRetryable: retryableJobCancellationError,
		PutJob: func(ctx context.Context, current, next domain.Job) (domain.Job, error) {
			ifMatch := domain.ETag(current.Revision)
			u, _, err := s.svc.PutJob(ctx, current.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, next)
			return u, err
		},
		CancelJob: func(ctx context.Context, job domain.Job, fail depoutputs.Failure) (domain.Job, error) {
			return s.svc.cancelFailedDependentJob(ctx, job, depEvaluation{state: depEvalFailed, failedUpstreamID: fail.UpstreamID, failedUpstreamState: fail.Reason})
		},
		Exhausted: func(jobID string) error {
			return conflict(ErrCodeStateConflict, fmt.Sprintf("control job %q resolved outputs attachment exhausted revision retry budget", jobID), nil)
		},
	})
}
