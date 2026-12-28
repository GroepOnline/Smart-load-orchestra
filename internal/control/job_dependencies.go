package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type depEvalState int

const (
	depEvalReady depEvalState = iota
	depEvalPending
	depEvalFailed
)

type depEvaluation struct {
	state               depEvalState
	failedUpstreamID    string
	failedUpstreamState string
}

func validateJobDependsOnImmutable(prev, next domain.Job) error {
	if len(prev.DependsOn) != len(next.DependsOn) {
		return unprocessable(ErrCodeUnprocessable, "job depends_on is immutable", nil)
	}
	for i := range prev.DependsOn {
		if prev.DependsOn[i] != next.DependsOn[i] {
			return unprocessable(ErrCodeUnprocessable, "job depends_on is immutable", nil)
		}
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

// validateJobDependencies verifies that every direct upstream job exists in the
// same tenant and that adding job does not introduce a dependency cycle.
func (s *Service) validateJobDependencies(ctx context.Context, job domain.Job) error {
	if len(job.DependsOn) == 0 {
		return nil
	}
	if len(job.DependsOn) > domain.MaxJobDependencies {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job depends_on exceeds maximum of %d entries", domain.MaxJobDependencies), nil)
	}
	frontier := jobDependencyUpstreamIDs(job.DependsOn)
	visited := make(map[string]struct{})
	visited[job.ID] = struct{}{}
	directLevel := true
	for len(frontier) > 0 {
		loaded, err := s.deps.Aux.LoadJobsBatch(ctx, frontier)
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
			if directLevel && upstream.TenantID != job.TenantID {
				return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q belongs to a different tenant", upstreamID), nil)
			}
			visited[upstreamID] = struct{}{}
			for _, parent := range upstream.DependsOn {
				if parent.JobID == job.ID {
					return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job %q dependency cycle detected via %q", job.ID, upstreamID), nil)
				}
				if _, seen := visited[parent.JobID]; !seen {
					visited[parent.JobID] = struct{}{}
					nextFrontier = append(nextFrontier, parent.JobID)
				}
			}
		}
		directLevel = false
		frontier = nextFrontier
	}
	return nil
}

func (s *Service) registerJobDependencies(ctx context.Context, job domain.Job) error {
	if len(job.DependsOn) == 0 {
		return nil
	}
	if err := s.deps.Aux.RegisterJobDependencies(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn)); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *Service) loadJobsIntoCache(ctx context.Context, ids []string, cache map[string]*domain.Job) error {
	var missing []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, cached := cache[id]; cached {
			continue
		}
		if _, queued := seen[id]; queued {
			continue
		}
		seen[id] = struct{}{}
		missing = append(missing, id)
	}
	if len(missing) == 0 {
		return nil
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, missing)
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
		cp := upstream
		cache[missing[i]] = &cp
	}
	return nil
}

func (s *Service) evaluateJobDependencies(ctx context.Context, job domain.Job, cache map[string]*domain.Job) (depEvaluation, error) {
	if len(job.DependsOn) == 0 {
		return depEvaluation{state: depEvalReady}, nil
	}
	if cache == nil {
		cache = make(map[string]*domain.Job, len(job.DependsOn))
	}
	if err := s.loadJobsIntoCache(ctx, jobDependencyUpstreamIDs(job.DependsOn), cache); err != nil {
		return depEvaluation{}, err
	}
	hasPending := false
	for _, dep := range job.DependsOn {
		upstream := cache[dep.JobID]
		if upstream == nil {
			if !dep.AllowFailure {
				return depEvaluation{
					state:               depEvalFailed,
					failedUpstreamID:    dep.JobID,
					failedUpstreamState: "missing",
				}, nil
			}
			continue
		}
		switch upstream.State {
		case domain.JobSucceeded:
			continue
		case domain.JobFailed, domain.JobCancelled:
			if !dep.AllowFailure {
				return depEvaluation{
					state:               depEvalFailed,
					failedUpstreamID:    dep.JobID,
					failedUpstreamState: string(upstream.State),
				}, nil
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

func (s *Service) jobDependenciesSatisfied(ctx context.Context, job domain.Job) (bool, error) {
	if len(job.DependsOn) == 0 {
		return true, nil
	}
	eval, err := s.evaluateJobDependencies(ctx, job, nil)
	if err != nil {
		return false, err
	}
	return eval.state == depEvalReady, nil
}

func (s *Service) dispatchAllowedByPolicy(job domain.Job, policy domain.PlatformPolicy) bool {
	return policy.DispatchMode == domain.DispatchLive ||
		policy.DispatchMode == domain.DispatchCanary ||
		(policy.DispatchMode == domain.DispatchShadow && job.HandoffMode == domain.HandoffJITEphemeral)
}

func (s *Service) dispatchWaitingDependentJob(ctx context.Context, job domain.Job) (dispatched, shouldPrune bool, err error) {
	decision, err := s.recoverWorkflowAdmissionDecision(ctx, job)
	if err != nil {
		return false, false, err
	}
	policy, err := s.admissionPolicy(ctx)
	if err != nil {
		return false, false, err
	}
	if !s.dispatchAllowedByPolicy(job, policy) {
		return false, false, nil
	}
	ok, err := s.dispatchAcceptedJobNewly(ctx, job, policy, decision)
	if err != nil {
		return false, false, err
	}
	return ok, true, nil
}

func (s *Service) emitDependencyFailedEvent(ctx context.Context, job domain.Job, eval depEvaluation) error {
	evID := deterministicEntityID(domain.KindEvent, "dep-failed", job.ID, eval.failedUpstreamID)
	return s.emitEventWithID(ctx, evID, "job.dependency_failed", job.ID, nil, nil, map[string]any{
		"job_id":          job.ID,
		"upstream_job_id": eval.failedUpstreamID,
		"upstream_state":  eval.failedUpstreamState,
		"reason":          "upstream_dependency_failed",
	})
}

func (s *Service) cancelFailedDependentJob(ctx context.Context, job domain.Job, eval depEvaluation) (domain.Job, error) {
	cancelled, _, err := s.CancelJob(ctx, MutateOptions{
		IdempotencyKey: "dep-cancel:" + job.ID,
		TenantID:       job.TenantID,
	}, job.ID)
	if err != nil {
		return domain.Job{}, err
	}
	if err := s.emitDependencyFailedEvent(ctx, job, eval); err != nil {
		return domain.Job{}, err
	}
	if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
		return domain.Job{}, translateError(err)
	}
	return cancelled, nil
}

// ReconcileJobDependencies scans indexed waiting dependent jobs in O(active
// waiting jobs), dispatches jobs whose upstream dependencies are satisfied
// (while respecting workflow concurrency), and cancels jobs whose required
// upstream dependencies entered failed or cancelled states with multi-hop
// propagation.
func (s *Service) ReconcileJobDependencies(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("job dependency reconciliation limit must be positive", nil)
	}
	processed := 0
	var reconcileErrors []error
	for processed < limit {
		passProgress, err := s.reconcileJobDependenciesPass(ctx, limit, &processed, &reconcileErrors)
		if err != nil {
			reconcileErrors = append(reconcileErrors, err)
			return processed, errors.Join(reconcileErrors...)
		}
		if !passProgress || ctx.Err() != nil {
			break
		}
	}
	return processed, errors.Join(reconcileErrors...)
}

func (s *Service) reconcileJobDependenciesPass(ctx context.Context, limit int, processed *int, reconcileErrors *[]error) (bool, error) {
	passProgress := false
	cursor := ""
	for *processed < limit {
		ids, nextCursor, err := s.deps.Aux.ScanWaitingDependentJobIDs(ctx, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return passProgress, translateError(err)
		}
		if len(ids) > 0 {
			pageProgress, err := s.reconcileWaitingDependentPage(ctx, ids, limit, processed, reconcileErrors)
			if pageProgress {
				passProgress = true
			}
			if err != nil {
				return passProgress, err
			}
		}
		if nextCursor == "" {
			return passProgress, nil
		}
		cursor = nextCursor
	}
	return passProgress, nil
}

func (s *Service) loadWaitingDependentPage(ctx context.Context, ids []string, reconcileErrors *[]error) ([]*domain.Job, map[string]*domain.Job, error) {
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, fmt.Errorf("control: unexpected batch job load count %d for %d waiting ids", len(loaded), len(ids))
	}
	jobs := make([]*domain.Job, len(ids))
	var upstreamIDs []string
	for i, entry := range loaded {
		if !entry.Found {
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			*reconcileErrors = append(*reconcileErrors, fmt.Errorf("control: decode waiting job %q: %w", ids[i], err))
			continue
		}
		jobs[i] = &job
		if (job.State == domain.JobQueued || job.State == domain.JobCancelled) && len(job.DependsOn) > 0 {
			upstreamIDs = append(upstreamIDs, jobDependencyUpstreamIDs(job.DependsOn)...)
		}
	}
	cache := make(map[string]*domain.Job, len(upstreamIDs))
	if err := s.loadJobsIntoCache(ctx, upstreamIDs, cache); err != nil {
		return nil, nil, err
	}
	return jobs, cache, nil
}

func (s *Service) reconcileWaitingDependentPage(ctx context.Context, ids []string, limit int, processed *int, reconcileErrors *[]error) (bool, error) {
	jobs, cache, err := s.loadWaitingDependentPage(ctx, ids, reconcileErrors)
	if err != nil {
		return false, err
	}
	pageProgress := false
	for i, id := range ids {
		if *processed >= limit {
			break
		}
		job := jobs[i]
		if job == nil || len(job.DependsOn) == 0 || (job.State != domain.JobQueued && job.State != domain.JobCancelled) {
			var upstreamIDs []string
			if job != nil {
				upstreamIDs = jobDependencyUpstreamIDs(job.DependsOn)
			}
			if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, id, upstreamIDs, false); err != nil {
				*reconcileErrors = append(*reconcileErrors, fmt.Errorf("control: prune stale waiting job %q: %w", id, translateError(err)))
			}
			continue
		}
		madeProgress, err := s.reconcileOneWaitingDependentJob(ctx, *job, cache)
		if err != nil {
			*reconcileErrors = append(*reconcileErrors, fmt.Errorf("control: reconcile dependent job %q: %w", job.ID, err))
			if ctx.Err() != nil {
				return pageProgress, nil
			}
			continue
		}
		if madeProgress {
			*processed++
			pageProgress = true
		}
	}
	return pageProgress, nil
}

func (s *Service) reconcileOneWaitingDependentJob(ctx context.Context, job domain.Job, cache map[string]*domain.Job) (bool, error) {
	if job.State == domain.JobCancelled {
		return s.reconcileCancelledWaitingDependentJob(ctx, job, cache)
	}
	eval, err := s.evaluateJobDependencies(ctx, job, cache)
	if err != nil {
		return false, err
	}
	switch eval.state {
	case depEvalPending:
		return false, nil
	case depEvalFailed:
		cancelled, err := s.cancelFailedDependentJob(ctx, job, eval)
		if err != nil {
			return false, err
		}
		cp := cancelled
		cache[job.ID] = &cp
		return true, nil
	case depEvalReady:
		allowed, err := s.workflowConcurrencyDispatchAllowed(ctx, job)
		if err != nil || !allowed {
			return false, err
		}
		dispatched, shouldPrune, err := s.dispatchWaitingDependentJob(ctx, job)
		if err != nil {
			return false, err
		}
		if shouldPrune {
			if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
				return dispatched, translateError(err)
			}
		}
		return dispatched, nil
	default:
		return false, nil
	}
}

func (s *Service) reconcileCancelledWaitingDependentJob(ctx context.Context, job domain.Job, cache map[string]*domain.Job) (bool, error) {
	eval, err := s.evaluateJobDependencies(ctx, job, cache)
	if err != nil {
		return false, err
	}
	if eval.state == depEvalFailed {
		if err := s.emitDependencyFailedEvent(ctx, job, eval); err != nil {
			return false, err
		}
		if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
			return false, translateError(err)
		}
		return true, nil
	}
	if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), false); err != nil {
		return false, translateError(err)
	}
	return false, nil
}
