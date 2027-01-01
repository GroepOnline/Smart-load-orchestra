package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const defaultJobDepsSafetySweepInterval = 60 * time.Second

func (s *jobGraphService) jobDepsSafetySweepInterval() time.Duration {
	if s.svc.cfg.JobDepsSafetySweepInterval > 0 {
		return s.svc.cfg.JobDepsSafetySweepInterval
	}
	return defaultJobDepsSafetySweepInterval
}

func (s *jobGraphService) shouldRunDepsSafetySweep(now time.Time) bool {
	interval := s.svc.jobDepsSafetySweepInterval()
	s.depsSweepMu.Lock()
	defer s.depsSweepMu.Unlock()
	if s.depsLastSweep.IsZero() {
		s.depsLastSweep = now
		return false
	}
	if now.Sub(s.depsLastSweep) < interval {
		return false
	}
	s.depsLastSweep = now
	return true
}

func (s *jobGraphService) loadDepsSweepCursor() string {
	s.depsSweepMu.Lock()
	defer s.depsSweepMu.Unlock()
	return s.depsSweepCursor
}

func (s *jobGraphService) saveDepsSweepCursor(nextCursor string) {
	s.depsSweepMu.Lock()
	defer s.depsSweepMu.Unlock()
	s.depsSweepCursor = nextCursor
}

type depReconcileTick struct {
	svc                                                  *Service
	limit, pageLimit, processed                          int
	errors                                               []error
	jobCache                                             map[string]*domain.Job
	resolvedCandidates, handledUpstreams, frontierQueued map[string]struct{}
	frontier                                             []string
	policy                                               domain.PlatformPolicy
	policyLoaded                                         bool
}

func newDepReconcileTick(s *Service, limit int) *depReconcileTick {
	pageLimit := s.cfg.MaxPageLimit
	if pageLimit < 1 {
		pageLimit = limit
	}
	return &depReconcileTick{
		svc: s, limit: limit, pageLimit: pageLimit, jobCache: make(map[string]*domain.Job),
		resolvedCandidates: make(map[string]struct{}), handledUpstreams: make(map[string]struct{}), frontierQueued: make(map[string]struct{}),
	}
}

func (t *depReconcileTick) admissionPolicy(ctx context.Context) (domain.PlatformPolicy, error) {
	if t.policyLoaded {
		return t.policy, nil
	}
	pol, err := t.svc.admissionPolicy(ctx)
	if err != nil {
		return domain.PlatformPolicy{}, err
	}
	t.policy, t.policyLoaded = pol, true
	return pol, nil
}

func (t *depReconcileTick) enqueueFrontier(jobID string) {
	if _, ok := t.frontierQueued[jobID]; !ok {
		t.frontierQueued[jobID], t.frontier = struct{}{}, append(t.frontier, jobID)
	}
}

// ReconcileJobDependencies drains dirty upstream jobs from
// {tenant:ctl-job}:idx:deps_dirty using the reverse dependency index
// (ListDependentJobIDs), shares one tick-wide upstream job cache and one
// PlatformPolicy snapshot, propagates multi-hop cancellations in-tick, and
// runs a bounded low-frequency safety sweep over {tenant:ctl-job}:idx:deps_waiting.
func (s *jobGraphService) ReconcileJobDependencies(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("job dependency reconciliation limit must be positive", nil)
	}
	tick := newDepReconcileTick(s.svc, limit)
	matrixProcessed, err := s.svc.ReconcileMatrixGroups(ctx, limit)
	tick.processed += matrixProcessed
	if err != nil {
		tick.errors = append(tick.errors, err)
	}
	if err := tick.drainDirtyUpstreams(ctx); err != nil {
		tick.errors = append(tick.errors, err)
		return tick.processed, errors.Join(tick.errors...)
	}
	if tick.processed < tick.limit && ctx.Err() == nil && s.svc.shouldRunDepsSafetySweep(s.svc.nowUTC()) {
		if err := tick.runSafetySweepPage(ctx); err != nil {
			tick.errors = append(tick.errors, err)
		}
	}
	return tick.processed, errors.Join(tick.errors...)
}

func (t *depReconcileTick) drainDirtyUpstreams(ctx context.Context) error {
	cursor := ""
	for t.processed < t.limit && ctx.Err() == nil {
		dirtyIDs, nextCursor, err := t.svc.deps.Aux.ScanDirtyDependencyUpstreamIDs(ctx, cursor, t.pageLimit)
		if err != nil {
			return translateError(err)
		}
		if len(dirtyIDs) == 0 {
			return nil
		}
		var clearIDs []string
		for _, upstreamID := range dirtyIDs {
			if t.processed >= t.limit || ctx.Err() != nil {
				break
			}
			if _, handled := t.handledUpstreams[upstreamID]; handled {
				continue
			}
			t.handledUpstreams[upstreamID] = struct{}{}
			clean, err := t.reconcileUpstreamDependents(ctx, upstreamID)
			if err != nil {
				t.errors = append(t.errors, err)
				continue
			}
			if clean {
				clearIDs = append(clearIDs, upstreamID)
			}
		}
		if len(clearIDs) > 0 {
			if err := t.svc.deps.Aux.ClearDirtyDependencyUpstreamIDs(ctx, clearIDs...); err != nil {
				t.errors = append(t.errors, fmt.Errorf("control: clear dirty dependency upstreams: %w", translateError(err)))
			}
		}
		if err := t.drainFrontier(ctx); err != nil {
			return err
		}
		if nextCursor == "" {
			return nil
		}
		cursor = nextCursor
	}
	return nil
}

func (t *depReconcileTick) drainFrontier(ctx context.Context) error {
	var clearIDs []string
	for len(t.frontier) > 0 && t.processed < t.limit && ctx.Err() == nil {
		upstreamID := t.frontier[0]
		t.frontier = t.frontier[1:]
		if _, handled := t.handledUpstreams[upstreamID]; handled {
			continue
		}
		t.handledUpstreams[upstreamID] = struct{}{}
		clean, err := t.reconcileUpstreamDependents(ctx, upstreamID)
		if err != nil {
			t.errors = append(t.errors, err)
			continue
		}
		if clean {
			clearIDs = append(clearIDs, upstreamID)
		}
	}
	if len(clearIDs) > 0 {
		if err := t.svc.deps.Aux.ClearDirtyDependencyUpstreamIDs(ctx, clearIDs...); err != nil {
			t.errors = append(t.errors, fmt.Errorf("control: clear frontier dirty dependency upstreams: %w", translateError(err)))
		}
	}
	return nil
}

func (t *depReconcileTick) reconcileUpstreamDependents(ctx context.Context, upstreamID string) (bool, error) {
	cursor := ""
	clean := true
	for {
		if t.processed >= t.limit || ctx.Err() != nil {
			return false, nil //nolint:nilerr // stop reconciliation cleanly on context cancellation
		}
		dependentIDs, nextCursor, err := t.svc.deps.Aux.ListDependentJobIDs(ctx, upstreamID, cursor, t.pageLimit)
		if err != nil {
			return false, translateError(err)
		}
		if len(dependentIDs) > 0 {
			hadError, hitLimit, batchErr := t.reconcileCandidateBatch(ctx, dependentIDs)
			if batchErr != nil {
				return false, batchErr
			}
			if hadError || hitLimit || ctx.Err() != nil {
				clean = false
			}
			if hitLimit || ctx.Err() != nil {
				return false, nil //nolint:nilerr // stop reconciliation cleanly on context cancellation
			}
		}
		if nextCursor == "" {
			return clean, nil
		}
		cursor = nextCursor
	}
}

func (t *depReconcileTick) runSafetySweepPage(ctx context.Context) error {
	cursor := t.svc.loadDepsSweepCursor()
	ids, nextCursor, err := t.svc.deps.Aux.ScanWaitingDependentJobIDs(ctx, cursor, t.pageLimit)
	if err != nil {
		return translateError(err)
	}
	if len(ids) == 0 {
		t.svc.saveDepsSweepCursor(nextCursor)
		return nil
	}
	hadError, hitLimit, err := t.reconcileCandidateBatch(ctx, ids)
	if err != nil {
		return err
	}
	if !hadError && !hitLimit && ctx.Err() == nil {
		t.svc.saveDepsSweepCursor(nextCursor)
	}
	return t.drainFrontier(ctx)
}

func (t *depReconcileTick) missingCandidateIDs(ids []string) []string {
	var missing []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, cached := t.jobCache[id]; cached {
			continue
		}
		if _, queued := seen[id]; queued {
			continue
		}
		seen[id] = struct{}{}
		missing = append(missing, id)
	}
	return missing
}

func (t *depReconcileTick) populateMissingCandidates(ctx context.Context, missing []string) (bool, error) {
	if len(missing) == 0 {
		return false, nil
	}
	loaded, err := t.svc.deps.Aux.LoadJobsBatch(ctx, missing)
	if err != nil {
		return true, translateError(err)
	}
	if len(loaded) != len(missing) {
		return true, fmt.Errorf("control: unexpected batch job load count %d for %d waiting ids", len(loaded), len(missing))
	}
	hadError := false
	for i, entry := range loaded {
		if !entry.Found {
			t.jobCache[missing[i]] = nil
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			t.errors = append(t.errors, fmt.Errorf("control: decode waiting job %q: %w", missing[i], err))
			hadError = true
			continue
		}
		cp := job
		t.jobCache[missing[i]] = &cp
	}
	return hadError, nil
}

func (t *depReconcileTick) loadCandidateBatch(ctx context.Context, ids []string) ([]*domain.Job, bool, error) {
	hadError, err := t.populateMissingCandidates(ctx, t.missingCandidateIDs(ids))
	if err != nil {
		return nil, true, err
	}
	jobs := make([]*domain.Job, len(ids))
	var upstreamIDs []string
	for i, id := range ids {
		job := t.jobCache[id]
		jobs[i] = job
		if job != nil && (job.State == domain.JobQueued || job.State == domain.JobCancelled) && len(job.DependsOn) > 0 {
			upstreamIDs = append(upstreamIDs, jobDependencyUpstreamIDs(job.DependsOn)...)
		}
	}
	if err := t.svc.loadJobsIntoCache(ctx, upstreamIDs, t.jobCache); err != nil {
		return nil, true, err
	}
	return jobs, hadError, nil
}

func (t *depReconcileTick) filterUnresolvedCandidates(rawIDs []string) []string {
	ids := make([]string, 0, len(rawIDs))
	for _, id := range rawIDs {
		if _, done := t.resolvedCandidates[id]; done {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}

func isStaleDependentCandidate(job *domain.Job) bool {
	return job == nil || len(job.DependsOn) == 0 || (job.State != domain.JobQueued && job.State != domain.JobCancelled)
}

func (t *depReconcileTick) pruneStaleCandidate(ctx context.Context, id string, job *domain.Job) bool {
	var upstreamIDs []string
	if job != nil {
		upstreamIDs = jobDependencyUpstreamIDs(job.DependsOn)
	}
	if _, err := t.svc.deps.Aux.PruneWaitingDependentJob(ctx, id, upstreamIDs, false); err != nil {
		t.errors = append(t.errors, fmt.Errorf("control: prune stale waiting job %q: %w", id, translateError(err)))
		return true
	}
	t.resolvedCandidates[id] = struct{}{}
	return false
}

func (t *depReconcileTick) reconcileCandidateBatch(ctx context.Context, rawIDs []string) (hadError, hitLimit bool, err error) {
	ids := t.filterUnresolvedCandidates(rawIDs)
	if len(ids) == 0 {
		return false, false, nil
	}
	jobs, loadErr, err := t.loadCandidateBatch(ctx, ids)
	if err != nil {
		return true, false, err
	}
	hadError = loadErr
	for i, id := range ids {
		if t.processed >= t.limit {
			return hadError, true, nil
		}
		job := jobs[i]
		if isStaleDependentCandidate(job) {
			if t.pruneStaleCandidate(ctx, id, job) {
				hadError = true
			}
			continue
		}
		madeProgress, resolved, recErr := t.reconcileOneWaitingDependentJob(ctx, *job)
		if madeProgress {
			t.processed++
		}
		if recErr != nil {
			t.errors = append(t.errors, fmt.Errorf("control: reconcile dependent job %q: %w", job.ID, recErr))
			hadError = true
			if ctx.Err() != nil {
				return hadError, false, nil //nolint:nilerr // stop batch reconciliation cleanly on context cancellation
			}
			continue
		}
		if resolved {
			t.resolvedCandidates[job.ID] = struct{}{}
		}
	}
	return hadError, false, nil
}

func (t *depReconcileTick) reconcileOneWaitingDependentJob(ctx context.Context, job domain.Job) (madeProgress, resolved bool, err error) {
	if job.State == domain.JobCancelled {
		return t.reconcileCancelledWaitingDependentJob(ctx, job)
	}
	eval, err := t.svc.evaluateJobDependencies(ctx, job, t.jobCache)
	if err != nil {
		return false, false, err
	}
	switch eval.state {
	case depEvalPending:
		return false, false, nil
	case depEvalFailed:
		cancelled, err := t.svc.cancelFailedDependentJob(ctx, job, eval)
		if err != nil {
			return false, false, err
		}
		cp := cancelled
		t.jobCache[job.ID] = &cp
		t.enqueueFrontier(job.ID)
		return true, true, nil
	case depEvalReady:
		return t.reconcileReadyWaitingDependentJob(ctx, job)
	default:
		return false, false, nil
	}
}

func (t *depReconcileTick) reconcileReadyWaitingDependentJob(ctx context.Context, job domain.Job) (madeProgress, resolved bool, err error) {
	updated, cancelled, err := t.svc.resolveAndAttachJobOutputs(ctx, job, t.jobCache)
	if err != nil {
		return false, false, err
	}
	cp := updated
	t.jobCache[job.ID] = &cp
	if cancelled {
		t.enqueueFrontier(job.ID)
		return true, true, nil
	}
	job = updated
	if job.IsApprovalGate() {
		activated, err := t.svc.activateApprovalGate(ctx, job)
		if err != nil {
			return false, false, err
		}
		if _, err := t.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
			return activated, false, translateError(err)
		}
		return activated, true, nil
	}
	allowed, err := t.svc.workflowConcurrencyDispatchAllowed(ctx, job)
	if err != nil || !allowed {
		return false, false, err
	}
	matrixAllowed, err := t.svc.matrixMaxParallelDispatchAllowed(ctx, job)
	if err != nil || !matrixAllowed {
		return false, false, err
	}
	policy, err := t.admissionPolicy(ctx)
	if err != nil {
		return false, false, err
	}
	dispatched, shouldPrune, err := t.svc.dispatchWaitingDependentJob(ctx, job, policy)
	if err != nil {
		return false, false, err
	}
	if shouldPrune {
		if _, err := t.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
			return dispatched, false, translateError(err)
		}
		return dispatched, true, nil
	}
	return dispatched, false, nil
}

func (t *depReconcileTick) reconcileCancelledWaitingDependentJob(ctx context.Context, job domain.Job) (madeProgress, resolved bool, err error) {
	eval, err := t.svc.evaluateJobDependencies(ctx, job, t.jobCache)
	if err != nil {
		return false, false, err
	}
	upstreamIDs := jobDependencyUpstreamIDs(job.DependsOn)
	if eval.state == depEvalFailed {
		pruned, err := t.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, upstreamIDs, true)
		if err != nil {
			return false, false, translateError(err)
		}
		if !pruned {
			return false, true, nil
		}
		if err := t.svc.emitDependencyFailedEvent(ctx, job, eval); err != nil {
			return false, false, err
		}
		t.enqueueFrontier(job.ID)
		return true, true, nil
	}
	if _, err := t.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, upstreamIDs, false); err != nil {
		return false, false, translateError(err)
	}
	return false, true, nil
}
