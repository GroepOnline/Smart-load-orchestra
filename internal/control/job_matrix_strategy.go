package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *jobMatrixService) matrixMaxParallelDispatchAllowed(ctx context.Context, job domain.Job) (bool, error) {
	if job.MatrixGroupID == nil || *job.MatrixGroupID == "" || job.MaxParallel == nil || *job.MaxParallel <= 0 {
		return true, nil
	}
	state, err := s.svc.deps.Aux.LoadJobMatrixGroupState(ctx, *job.MatrixGroupID)
	if err != nil {
		return false, translateError(err)
	}
	if !state.Found {
		return true, nil
	}
	return slices.Contains(state.Active, job.ID), nil
}

func (s *jobMatrixService) emitMatrixFailFastEvent(ctx context.Context, sibling, failedCell domain.Job, groupID string) error {
	evID := deterministicEntityID(domain.KindEvent, "matrix-fail-fast", sibling.ID, failedCell.ID)
	return s.svc.emitEventWithID(ctx, evID, "job.matrix_fail_fast_cancelled", sibling.ID, nil, nil, map[string]any{
		"job_id":          sibling.ID,
		"matrix_group_id": groupID,
		"failed_job_id":   failedCell.ID,
		"reason":          "matrix_fail_fast",
	})
}

func (s *jobMatrixService) cancelMatrixFailFastSiblingJob(ctx context.Context, sibling, failedCell domain.Job, groupID string) (domain.Job, error) {
	cancelled, _, err := s.svc.CancelJob(withSkipDepPrune(ctx), MutateOptions{
		IdempotencyKey: "matrix-fail-fast:" + groupID + ":" + sibling.ID,
		TenantID:       sibling.TenantID,
	}, sibling.ID)
	if err != nil {
		return domain.Job{}, err
	}
	if err := s.svc.emitMatrixFailFastEvent(ctx, sibling, failedCell, groupID); err != nil {
		return domain.Job{}, err
	}
	return cancelled, nil
}

// ReconcileMatrixGroups scans active matrix groups in {tenant:ctl-job}:idx:matrix_active,
// enforces fail_fast sibling cancellation on terminal cell failures, releases
// terminal max_parallel slots, promotes queued pending cells up to max_parallel,
// and prunes completed matrix groups.
func (s *jobMatrixService) ReconcileMatrixGroups(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("matrix group reconciliation limit must be positive", nil)
	}
	pageLimit := s.svc.cfg.MaxPageLimit
	if pageLimit < 1 {
		pageLimit = limit
	}
	processed := 0
	var groupErrors []error
	seen := make(map[string]struct{})
	cursor := ""
	for processed < limit && ctx.Err() == nil {
		groupIDs, nextCursor, err := s.svc.deps.Aux.ScanActiveJobMatrixGroups(ctx, cursor, pageLimit)
		if err != nil {
			return processed, errors.Join(append(groupErrors, translateError(err))...)
		}
		for _, groupID := range groupIDs {
			if processed >= limit || ctx.Err() != nil {
				break
			}
			if _, ok := seen[groupID]; ok {
				continue
			}
			seen[groupID] = struct{}{}
			n, err := s.reconcileOneMatrixGroup(ctx, groupID, limit-processed)
			processed += n
			if err != nil {
				groupErrors = append(groupErrors, fmt.Errorf("control: reconcile matrix group %q: %w", groupID, err))
			}
		}
		if nextCursor == "" {
			break
		}
		cursor = nextCursor
	}
	return processed, errors.Join(groupErrors...)
}

func (s *jobMatrixService) loadMatrixGroupMemberJobs(ctx context.Context, memberIDs []string) (map[string]*domain.Job, error) {
	out := make(map[string]*domain.Job, len(memberIDs))
	if len(memberIDs) == 0 {
		return out, nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, memberIDs)
	if err != nil {
		return nil, translateError(err)
	}
	if len(loaded) != len(memberIDs) {
		return nil, fmt.Errorf("control: unexpected matrix batch load count %d for %d members", len(loaded), len(memberIDs))
	}
	for i, entry := range loaded {
		if !entry.Found {
			out[memberIDs[i]] = nil
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			return nil, fmt.Errorf("control: decode matrix member job %q: %w", memberIDs[i], err)
		}
		cp := job
		out[memberIDs[i]] = &cp
	}
	return out, nil
}

func (s *jobMatrixService) reconcileOneMatrixGroup(ctx context.Context, groupID string, budget int) (int, error) {
	state, err := s.svc.deps.Aux.LoadJobMatrixGroupState(ctx, groupID)
	if err != nil {
		return 0, translateError(err)
	}
	if !state.Found || len(state.Members) == 0 {
		_, err := s.svc.deps.Aux.ReconcileJobMatrixGroupSlots(ctx, groupID, nil, true)
		return 0, translateError(err)
	}
	jobsByID, err := s.loadMatrixGroupMemberJobs(ctx, state.Members)
	if err != nil {
		return 0, err
	}
	firstFailed := findFirstFailedMatrixMember(state.Members, jobsByID)

	processed := 0
	if state.FailFast && firstFailed != nil {
		cancelledCount, err := s.cancelMatrixFailFastSiblings(ctx, state, jobsByID, *firstFailed, budget)
		processed += cancelledCount
		if err != nil {
			return processed, err
		}
	}

	terminalIDs, allTerminal := classifyMatrixGroupMembers(state.Members, jobsByID)
	done, err := s.finalizeMatrixGroupIfStopped(ctx, groupID, state, firstFailed != nil, terminalIDs, allTerminal)
	if err != nil || done {
		return processed, err
	}
	if state.MaxParallel <= 0 {
		return processed, nil
	}

	promoted, err := s.reconcileMatrixMaxParallelSlots(ctx, state, terminalIDs)
	if err != nil {
		return processed, err
	}
	dispatched, err := s.dispatchReadyMatrixActiveCells(ctx, state, promoted, jobsByID, budget-processed)
	return processed + dispatched, err
}

func findFirstFailedMatrixMember(members []string, jobsByID map[string]*domain.Job) *domain.Job {
	for _, id := range members {
		if job := jobsByID[id]; job != nil && job.State == domain.JobFailed {
			return job
		}
	}
	return nil
}

func (s *jobMatrixService) finalizeMatrixGroupIfStopped(ctx context.Context, groupID string, state redisstore.JobMatrixGroupState, hasFailed bool, terminalIDs []string, allTerminal bool) (bool, error) {
	if allTerminal {
		if _, err := s.svc.deps.Aux.ReconcileJobMatrixGroupSlots(ctx, groupID, terminalIDs, true); err != nil {
			return true, translateError(err)
		}
		return true, nil
	}
	if state.FailFast && hasFailed {
		if len(terminalIDs) > 0 {
			if _, err := s.svc.deps.Aux.ReconcileJobMatrixGroupSlots(ctx, groupID, terminalIDs, false); err != nil {
				return true, translateError(err)
			}
		}
		return true, nil
	}
	return false, nil
}

func (s *jobMatrixService) cancelMatrixFailFastSiblings(ctx context.Context, state redisstore.JobMatrixGroupState, jobsByID map[string]*domain.Job, failedCell domain.Job, budget int) (int, error) {
	cancelled := 0
	for _, id := range state.Members {
		if cancelled >= budget {
			break
		}
		if err := ctx.Err(); err != nil {
			return cancelled, err
		}
		if id == failedCell.ID {
			continue
		}
		sibling := jobsByID[id]
		if sibling == nil || !jobCancellableActive(sibling.State) {
			continue
		}
		updated, err := s.cancelMatrixFailFastSiblingJob(ctx, *sibling, failedCell, state.GroupID)
		if err != nil {
			return cancelled, err
		}
		cp := updated
		jobsByID[id] = &cp
		cancelled++
	}
	return cancelled, nil
}

func classifyMatrixGroupMembers(members []string, jobsByID map[string]*domain.Job) ([]string, bool) {
	var terminalIDs []string
	allTerminal := true
	for _, id := range members {
		job := jobsByID[id]
		if job == nil || workflowConcurrencyJobTerminal(job.State) {
			terminalIDs = append(terminalIDs, id)
			continue
		}
		allTerminal = false
	}
	return terminalIDs, allTerminal
}

func (s *jobMatrixService) reconcileMatrixMaxParallelSlots(ctx context.Context, state redisstore.JobMatrixGroupState, terminalIDs []string) ([]string, error) {
	needsReconcile := len(terminalIDs) > 0 || (int64(len(state.Active)) < state.MaxParallel && len(state.Pending) > 0)
	if !needsReconcile {
		return nil, nil
	}
	promoted, err := s.svc.deps.Aux.ReconcileJobMatrixGroupSlots(ctx, state.GroupID, terminalIDs, false)
	if err != nil {
		return nil, translateError(err)
	}
	return promoted, nil
}

func (s *jobMatrixService) dispatchReadyMatrixActiveCells(ctx context.Context, state redisstore.JobMatrixGroupState, promoted []string, jobsByID map[string]*domain.Job, budget int) (int, error) {
	if budget <= 0 {
		return 0, nil
	}
	candidates := collectMatrixDispatchCandidates(state.Active, promoted)
	var policy domain.PlatformPolicy
	policyLoaded := false
	dispatched := 0
	for _, id := range candidates {
		if dispatched >= budget {
			break
		}
		if err := ctx.Err(); err != nil {
			return dispatched, err
		}
		job := jobsByID[id]
		if job == nil || job.State != domain.JobQueued {
			continue
		}
		ok, err := s.tryDispatchMatrixCell(ctx, *job, &policy, &policyLoaded)
		if err != nil {
			return dispatched, err
		}
		if ok {
			dispatched++
		}
	}
	return dispatched, nil
}

func collectMatrixDispatchCandidates(active, promoted []string) []string {
	candidates := make([]string, 0, len(active)+len(promoted))
	seen := make(map[string]struct{}, len(active)+len(promoted))
	for _, list := range [][]string{active, promoted} {
		for _, id := range list {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				candidates = append(candidates, id)
			}
		}
	}
	return candidates
}

func (s *jobMatrixService) tryDispatchMatrixCell(ctx context.Context, job domain.Job, policy *domain.PlatformPolicy, policyLoaded *bool) (bool, error) {
	depsSatisfied, err := s.svc.jobDependenciesSatisfied(ctx, job)
	if err != nil || !depsSatisfied {
		return false, err
	}
	allowed, err := s.svc.workflowConcurrencyDispatchAllowed(ctx, job)
	if err != nil || !allowed {
		return false, err
	}
	if !*policyLoaded {
		loaded, err := s.svc.admissionPolicy(ctx)
		if err != nil {
			return false, err
		}
		*policy = loaded
		*policyLoaded = true
	}
	ok, shouldPrune, err := s.svc.dispatchWaitingDependentJob(ctx, job, *policy)
	if err != nil {
		return false, err
	}
	if shouldPrune && len(job.DependsOn) > 0 {
		if _, err := s.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
			return false, translateError(err)
		}
	}
	return ok, nil
}
