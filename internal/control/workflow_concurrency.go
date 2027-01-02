package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func workflowConcurrencyStateConflict(detail string) error {
	return conflict(ErrCodeStateConflict, detail, redisstore.ErrConcurrencyConflict)
}

func (s *jobGraphService) workflowConcurrencyIdentityActivated(ctx context.Context) (bool, error) {
	activated, err := s.svc.deps.Aux.JobConcurrencyIdentityActivated(ctx)
	if err != nil {
		return false, translateError(err)
	}
	return activated, nil
}

func workflowConcurrencyKey(repositoryID int64, group string) string {
	return strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
}

func workflowConcurrencyNonterminal(state domain.JobState) bool {
	return state == domain.JobQueued || state == domain.JobAwaitingApproval || state == domain.JobDispatching || state == domain.JobRunning || state == domain.JobReconciling || state == domain.JobRetryWait
}

func collectWorkflowConcurrencyOccupantID(toLoad []string, seen map[string]struct{}, id string, admitted domain.Job) ([]string, error) {
	if id == "" || id == admitted.ID {
		return nil, workflowConcurrencyStateConflict("workflow concurrency occupancy points at the admitted job")
	}
	if _, ok := seen[id]; ok {
		return toLoad, nil
	}
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return nil, badRequest(err.Error(), err)
	}
	seen[id] = struct{}{}
	return append(toLoad, id), nil
}

func (s *jobGraphService) loadWorkflowConcurrencyOccupants(ctx context.Context, out []domain.Job, ids []string, tenantID string) ([]domain.Job, error) {
	if len(ids) == 0 {
		return out, nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(ids))
	}
	for i, entry := range loaded {
		if !entry.Found {
			return nil, workflowConcurrencyStateConflict("workflow concurrency occupant is missing")
		}
		out = append(out, domain.Job{})
		existing := &out[len(out)-1]
		if err := json.Unmarshal(entry.Payload, existing); err != nil {
			return nil, fmt.Errorf("control: decode %s %q: %w", domain.KindJob, ids[i], err)
		}
		if existing.TenantID != tenantID || !workflowConcurrencyNonterminal(existing.State) {
			return nil, workflowConcurrencyStateConflict("workflow concurrency occupant is no longer non-terminal")
		}
	}
	return out, nil
}

// prepareWorkflowConcurrencySuperseded expands impact-dedupe supersession with
// the occupancy mutations required by GitHub workflow-concurrency semantics;
// the Lua admission script revalidates all revisions atomically.
func (s *jobGraphService) prepareWorkflowConcurrencySuperseded(ctx context.Context, job domain.Job, dedupeSuperseded []domain.Job) ([]domain.Job, error) {
	evidence := jobConcurrencyEvidence(job.Impact)
	if evidence == nil {
		return dedupeSuperseded, nil
	}
	state, err := s.svc.deps.Aux.LoadJobConcurrencyState(ctx, job.Impact.RepositoryID, evidence.Group)
	if err != nil {
		return nil, translateError(err)
	}
	seen := make(map[string]struct{}, len(dedupeSuperseded)+len(state.Pending)+1)
	for _, existing := range dedupeSuperseded {
		seen[existing.ID] = struct{}{}
	}
	toLoad := make([]string, 0, len(state.Pending)+1)
	for _, entry := range state.Pending {
		if toLoad, err = collectWorkflowConcurrencyOccupantID(toLoad, seen, entry.ID, job); err != nil {
			return nil, err
		}
	}
	if state.Holder != "" && evidence.CancelInProgress {
		if toLoad, err = collectWorkflowConcurrencyOccupantID(toLoad, seen, state.Holder, job); err != nil {
			return nil, err
		}
	}
	var out []domain.Job
	if total := len(dedupeSuperseded) + len(toLoad); total > 0 {
		out = append(make([]domain.Job, 0, total), dedupeSuperseded...)
	}
	if out, err = s.svc.loadWorkflowConcurrencyOccupants(ctx, out, toLoad, job.TenantID); err != nil {
		return nil, err
	}
	if state.Holder != "" && !evidence.CancelInProgress {
		if _, collides := seen[state.Holder]; collides {
			return nil, workflowConcurrencyStateConflict("queued dedupe supersession would cancel the active workflow concurrency holder")
		}
	}
	return out, nil
}

func retryableWorkflowConcurrencyAdmission(err error) bool {
	return errors.Is(err, redisstore.ErrConcurrencyConflict) || errors.Is(err, redisstore.ErrRevisionMismatch)
}

func markWorkflowConcurrencySuperseded(decision *impactDedupeDecision, jobs []domain.Job) {
	if decision == nil || len(jobs) == 0 {
		return
	}
	decision.markSuperseded(jobs)
	for _, job := range jobs {
		if job.State != domain.JobQueued {
			decision.reason = "superseded_concurrency_occupants"
			return
		}
	}
}

// workflowConcurrencyDispatchAllowed reads the post-admission occupancy state.
// A pending job stays queued until the reconciliation worker promotes and
// dispatches it; the atomic store mutation remains the authority for ordering.
// Until the exact-identity cutover is activated nothing id-keyed is dispatched:
// a pre-identity name-keyed holder is invisible here, so dispatching during the
// cutover would run two jobs of the same repository/group at once.
func (s *jobGraphService) workflowConcurrencyDispatchAllowed(ctx context.Context, job domain.Job) (bool, error) {
	evidence := jobConcurrencyEvidence(job.Impact)
	if evidence == nil {
		return true, nil
	}
	activated, err := s.svc.workflowConcurrencyIdentityActivated(ctx)
	if err != nil || !activated {
		return false, err
	}
	state, err := s.svc.deps.Aux.LoadJobConcurrencyState(ctx, job.Impact.RepositoryID, evidence.Group)
	if err != nil {
		return false, translateError(err)
	}
	if state.Holder == job.ID {
		return true, nil
	}
	for _, entry := range state.Pending {
		if entry.ID == job.ID {
			return false, nil
		}
	}
	return false, workflowConcurrencyStateConflict("workflow concurrency occupancy does not contain the admitted job")
}

func (s *jobGraphService) activateCancellationAfterDispatch(ctx context.Context, jobID, attemptID string) error {
	job, _, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, jobID)
	if err != nil {
		return err
	}
	if job.State != domain.JobCancelled {
		return nil
	}
	if s.svc.deps.Attempts == nil {
		return fmt.Errorf("control: cancellation activation after dispatch requires an attempt store")
	}
	if attemptID == "" {
		attemptID = s.svc.cancellationAttemptID(ctx, job.ID)
	}
	_, err = s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, attemptID, job.ID, s.svc.deps.AttemptPin)
	return translateError(err)
}

func (s *jobGraphService) recoverWorkflowAdmissionDecision(ctx context.Context, job domain.Job) (*impactDedupeDecision, error) {
	if job.Impact == nil {
		return nil, nil
	}
	traceID := impactAdmissionTraceID(job.ID)
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindDecisionTrace, traceID)
	if err != nil {
		if !errors.Is(err, redisstore.ErrNotFound) {
			return nil, translateError(err)
		}
		decision := newImpactDedupeDecision(job, s.svc.nowUTC(), domain.DedupeNone)
		if decision != nil {
			decision.reason = "recovered_without_admission_trace"
		}
		if err := s.svc.persistImpactAdmissionTrace(ctx, job, decision); err != nil {
			return nil, err
		}
		return decision, nil
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(raw, &trace); err != nil {
		return nil, fmt.Errorf("control: decode workflow admission trace %q: %w", traceID, err)
	}
	if trace.ID != traceID || trace.JobID != job.ID || trace.Impact == nil {
		return nil, conflict(ErrCodeStateConflict, "workflow admission trace does not match the queued job", nil)
	}
	decision := &impactDedupeDecision{
		identitySHA256:   trace.Impact.IdentitySHA256,
		scanFresh:        trace.Impact.ScanFresh,
		unknownChanges:   job.Impact.UnknownChanges,
		reuseDecision:    trace.Impact.ReuseDecision,
		reusedJobID:      trace.Impact.ReusedJobID,
		supersededJobIDs: append([]string{}, trace.Impact.SupersededJobIDs...),
		reason:           trace.Impact.Reason,
	}
	return decision, nil
}

func (s *jobGraphService) workflowConcurrencyHolderForReconcile(ctx context.Context, repositoryID int64, group string) (string, error) {
	state, err := s.svc.deps.Aux.LoadJobConcurrencyState(ctx, repositoryID, group)
	if err != nil {
		return "", translateError(err)
	}
	if state.Holder != "" {
		return state.Holder, nil
	}
	holderID, err := s.svc.deps.Aux.PromoteJobConcurrency(ctx, repositoryID, group)
	if err != nil {
		return "", translateError(err)
	}
	return holderID, nil
}

func workflowConcurrencyJobTerminal(state domain.JobState) bool {
	return state == domain.JobSucceeded || state == domain.JobFailed || state == domain.JobCancelled
}

func validateWorkflowConcurrencyHolderState(job domain.Job, current redisstore.JobConcurrencyState) (ready, stale bool, err error) {
	if workflowConcurrencyJobTerminal(job.State) {
		return false, true, nil
	}
	for _, entry := range current.Pending {
		if entry.ID == job.ID {
			return false, false, workflowConcurrencyStateConflict("workflow concurrency holder is also pending")
		}
	}
	if job.State != domain.JobQueued || current.Holder != job.ID {
		return false, false, nil
	}
	return true, false, nil
}

func workflowConcurrencyIdleActiveHolder(job domain.Job, current redisstore.JobConcurrencyState) (string, bool) {
	if len(current.Pending) != 0 {
		return "", false
	}
	if current.Holder == "" {
		return "", true
	}
	if current.Holder == job.ID && job.State != domain.JobQueued {
		return job.ID, true
	}
	return "", false
}

func (s *jobGraphService) pruneIdleWorkflowConcurrencyGroup(ctx context.Context, repositoryID int64, group, activeHolderID string) error {
	if err := s.svc.deps.Aux.PruneIdleJobConcurrencyGroup(ctx, repositoryID, group, activeHolderID); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *jobGraphService) loadWorkflowConcurrencyHolderJob(ctx context.Context, holderID string) (domain.Job, bool, error) {
	job, _, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, holderID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) || controlErrorCode(err) == ErrCodeNotFound {
			return domain.Job{}, false, nil
		}
		return domain.Job{}, false, err
	}
	return job, true, nil
}

func (s *jobGraphService) releaseStaleWorkflowConcurrencyHolder(ctx context.Context, repositoryID int64, group, holderID string) (string, error) {
	nextHolder, err := s.svc.deps.Aux.ReleaseStaleJobConcurrencyHolder(ctx, repositoryID, group, holderID)
	if err != nil {
		return "", translateError(err)
	}
	return nextHolder, nil
}

func (s *jobGraphService) dispatchWorkflowConcurrencyHolder(ctx context.Context, job domain.Job) (bool, error) {
	decision, err := s.svc.recoverWorkflowAdmissionDecision(ctx, job)
	if err != nil {
		return false, err
	}
	policy, err := s.svc.admissionPolicy(ctx)
	if err != nil {
		return false, err
	}
	return s.svc.dispatchAcceptedJobNewly(ctx, job, policy, decision)
}

func (s *jobGraphService) reconcileWorkflowConcurrencyHolder(ctx context.Context, repositoryID int64, group, holderID string) (nextHolder string, dispatched, done bool, err error) {
	job, exists, err := s.svc.loadWorkflowConcurrencyHolderJob(ctx, holderID)
	if err != nil {
		return "", false, true, err
	}
	if !exists {
		promoted, err := s.svc.releaseStaleWorkflowConcurrencyHolder(ctx, repositoryID, group, holderID)
		return promoted, false, promoted == "", err
	}
	current, err := s.svc.deps.Aux.LoadJobConcurrencyState(ctx, repositoryID, group)
	if err != nil {
		return "", false, true, translateError(err)
	}
	ready, stale, err := validateWorkflowConcurrencyHolderState(job, current)
	if err != nil {
		return "", false, true, err
	}
	if stale {
		promoted, err := s.svc.releaseStaleWorkflowConcurrencyHolder(ctx, repositoryID, group, holderID)
		return promoted, false, promoted == "", err
	}
	if !ready {
		if activeHolderID, idle := workflowConcurrencyIdleActiveHolder(job, current); idle {
			return "", false, true, s.svc.pruneIdleWorkflowConcurrencyGroup(ctx, repositoryID, group, activeHolderID)
		}
		return "", false, true, nil
	}
	depsSatisfied, err := s.svc.jobDependenciesSatisfied(ctx, job)
	if err != nil || !depsSatisfied {
		return "", false, true, err
	}
	matrixAllowed, err := s.svc.matrixMaxParallelDispatchAllowed(ctx, job)
	if err != nil || !matrixAllowed {
		return "", false, true, err
	}
	ok, err := s.svc.dispatchWorkflowConcurrencyHolder(ctx, job)
	return "", ok, true, err
}

func (s *jobGraphService) reconcileWorkflowConcurrencyGroup(ctx context.Context, repositoryID int64, group string) (bool, error) {
	activated, err := s.svc.workflowConcurrencyIdentityActivated(ctx)
	if err != nil || !activated {
		return false, err
	}
	holderID, err := s.svc.workflowConcurrencyHolderForReconcile(ctx, repositoryID, group)
	if err != nil {
		return false, err
	}
	if holderID == "" {
		return false, s.svc.pruneIdleWorkflowConcurrencyGroup(ctx, repositoryID, group, "")
	}
	for holderID != "" {
		nextHolder, dispatched, done, err := s.svc.reconcileWorkflowConcurrencyHolder(ctx, repositoryID, group, holderID)
		if err != nil || done {
			return dispatched, err
		}
		if nextHolder == holderID {
			return false, workflowConcurrencyStateConflict("workflow concurrency stale holder repair made no progress")
		}
		holderID = nextHolder
	}
	return false, nil
}

// ReconcileWorkflowConcurrency scans indexed workflow-concurrency groups with
// queued or unpromoted jobs and dispatches the current FIFO holder of each
// group. The bound limits new dispatches, not group discovery or idempotent
// recovery: resetting a group scan cursor every pass, or counting deterministic
// recovery as new work, would permanently starve groups after the first page.
// Deterministic dispatch evidence makes repeated passes convergent after
// crashes or competing terminal mutations.
func (s *jobGraphService) ReconcileWorkflowConcurrency(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("workflow concurrency reconciliation limit must be positive", nil)
	}
	seenGroups := map[string]struct{}{}
	dispatched := 0
	var groupErrors []error
	cursor := ""
	for dispatched < limit {
		refs, nextCursor, err := s.svc.deps.Aux.ScanQueuedJobConcurrencyGroups(ctx, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return dispatched, errors.Join(append(groupErrors, translateError(err))...)
		}
		for _, ref := range refs {
			if dispatched >= limit {
				break
			}
			key := workflowConcurrencyKey(ref.RepositoryID, ref.Group)
			if _, seen := seenGroups[key]; seen {
				continue
			}
			seenGroups[key] = struct{}{}
			ok, err := s.svc.reconcileWorkflowConcurrencyGroup(ctx, ref.RepositoryID, ref.Group)
			if err != nil {
				groupErrors = append(groupErrors, fmt.Errorf("control: reconcile workflow concurrency group %d/%q: %w", ref.RepositoryID, ref.Group, err))
				if ctx.Err() != nil {
					return dispatched, errors.Join(groupErrors...)
				}
				continue
			}
			if ok {
				dispatched++
			}
		}
		if nextCursor == "" {
			return dispatched, errors.Join(groupErrors...)
		}
		cursor = nextCursor
	}
	return dispatched, errors.Join(groupErrors...)
}
