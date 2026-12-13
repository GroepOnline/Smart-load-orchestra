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

// workflowConcurrencyReconcilable reports whether one queued job may be
// promoted and dispatched by the reconciler. A job admitted before exact
// repository ids carries name-keyed occupancy the id-keyed key cannot address;
// skipping it per job keeps one legacy entry from aborting the whole pass and
// starving every other group.
func (s *Service) workflowConcurrencyReconcilable(ctx context.Context, job domain.Job) (bool, error) {
	evidence := jobConcurrencyEvidence(job.Impact)
	if job.State != domain.JobQueued || evidence == nil || job.Impact == nil || job.Impact.RepositoryID <= 0 {
		return false, nil
	}
	return s.workflowConcurrencyCutoverClear(ctx, job)
}

// workflowConcurrencyCutoverClear reports whether an id-keyed dispatch may run
// for this job during the rename of the occupancy key from the mutable
// repository name to the exact repository id. A pre-identity name-keyed holder
// still admitted by the previous release is invisible to the id-keyed key, so
// only that holder's own group waits; once it is terminal or missing the group
// dispatches again without any operator step.
func (s *Service) workflowConcurrencyCutoverClear(ctx context.Context, job domain.Job) (bool, error) {
	if job.Impact == nil || job.Impact.Repo == "" {
		return true, nil
	}
	evidence := jobConcurrencyEvidence(job.Impact)
	if evidence == nil {
		return true, nil
	}
	legacy, err := s.deps.Aux.LoadLegacyJobConcurrencyState(ctx, job.Impact.Repo, evidence.Group)
	if err != nil {
		return false, translateError(err)
	}
	if legacy.Holder == "" {
		return true, nil
	}
	holder, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, legacy.Holder)
	if errors.Is(err, redisstore.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return !workflowConcurrencyNonterminal(holder.State), nil
}
func workflowConcurrencyKey(repositoryID int64, group string) string {
	return strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
}

func workflowConcurrencyNonterminal(state domain.JobState) bool {
	return state == domain.JobQueued || state == domain.JobDispatching || state == domain.JobRunning || state == domain.JobReconciling
}

func (s *Service) loadWorkflowConcurrencyJob(ctx context.Context, id, tenantID string) (domain.Job, error) {
	job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.Job{}, workflowConcurrencyStateConflict("workflow concurrency occupant is missing")
		}
		return domain.Job{}, err
	}
	if job.TenantID != tenantID || !workflowConcurrencyNonterminal(job.State) {
		return domain.Job{}, workflowConcurrencyStateConflict("workflow concurrency occupant is no longer non-terminal")
	}
	return job, nil
}

// prepareWorkflowConcurrencySuperseded expands impact-dedupe supersession with
// the occupancy mutations required by GitHub workflow-concurrency semantics.
// The read is only input preparation: the Lua admission script revalidates all
// revisions and occupancy in the same atomic write.
func (s *Service) prepareWorkflowConcurrencySuperseded(ctx context.Context, job domain.Job, dedupeSuperseded []domain.Job) ([]domain.Job, error) {
	evidence := jobConcurrencyEvidence(job.Impact)
	if evidence == nil {
		return dedupeSuperseded, nil
	}
	state, err := s.deps.Aux.LoadJobConcurrencyState(ctx, job.Impact.RepositoryID, evidence.Group)
	if err != nil {
		return nil, translateError(err)
	}
	out := append([]domain.Job{}, dedupeSuperseded...)
	seen := make(map[string]struct{}, len(out)+len(state.Pending)+1)
	for _, existing := range out {
		seen[existing.ID] = struct{}{}
	}
	for _, entry := range state.Pending {
		var err error
		out, err = s.appendWorkflowConcurrencyOccupant(ctx, out, seen, entry.ID, job)
		if err != nil {
			return nil, err
		}
	}
	if state.Holder != "" && evidence.CancelInProgress {
		var err error
		out, err = s.appendWorkflowConcurrencyOccupant(ctx, out, seen, state.Holder, job)
		if err != nil {
			return nil, err
		}
	}
	if state.Holder != "" && !evidence.CancelInProgress {
		if _, collides := seen[state.Holder]; collides {
			return nil, workflowConcurrencyStateConflict("queued dedupe supersession would cancel the active workflow concurrency holder")
		}
	}
	return out, nil
}

func (s *Service) appendWorkflowConcurrencyOccupant(ctx context.Context, out []domain.Job, seen map[string]struct{}, id string, admitted domain.Job) ([]domain.Job, error) {
	if id == "" || id == admitted.ID {
		return nil, workflowConcurrencyStateConflict("workflow concurrency occupancy points at the admitted job")
	}
	if _, ok := seen[id]; ok {
		return out, nil
	}
	existing, err := s.loadWorkflowConcurrencyJob(ctx, id, admitted.TenantID)
	if err != nil {
		return nil, err
	}
	seen[id] = struct{}{}
	return append(out, existing), nil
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
func (s *Service) workflowConcurrencyDispatchAllowed(ctx context.Context, job domain.Job) (bool, error) {
	evidence := jobConcurrencyEvidence(job.Impact)
	if evidence == nil {
		return true, nil
	}
	clear, err := s.workflowConcurrencyCutoverClear(ctx, job)
	if err != nil || !clear {
		return false, err
	}
	state, err := s.deps.Aux.LoadJobConcurrencyState(ctx, job.Impact.RepositoryID, evidence.Group)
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

func (s *Service) activateCancellationAfterDispatch(ctx context.Context, jobID string) error {
	job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, jobID)
	if err != nil {
		return err
	}
	if job.State != domain.JobCancelled {
		return nil
	}
	if s.deps.Attempts == nil {
		return fmt.Errorf("control: cancellation activation after dispatch requires an attempt store")
	}
	_, err = s.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.deps.AttemptPin)
	return translateError(err)
}

func (s *Service) recoverWorkflowAdmissionDecision(ctx context.Context, job domain.Job) (*impactDedupeDecision, error) {
	if job.Impact == nil {
		return nil, nil
	}
	traceID := impactAdmissionTraceID(job.ID)
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindDecisionTrace, traceID)
	if err != nil {
		if !errors.Is(err, redisstore.ErrNotFound) {
			return nil, translateError(err)
		}
		decision := newImpactDedupeDecision(job, s.nowUTC(), domain.DedupeNone)
		if decision != nil {
			decision.reason = "recovered_without_admission_trace"
		}
		if err := s.persistImpactAdmissionTrace(ctx, job, decision); err != nil {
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

func (s *Service) workflowConcurrencyHolderForReconcile(ctx context.Context, repositoryID int64, group string) (string, error) {
	state, err := s.deps.Aux.LoadJobConcurrencyState(ctx, repositoryID, group)
	if err != nil {
		return "", translateError(err)
	}
	if state.Holder != "" {
		return state.Holder, nil
	}
	holderID, err := s.deps.Aux.PromoteJobConcurrency(ctx, repositoryID, group)
	if err != nil {
		return "", translateError(err)
	}
	return holderID, nil
}

func validateWorkflowConcurrencyHolderState(job domain.Job, current redisstore.JobConcurrencyState) (bool, error) {
	if job.State == domain.JobSucceeded || job.State == domain.JobFailed || job.State == domain.JobCancelled {
		return false, workflowConcurrencyStateConflict("workflow concurrency holder is terminal")
	}
	if job.State != domain.JobQueued || current.Holder != job.ID {
		return false, nil
	}
	for _, entry := range current.Pending {
		if entry.ID == job.ID {
			return false, workflowConcurrencyStateConflict("workflow concurrency holder is also pending")
		}
	}
	return true, nil
}

func (s *Service) reconcileWorkflowConcurrencyGroup(ctx context.Context, repositoryID int64, group string) (bool, error) {
	holderID, err := s.workflowConcurrencyHolderForReconcile(ctx, repositoryID, group)
	if err != nil {
		return false, err
	}
	if holderID == "" {
		return false, nil
	}
	job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, holderID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return false, workflowConcurrencyStateConflict("workflow concurrency holder is missing")
		}
		return false, err
	}
	current, err := s.deps.Aux.LoadJobConcurrencyState(ctx, repositoryID, group)
	if err != nil {
		return false, translateError(err)
	}
	ready, err := validateWorkflowConcurrencyHolderState(job, current)
	if err != nil || !ready {
		return false, err
	}
	decision, err := s.recoverWorkflowAdmissionDecision(ctx, job)
	if err != nil {
		return false, err
	}
	policy, err := s.admissionPolicy(ctx)
	if err != nil {
		return false, err
	}
	dispatched, err := s.dispatchAcceptedJobNewly(ctx, job, policy, decision)
	if err != nil {
		return false, err
	}
	return dispatched, nil
}

// ReconcileWorkflowConcurrency scans queued impact jobs and dispatches the
// current FIFO holder of each workflow-concurrency group. The bound limits new
// dispatches, not group discovery or idempotent recovery: resetting a group scan
// cursor every pass, or counting deterministic recovery as new work, would
// permanently starve groups after the first page. Deterministic dispatch
// evidence makes repeated passes convergent after crashes or competing terminal
// mutations.
func (s *Service) ReconcileWorkflowConcurrency(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, badRequest("workflow concurrency reconciliation limit must be positive", nil)
	}
	seenGroups := map[string]struct{}{}
	dispatched := 0
	cursor := ""
	for dispatched < limit {
		page, err := listEntities[domain.Job](ctx, s, domain.KindJob, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return dispatched, err
		}
		for _, job := range page.Items {
			if dispatched >= limit {
				break
			}
			reconcilable, err := s.workflowConcurrencyReconcilable(ctx, job)
			if err != nil {
				return dispatched, err
			}
			if !reconcilable {
				continue
			}
			group := jobConcurrencyEvidence(job.Impact).Group
			key := workflowConcurrencyKey(job.Impact.RepositoryID, group)
			if _, seen := seenGroups[key]; seen {
				continue
			}
			seenGroups[key] = struct{}{}
			ok, err := s.reconcileWorkflowConcurrencyGroup(ctx, job.Impact.RepositoryID, group)
			if err != nil {
				return dispatched, err
			}
			if ok {
				dispatched++
			}
		}
		if page.NextCursor == "" {
			return dispatched, nil
		}
		cursor = page.NextCursor
	}
	return dispatched, nil
}
