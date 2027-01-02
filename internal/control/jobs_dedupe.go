package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func retryConcurrencyAdmission(err error, attempt, maxAttempts int) bool {
	return retryableWorkflowConcurrencyAdmission(err) && attempt+1 < maxAttempts
}

func (s *jobAdmissionService) applyJobDedupe(ctx context.Context, opts MutateOptions, job domain.Job, now time.Time, policy domain.DedupePolicy) (domain.Job, bool, []domain.Job, *impactDedupeDecision, error) {
	impactDecision := newImpactDedupeDecision(job, now, policy)
	existing, drop, superseded, err := s.svc.scanJobDedupe(ctx, job, policy, impactDecision, !opts.DryRun)
	if err != nil {
		return existing, drop, superseded, impactDecision, err
	}
	if !drop {
		if impactDecision != nil {
			impactDecision.markSuperseded(superseded)
		}
		return existing, false, superseded, impactDecision, nil
	}
	if impactDecision == nil {
		return existing, true, nil, nil, nil
	}
	impactDecision.markDrop(existing.ID)
	if !opts.DryRun {
		if err := s.svc.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
			return domain.Job{}, false, nil, impactDecision, err
		}
	}
	return existing, true, nil, impactDecision, nil
}

func jobDedupeCandidateMatches(job, existing domain.Job, impactDecision *impactDedupeDecision) bool {
	if existing.TenantID != job.TenantID || existing.State != domain.JobQueued || existing.ID == job.ID {
		return false
	}
	if impactDecision != nil {
		return impactDecision.matches(job, existing)
	}
	return existing.Impact == nil && existing.IdempotencyKey == job.IdempotencyKey
}

func jobDedupeEntryStale(job, existing domain.Job, impactSHA string, isImpact bool) bool {
	if existing.TenantID != job.TenantID || existing.State != domain.JobQueued {
		return true
	}
	if isImpact {
		if existing.Impact == nil {
			return true
		}
		return existing.ImpactIdentitySHA256() != impactSHA
	}
	return existing.Impact != nil || existing.IdempotencyKey != job.IdempotencyKey
}

type jobDedupeLookup struct {
	tenantID  string
	impactSHA string
	idemKey   string
	isImpact  bool
}

func jobDedupeLookupFor(job domain.Job, policy domain.DedupePolicy, impactDecision *impactDedupeDecision) (jobDedupeLookup, bool) {
	if policy == domain.DedupeNone {
		return jobDedupeLookup{}, false
	}
	if job.Impact != nil {
		if impactDecision == nil || !impactDecision.reusable() {
			return jobDedupeLookup{}, false
		}
		return jobDedupeLookup{
			tenantID:  job.TenantID,
			impactSHA: impactDecision.identitySHA256,
			isImpact:  true,
		}, true
	}
	return jobDedupeLookup{
		tenantID: job.TenantID,
		idemKey:  job.IdempotencyKey,
	}, true
}

func (s *jobAdmissionService) pruneStaleJobDedupe(ctx context.Context, lookup jobDedupeLookup, stale []string) {
	if len(stale) == 0 {
		return
	}
	// Best-effort cleanup: stale entries are skipped on subsequent reads, so a
	// transient prune failure must not reject a drop decision or valid admission.
	_ = s.svc.deps.Aux.PruneJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, stale...)
}

func prepareJobDedupeBatchIDs(selfID string, ids []string) ([]string, error) {
	candidates := make([]string, 0, len(ids))
	for _, jobID := range ids {
		if jobID == selfID {
			continue
		}
		if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
			return nil, badRequest(err.Error(), err)
		}
		candidates = append(candidates, jobID)
	}
	return candidates, nil
}

func (s *jobAdmissionService) loadJobDedupePage(ctx context.Context, selfID string, ids []string) ([]string, []redisstore.LoadedEntity, error) {
	candidateIDs, err := prepareJobDedupeBatchIDs(selfID, ids)
	if err != nil {
		return nil, nil, err
	}
	loaded, err := s.svc.loadJobDedupeBatch(ctx, candidateIDs)
	if err != nil {
		return nil, nil, err
	}
	return candidateIDs, loaded, nil
}

func (s *jobAdmissionService) loadJobDedupeBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(ids))
	}
	return loaded, nil
}

func classifyJobDedupeLoadedEntity(job domain.Job, lookup jobDedupeLookup, impactDecision *impactDedupeDecision, jobID string, entry redisstore.LoadedEntity) (existing domain.Job, matched, isStale bool, err error) {
	if !entry.Found {
		return domain.Job{}, false, true, nil
	}
	if err := json.Unmarshal(entry.Payload, &existing); err != nil {
		return domain.Job{}, false, false, fmt.Errorf("control: decode %s %q: %w", domain.KindJob, jobID, err)
	}
	if jobDedupeEntryStale(job, existing, lookup.impactSHA, lookup.isImpact) {
		return domain.Job{}, false, true, nil
	}
	if !jobDedupeCandidateMatches(job, existing, impactDecision) {
		return domain.Job{}, false, false, nil
	}
	return existing, true, false, nil
}

type jobDedupeScanState struct {
	dropped    domain.Job
	hasDrop    bool
	superseded []domain.Job
	stale      []string
}

// evaluateJobDedupePage classifies one batch-loaded dedupe page and reports whether dry-run drop can return immediately.
func evaluateJobDedupePage(state *jobDedupeScanState, job domain.Job, lookup jobDedupeLookup, policy domain.DedupePolicy, impactDecision *impactDedupeDecision, allowPruning bool, candidateIDs []string, loaded []redisstore.LoadedEntity) (bool, error) {
	if policy == domain.DedupeSupersedeQueue && state.superseded == nil && len(loaded) > 0 {
		state.superseded = make([]domain.Job, 0, len(loaded))
	}
	for i, entry := range loaded {
		existing, matched, isStale, err := classifyJobDedupeLoadedEntity(job, lookup, impactDecision, candidateIDs[i], entry)
		if err != nil {
			return false, err
		}
		if isStale {
			if allowPruning {
				state.stale = append(state.stale, candidateIDs[i])
			}
			continue
		}
		if !matched {
			continue
		}
		if policy == domain.DedupeDropIfQueued {
			if !state.hasDrop {
				state.dropped = existing
				state.hasDrop = true
			}
			if !allowPruning {
				return true, nil
			}
			continue
		}
		if policy == domain.DedupeSupersedeQueue {
			state.superseded = append(state.superseded, existing)
		}
	}
	return false, nil
}

func (s *jobAdmissionService) finishJobDedupeScan(ctx context.Context, lookup jobDedupeLookup, allowPruning bool, state jobDedupeScanState) (domain.Job, bool, []domain.Job) {
	if allowPruning {
		s.svc.pruneStaleJobDedupe(ctx, lookup, state.stale)
	}
	if state.hasDrop {
		return state.dropped, true, nil
	}
	return domain.Job{}, false, state.superseded
}

func (s *jobAdmissionService) scanJobDedupe(ctx context.Context, job domain.Job, policy domain.DedupePolicy, impactDecision *impactDedupeDecision, allowPruning bool) (domain.Job, bool, []domain.Job, error) {
	lookup, ok := jobDedupeLookupFor(job, policy, impactDecision)
	if !ok {
		return domain.Job{}, false, nil, nil
	}
	var state jobDedupeScanState
	cursor := ""
	for {
		ids, nextCursor, err := s.svc.deps.Aux.ListJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return domain.Job{}, false, nil, translateError(err)
		}
		candidateIDs, loaded, err := s.svc.loadJobDedupePage(ctx, job.ID, ids)
		if err != nil {
			return domain.Job{}, false, nil, err
		}
		immediateDrop, err := evaluateJobDedupePage(&state, job, lookup, policy, impactDecision, allowPruning, candidateIDs, loaded)
		if err != nil {
			return domain.Job{}, false, nil, err
		}
		if immediateDrop {
			return state.dropped, true, nil, nil
		}
		if state.hasDrop || nextCursor == "" {
			matchedDrop, ok, supersededJobs := s.svc.finishJobDedupeScan(ctx, lookup, allowPruning, state)
			return matchedDrop, ok, supersededJobs, nil
		}
		cursor = nextCursor
	}
}

func jobSupersedeMutations(jobs []domain.Job, now time.Time) ([]redisstore.JobSupersedeMutation, error) {
	mutations := make([]redisstore.JobSupersedeMutation, 0, len(jobs))
	for _, existing := range jobs {
		mutation, err := jobSupersedeMutation(existing, now)
		if err != nil {
			return nil, err
		}
		mutations = append(mutations, mutation)
	}
	return mutations, nil
}

func jobSupersedeMutation(existing domain.Job, now time.Time) (redisstore.JobSupersedeMutation, error) {
	if err := existing.Apply(domain.JobCancel); err != nil {
		return redisstore.JobSupersedeMutation{}, translateError(err)
	}
	ifMatch := existing.Revision
	existing.Revision = ifMatch + 1
	existing.UpdatedAt = now
	raw, err := json.Marshal(existing)
	if err != nil {
		return redisstore.JobSupersedeMutation{}, err
	}
	return redisstore.JobSupersedeMutation{
		ID:       existing.ID,
		IfMatch:  ifMatch,
		TenantID: existing.TenantID,
		Payload:  string(raw),
	}, nil
}

func (s *jobAdmissionService) emitSupersededJobEvents(ctx context.Context, jobs []domain.Job) error {
	for _, existing := range jobs {
		if err := s.svc.emitEvent(ctx, "job.superseded", existing.ID, nil, nil, map[string]any{"job_id": existing.ID}); err != nil {
			return err
		}
	}
	return nil
}
