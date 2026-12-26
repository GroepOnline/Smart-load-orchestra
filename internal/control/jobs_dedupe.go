package control

import (
	"context"
	"encoding/json"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *Service) applyJobDedupe(ctx context.Context, opts MutateOptions, job domain.Job, now time.Time, policy domain.DedupePolicy) (domain.Job, bool, []domain.Job, *impactDedupeDecision, error) {
	impactDecision := newImpactDedupeDecision(job, now, policy)
	existing, drop, superseded, err := s.scanJobDedupe(ctx, job, policy, impactDecision, !opts.DryRun)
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
		if err := s.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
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

func (s *Service) pruneStaleJobDedupe(ctx context.Context, lookup jobDedupeLookup, stale []string) {
	if len(stale) == 0 {
		return
	}
	// Best-effort cleanup: stale entries are skipped on subsequent reads, so a
	// transient prune failure must not reject a drop decision or valid admission.
	_ = s.deps.Aux.PruneJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, stale...)
}

func (s *Service) inspectJobDedupeCandidate(ctx context.Context, job domain.Job, lookup jobDedupeLookup, impactDecision *impactDedupeDecision, jobID string) (existing domain.Job, matched, isStale bool, err error) {
	if jobID == job.ID {
		return domain.Job{}, false, false, nil
	}
	existing, _, err = getEntity[domain.Job](ctx, s, domain.KindJob, jobID)
	if err != nil {
		if controlErrorCode(err) == ErrCodeNotFound {
			return domain.Job{}, false, true, nil
		}
		return domain.Job{}, false, false, err
	}
	if jobDedupeEntryStale(job, existing, lookup.impactSHA, lookup.isImpact) {
		return domain.Job{}, false, true, nil
	}
	if !jobDedupeCandidateMatches(job, existing, impactDecision) {
		return domain.Job{}, false, false, nil
	}
	return existing, true, false, nil
}

func (s *Service) finishJobDedupeScan(ctx context.Context, lookup jobDedupeLookup, allowPruning bool, dropped domain.Job, hasDrop bool, superseded []domain.Job, stale []string) (domain.Job, bool, []domain.Job) {
	if allowPruning {
		s.pruneStaleJobDedupe(ctx, lookup, stale)
	}
	if hasDrop {
		return dropped, true, nil
	}
	return domain.Job{}, false, superseded
}

func (s *Service) scanJobDedupe(ctx context.Context, job domain.Job, policy domain.DedupePolicy, impactDecision *impactDedupeDecision, allowPruning bool) (domain.Job, bool, []domain.Job, error) {
	lookup, ok := jobDedupeLookupFor(job, policy, impactDecision)
	if !ok {
		return domain.Job{}, false, nil, nil
	}
	var (
		dropped    domain.Job
		hasDrop    bool
		superseded []domain.Job
		stale      []string
	)
	cursor := ""
	for {
		ids, nextCursor, err := s.deps.Aux.ListJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return domain.Job{}, false, nil, translateError(err)
		}
		for _, jobID := range ids {
			existing, matched, isStale, err := s.inspectJobDedupeCandidate(ctx, job, lookup, impactDecision, jobID)
			if err != nil {
				return domain.Job{}, false, nil, err
			}
			if isStale {
				if allowPruning {
					stale = append(stale, jobID)
				}
				continue
			}
			if !matched {
				continue
			}
			if policy == domain.DedupeDropIfQueued {
				if !hasDrop {
					dropped = existing
					hasDrop = true
				}
				if !allowPruning {
					return dropped, true, nil, nil
				}
				continue
			}
			if policy == domain.DedupeSupersedeQueue {
				superseded = append(superseded, existing)
			}
		}
		if nextCursor == "" {
			matchedDrop, ok, supersededJobs := s.finishJobDedupeScan(ctx, lookup, allowPruning, dropped, hasDrop, superseded, stale)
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

func (s *Service) emitSupersededJobEvents(ctx context.Context, jobs []domain.Job) error {
	for _, existing := range jobs {
		if err := s.emitEvent(ctx, "job.superseded", existing.ID, nil, nil, map[string]any{"job_id": existing.ID}); err != nil {
			return err
		}
	}
	return nil
}
