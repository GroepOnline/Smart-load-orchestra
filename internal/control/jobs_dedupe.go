package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func retryConcurrencyAdmission(err error, attempt, maxAttempts int) bool {
	return retryableWorkflowConcurrencyAdmission(err) && attempt+1 < maxAttempts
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

func (s *Service) loadJobDedupePage(ctx context.Context, selfID string, ids []string) ([]string, []redisstore.LoadedEntity, error) {
	candidateIDs, err := prepareJobDedupeBatchIDs(selfID, ids)
	if err != nil {
		return nil, nil, err
	}
	loaded, err := s.loadJobDedupeBatch(ctx, candidateIDs)
	if err != nil {
		return nil, nil, err
	}
	return candidateIDs, loaded, nil
}

func (s *Service) loadJobDedupeBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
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
