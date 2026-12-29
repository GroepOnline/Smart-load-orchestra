package redisstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobBatchAdmissionItem carries one validated queued Job JSON payload and its
// direct upstream dependency job IDs for atomic single-slot batch admission.
type JobBatchAdmissionItem struct {
	Payload        json.RawMessage
	UpstreamJobIDs []string
}

type jobBatchScriptItem struct {
	ID            string `json:"id"`
	Payload       string `json:"payload"`
	DepKeyIndices []int  `json:"dep_key_indices,omitempty"`
}

// CreateJobBatchAdmission atomically admits and persists all queued jobs in
// items under tenantID's maxQueued quota and registers their reverse dependency
// edges in one single-slot Valkey transition. If any item fails validation,
// already exists, hits a PR barrier, or exceeds maxQueued, zero jobs are stored.
func (s *EntityStore) CreateJobBatchAdmission(ctx context.Context, tenantID string, maxQueued int64, items []JobBatchAdmissionItem) error {
	if tenantID == "" || maxQueued < 0 || len(items) == 0 {
		return ErrBadInput
	}
	keys, scriptItems, err := buildJobBatchAdmissionInputs(items)
	if err != nil {
		return err
	}
	itemsJSON, err := json.Marshal(scriptItems)
	if err != nil {
		return fmt.Errorf("%w: encode job batch items: %v", ErrBadInput, err)
	}
	_, err = s.pin.Run(ctx, ControlJobBatchAdmissionCreate,
		keys,
		[]any{s.nowMs(), tenantID, maxQueued, string(itemsJSON)},
		s.writePin)
	return translateControl(err)
}

func buildJobBatchAdmissionInputs(items []JobBatchAdmissionItem) ([]string, []jobBatchScriptItem, error) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, nil, err
	}
	queuedStateKey, err := JobStateIndexKey(domain.JobQueued)
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, 5+len(items)*8)
	keys = append(keys, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(), JobDepsWaitingIndexKey(), queuedStateKey)

	depKeyPos := make(map[string]int)
	var depKeys []string
	scriptItems := make([]jobBatchScriptItem, len(items))
	depKeysStart := 6 + len(items)*8

	for i, item := range items {
		jobKeys, id, err := singleJobBatchKeys(item.Payload)
		if err != nil {
			return nil, nil, err
		}
		keys = append(keys, jobKeys...)
		depIndices, err := resolveBatchDepIndices(id, item.UpstreamJobIDs, depKeysStart, depKeyPos, &depKeys)
		if err != nil {
			return nil, nil, err
		}
		scriptItems[i] = jobBatchScriptItem{
			ID:            id,
			Payload:       string(item.Payload),
			DepKeyIndices: depIndices,
		}
	}
	keys = append(keys, depKeys...)
	return keys, scriptItems, nil
}

func singleJobBatchKeys(payload json.RawMessage) ([]string, string, error) {
	id, err := extractPayloadID(payload)
	if err != nil {
		return nil, "", err
	}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return nil, "", err
	}
	lifeKey, err := EntityLifecycleKey(domain.KindJob, id)
	if err != nil {
		return nil, "", err
	}
	idxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return nil, "", err
	}
	barrierKey, _, err := pullRequestAdmissionBarrierScriptKey(payload)
	if err != nil {
		return nil, "", err
	}
	return []string{entKey, lifeKey, idxKeys.prKey, idxKeys.dedupeKey, idxKeys.tenantKey, idxKeys.repoKey, idxKeys.poolKey, barrierKey}, id, nil
}

func resolveBatchDepIndices(jobID string, upstreamIDs []string, depKeysStart int, depKeyPos map[string]int, depKeys *[]string) ([]int, error) {
	if len(upstreamIDs) == 0 {
		return nil, nil
	}
	if len(upstreamIDs) > domain.MaxJobDependencies {
		return nil, fmt.Errorf("%w: too many upstream dependencies (%d)", ErrBadInput, len(upstreamIDs))
	}
	seen := make(map[string]struct{}, len(upstreamIDs))
	indices := make([]int, 0, len(upstreamIDs))
	for _, upID := range upstreamIDs {
		if upID == "" || upID == jobID {
			return nil, fmt.Errorf("%w: invalid upstream dependency %q", ErrBadInput, upID)
		}
		if _, dup := seen[upID]; dup {
			return nil, fmt.Errorf("%w: duplicate upstream dependency %q", ErrBadInput, upID)
		}
		seen[upID] = struct{}{}
		downKey, err := JobDepsDownstreamKey(upID)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		pos, ok := depKeyPos[downKey]
		if !ok {
			pos = depKeysStart + len(*depKeys)
			depKeyPos[downKey] = pos
			*depKeys = append(*depKeys, downKey)
		}
		indices = append(indices, pos)
	}
	return indices, nil
}
