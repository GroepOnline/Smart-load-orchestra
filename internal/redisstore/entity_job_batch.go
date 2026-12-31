package redisstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobBatchAdmissionEntry describes one queued Job and its resolved upstream
// dependency IDs for atomic single-slot batch admission.
type JobBatchAdmissionEntry struct {
	Payload        json.RawMessage
	UpstreamJobIDs []string
}

type jobBatchScriptItem struct {
	ID      string `json:"id"`
	Payload string `json:"payload"`
	DepKeys []int  `json:"dep_keys,omitempty"`
}

// CreateJobBatchAdmission atomically admits a batch of queued Jobs under
// tenant quota counters, persisting all entities, secondary indexes, and
// reverse dependency edges in a single {tenant:ctl-job} slot transition.
func (s *EntityStore) CreateJobBatchAdmission(ctx context.Context, tenantID string, maxQueued, maxActive int64, entries []JobBatchAdmissionEntry) error {
	if tenantID == "" || maxQueued < 0 || maxActive < 0 || len(entries) == 0 || len(entries) > 64 {
		return ErrBadInput
	}
	keys, items, matrixGroups, err := buildJobBatchAdmissionInputs(entries)
	if err != nil {
		return err
	}
	itemsJSON, err := json.Marshal(items)
	if err != nil {
		return fmt.Errorf("%w: encode batch items: %w", ErrBadInput, err)
	}
	args := []any{s.nowMs(), tenantID, maxQueued, maxActive, string(itemsJSON)}
	if len(matrixGroups) > 0 {
		matrixJSON, err := json.Marshal(matrixGroups)
		if err != nil {
			return fmt.Errorf("%w: encode batch matrix groups: %w", ErrBadInput, err)
		}
		args = append(args, string(matrixJSON))
	}
	_, err = s.pin.Run(ctx, ControlJobBatchAdmission, keys, args, s.writePin)
	return translateControl(err)
}

func buildJobBatchAdmissionInputs(entries []JobBatchAdmissionEntry) ([]string, []jobBatchScriptItem, []jobBatchMatrixScriptGroup, error) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, nil, nil, err
	}
	keys := make([]string, 0, 4+len(entries)*8)
	keys = append(keys, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(), JobDepsWaitingIndexKey())

	depIndexByUpstream := make(map[string]int)
	var depKeys []string
	var lineageKeys []string
	items := make([]jobBatchScriptItem, 0, len(entries))
	seenIDs := make(map[string]struct{}, len(entries))
	matrixGroups, matrixKeys, err := collectJobBatchMatrixGroups(entries)
	if err != nil {
		return nil, nil, nil, err
	}

	for _, entry := range entries {
		id, itemKeys, err := jobBatchEntryKeys(entry.Payload, seenIDs)
		if err != nil {
			return nil, nil, nil, err
		}
		keys = append(keys, itemKeys...)
		itemDepKeys, err := resolveJobBatchDepKeys(id, entry.UpstreamJobIDs, depIndexByUpstream, &depKeys, &lineageKeys)
		if err != nil {
			return nil, nil, nil, err
		}
		items = append(items, jobBatchScriptItem{
			ID:      id,
			Payload: string(entry.Payload),
			DepKeys: itemDepKeys,
		})
	}
	keys = append(keys, depKeys...)
	keys = append(keys, lineageKeys...)
	if len(matrixGroups) > 0 {
		keys = append(keys, JobMatrixActiveIndexKey())
		keys = append(keys, matrixKeys...)
	}
	return keys, items, matrixGroups, nil
}

func collectJobBatchMatrixGroups(entries []JobBatchAdmissionEntry) ([]jobBatchMatrixScriptGroup, []string, error) {
	var order []string
	byID := make(map[string]*jobBatchMatrixScriptGroup)
	for _, entry := range entries {
		if err := recordJobBatchMatrixEntry(entry, byID, &order); err != nil {
			return nil, nil, err
		}
	}
	if len(order) == 0 {
		return nil, nil, nil
	}
	groups := make([]jobBatchMatrixScriptGroup, 0, len(order))
	groupKeys := make([]string, 0, len(order))
	for _, gid := range order {
		key, err := JobMatrixGroupKey(gid)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		grp := byID[gid]
		if grp.MaxParallel > 0 {
			limit := min(int(grp.MaxParallel), len(grp.Members))
			grp.Active = append([]string{}, grp.Members[:limit]...)
			grp.Pending = append([]string{}, grp.Members[limit:]...)
		}
		groups = append(groups, *grp)
		groupKeys = append(groupKeys, key)
	}
	return groups, groupKeys, nil
}

func recordJobBatchMatrixEntry(entry JobBatchAdmissionEntry, byID map[string]*jobBatchMatrixScriptGroup, order *[]string) error {
	var job domain.Job
	if err := json.Unmarshal(entry.Payload, &job); err != nil {
		return fmt.Errorf("%w: decode batch job matrix metadata: %w", ErrBadInput, err)
	}
	if job.MatrixGroupID == nil || *job.MatrixGroupID == "" {
		return nil
	}
	gid := *job.MatrixGroupID
	failFast := 0
	if job.FailFast != nil && *job.FailFast {
		failFast = 1
	}
	var maxParallel int64
	if job.MaxParallel != nil {
		if *job.MaxParallel < 1 || *job.MaxParallel > 64 {
			return fmt.Errorf("%w: invalid matrix max_parallel %d", ErrBadInput, *job.MaxParallel)
		}
		maxParallel = *job.MaxParallel
	}
	grp, exists := byID[gid]
	if !exists {
		grp = &jobBatchMatrixScriptGroup{
			GroupID:     gid,
			FailFast:    failFast,
			MaxParallel: maxParallel,
			Active:      []string{},
			Pending:     []string{},
		}
		byID[gid] = grp
		*order = append(*order, gid)
	} else if grp.FailFast != failFast || grp.MaxParallel != maxParallel {
		return fmt.Errorf("%w: inconsistent matrix strategy metadata for group %q", ErrBadInput, gid)
	}
	grp.Members = append(grp.Members, job.ID)
	return nil
}

func jobBatchEntryKeys(payload json.RawMessage, seenIDs map[string]struct{}) (string, []string, error) {
	id, err := extractPayloadID(payload)
	if err != nil {
		return "", nil, err
	}
	if _, dup := seenIDs[id]; dup {
		return "", nil, ErrBadInput
	}
	seenIDs[id] = struct{}{}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return "", nil, err
	}
	lifeKey, err := EntityLifecycleKey(domain.KindJob, id)
	if err != nil {
		return "", nil, err
	}
	secKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return "", nil, err
	}
	return id, []string{entKey, lifeKey, secKeys.prKey, secKeys.dedupeKey, secKeys.stateKey, secKeys.tenantKey, secKeys.repoKey, secKeys.poolKey}, nil
}

func resolveJobBatchDepKeys(id string, upstreamIDs []string, depIndexByUpstream map[string]int, depKeys, lineageKeys *[]string) ([]int, error) {
	if len(upstreamIDs) > domain.MaxJobDependencies {
		return nil, fmt.Errorf("%w: too many upstream dependencies (%d)", ErrBadInput, len(upstreamIDs))
	}
	var itemDepKeys []int
	seenUp := make(map[string]struct{}, len(upstreamIDs))
	for _, upID := range upstreamIDs {
		if upID == "" || upID == id {
			return nil, fmt.Errorf("%w: invalid upstream dependency %q", ErrBadInput, upID)
		}
		if _, dup := seenUp[upID]; dup {
			return nil, fmt.Errorf("%w: duplicate upstream dependency %q", ErrBadInput, upID)
		}
		seenUp[upID] = struct{}{}
		dkIdx, ok := depIndexByUpstream[upID]
		if !ok {
			downKey, err := JobDepsDownstreamKey(upID)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
			}
			lineageKey, err := JobDepsLineageKey(upID)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
			}
			*depKeys = append(*depKeys, downKey)
			*lineageKeys = append(*lineageKeys, lineageKey)
			dkIdx = len(*depKeys)
			depIndexByUpstream[upID] = dkIdx
		}
		itemDepKeys = append(itemDepKeys, dkIdx)
	}
	return itemDepKeys, nil
}
