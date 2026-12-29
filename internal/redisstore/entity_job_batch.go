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
	keys, items, err := buildJobBatchAdmissionInputs(entries)
	if err != nil {
		return err
	}
	itemsJSON, err := json.Marshal(items)
	if err != nil {
		return fmt.Errorf("%w: encode batch items: %v", ErrBadInput, err)
	}
	_, err = s.pin.Run(ctx, ControlJobBatchAdmission, keys, []any{s.nowMs(), tenantID, maxQueued, maxActive, string(itemsJSON)}, s.writePin)
	return translateControl(err)
}

func buildJobBatchAdmissionInputs(entries []JobBatchAdmissionEntry) ([]string, []jobBatchScriptItem, error) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, 4+len(entries)*8)
	keys = append(keys, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(), JobDepsWaitingIndexKey())

	depIndexByUpstream := make(map[string]int)
	var depKeys []string
	var lineageKeys []string
	items := make([]jobBatchScriptItem, 0, len(entries))
	seenIDs := make(map[string]struct{}, len(entries))

	for _, entry := range entries {
		id, itemKeys, err := jobBatchEntryKeys(entry.Payload, seenIDs)
		if err != nil {
			return nil, nil, err
		}
		keys = append(keys, itemKeys...)
		itemDepKeys, err := resolveJobBatchDepKeys(id, entry.UpstreamJobIDs, depIndexByUpstream, &depKeys, &lineageKeys)
		if err != nil {
			return nil, nil, err
		}
		items = append(items, jobBatchScriptItem{
			ID:      id,
			Payload: string(entry.Payload),
			DepKeys: itemDepKeys,
		})
	}
	keys = append(keys, depKeys...)
	keys = append(keys, lineageKeys...)
	return keys, items, nil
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
