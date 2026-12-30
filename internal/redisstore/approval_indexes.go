package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ApprovalActiveIndexKey returns the same-slot sorted set
// "{tenant:ctl-approval}:idx:active:<sha256>" tracking unconsumed pending and
// approved approval IDs for one exact (action, resource_id).
func ApprovalActiveIndexKey(action domain.ApprovalAction, resourceID string) (string, error) {
	if !action.Valid() {
		return "", fmt.Errorf("%w: invalid approval action %q", ErrKey, action)
	}
	if resourceID == "" {
		return "", fmt.Errorf("%w: empty resource_id for approval active index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindApproval))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("approval-active\x00" + string(action) + "\x00" + resourceID))
	return base + ":idx:active:" + hex.EncodeToString(sum[:]), nil
}

// ApprovalActiveNoopIndexKey returns the sentinel key passed when an approval
// has no active secondary index entry.
func ApprovalActiveNoopIndexKey() string {
	return "{tenant:ctl-approval}:idx:active:none"
}

// ApprovalConsumedIndexKey returns the same-slot hash
// "{tenant:ctl-approval}:idx:consumed" mapping consumption tokens to approval IDs.
func ApprovalConsumedIndexKey() string {
	return "{tenant:ctl-approval}:idx:consumed"
}

// ApprovalSecondaryIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time approval secondary index startup backfill.
func ApprovalSecondaryIndexBackfillCompleteKey() string {
	return "{tenant:ctl-approval}:idx-backfill-complete"
}

type approvalIndexSpec struct {
	activeKey     string
	isActiveFlag  string
	consumedToken string
}

func approvalIndexSpecFromApproval(a domain.Approval) (approvalIndexSpec, error) {
	activeKey := ApprovalActiveNoopIndexKey()
	if a.Action.Valid() && a.ResourceID != "" {
		var err error
		activeKey, err = ApprovalActiveIndexKey(a.Action, a.ResourceID)
		if err != nil {
			return approvalIndexSpec{}, err
		}
	}
	consumedToken := ""
	if a.Consumption != nil && a.Consumption.Token != "" && a.Status == domain.ApprovalApproved {
		consumedToken = a.Consumption.Token
	}
	isActiveFlag := "0"
	if a.Consumption == nil && (a.Status == domain.ApprovalPending || a.Status == domain.ApprovalApproved) {
		isActiveFlag = "1"
	}
	return approvalIndexSpec{
		activeKey:     activeKey,
		isActiveFlag:  isActiveFlag,
		consumedToken: consumedToken,
	}, nil
}

func approvalIndexSpecFromPayload(payload json.RawMessage) (approvalIndexSpec, error) {
	var a domain.Approval
	if err := json.Unmarshal(payload, &a); err != nil {
		return approvalIndexSpec{}, fmt.Errorf("%w: decode approval secondary index payload: %w", ErrBadInput, err)
	}
	return approvalIndexSpecFromApproval(a)
}

func (s *approvalIndexStore) approvalExistingActiveKey(ctx context.Context, entKey string) (string, error) {
	payload, _, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return "", err
	}
	spec, err := approvalIndexSpecFromPayload(payload)
	if err != nil {
		return ApprovalActiveNoopIndexKey(), nil //nolint:nilerr // fallback to no-op index key for invalid payload
	}
	return spec.activeKey, nil
}

func (s *approvalIndexStore) createApprovalDoc(ctx context.Context, entKey, idxKey, lifeKey, id string, payload json.RawMessage) error {
	spec, err := approvalIndexSpecFromPayload(payload)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlApprovalCreateLifecycle,
		[]string{entKey, idxKey, lifeKey, spec.activeKey, ApprovalConsumedIndexKey()},
		[]any{s.store.nowMs(), id, string(payload), spec.isActiveFlag, spec.consumedToken},
		s.store.writePin)
	return translateControl(err)
}

func (s *approvalIndexStore) saveApprovalDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64, payload json.RawMessage) (int64, error) {
	newSpec, err := approvalIndexSpecFromPayload(payload)
	if err != nil {
		return 0, err
	}
	oldActiveKey, err := s.store.approvalExistingActiveKey(ctx, entKey)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlApprovalSave,
		[]string{entKey, idxKey, oldActiveKey, newSpec.activeKey, ApprovalConsumedIndexKey()},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), newSpec.isActiveFlag, newSpec.consumedToken},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *approvalIndexStore) removeApprovalDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64) error {
	activeKey, err := s.store.approvalExistingActiveKey(ctx, entKey)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlApprovalRemove,
		[]string{entKey, idxKey, activeKey, ApprovalConsumedIndexKey()},
		[]any{id, ifMatch},
		s.store.writePin)
	return translateControl(err)
}

func (s *approvalIndexStore) saveApprovalDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	payload json.RawMessage,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) (int64, error) {
	newSpec, err := approvalIndexSpecFromPayload(payload)
	if err != nil {
		return 0, err
	}
	oldActiveKey, err := s.store.approvalExistingActiveKey(ctx, entKey)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlApprovalSaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, oldActiveKey, newSpec.activeKey, ApprovalConsumedIndexKey()},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, newSpec.isActiveFlag, newSpec.consumedToken},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *approvalIndexStore) removeApprovalDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) error {
	activeKey, err := s.store.approvalExistingActiveKey(ctx, entKey)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlApprovalRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, activeKey, ApprovalConsumedIndexKey()},
		[]any{id, ifMatch, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	return translateControl(err)
}

// LookupConsumedApprovalID resolves a deterministic approval consumption token
// to its consumed approval ID from {tenant:ctl-approval}:idx:consumed in O(1).
func (s *approvalIndexStore) LookupConsumedApprovalID(ctx context.Context, token string) (string, bool, error) {
	if token == "" {
		return "", false, fmt.Errorf("%w: empty approval consumption token", ErrBadInput)
	}
	key := ApprovalConsumedIndexKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return "", false, err
	}
	id, err := c.HGet(ctx, key, token).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("redisstore: lookup consumed approval token: %w", err)
	}
	if id == "" {
		return "", false, nil
	}
	return id, true, nil
}

// ListActiveApprovalIDs returns up to limit unconsumed pending or approved
// approval IDs for (action, resourceID) ordered lexicographically after cursor.
func (s *approvalIndexStore) ListActiveApprovalIDs(ctx context.Context, action domain.ApprovalAction, resourceID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := ApprovalActiveIndexKey(action, resourceID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneActiveApprovalIDs atomically removes stale approval IDs from
// {tenant:ctl-approval}:idx:active:<sha256>, skipping any approval whose live
// record is still an unconsumed pending or approved entry for (action, resourceID).
func (s *approvalIndexStore) PruneActiveApprovalIDs(ctx context.Context, action domain.ApprovalAction, resourceID string, approvalIDs ...string) error {
	if len(approvalIDs) == 0 {
		return nil
	}
	idxKey, err := ApprovalActiveIndexKey(action, resourceID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	for start := 0; start < len(approvalIDs); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(approvalIDs))
		chunk := approvalIDs[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, 2+len(chunk))
		keys = append(keys, idxKey)
		args = append(args, string(action), resourceID)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(domain.KindApproval, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := s.store.pin.Run(ctx, ControlApprovalActiveIndexPrune, keys, args, s.store.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

// LoadApprovalsBatch loads payload and revision for every approval ID in ids
// using same-slot pipelined HMGet commands, preserving positional order.
// Missing hashes are returned with Found=false instead of aborting the batch.
func (s *approvalIndexStore) LoadApprovalsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindApproval, ids)
}
