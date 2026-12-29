package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const poolIndexBatchLimit = 256

// Post-commit pool projections are kept as named methods so the inline
// recovery path and maintenance journal replay apply the exact same side effect.
func (s *Service) syncSystemProjection(ctx context.Context, prevPoolID string, sys domain.System) error {
	if err := translateError(s.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision)); err != nil {
		return err
	}
	return translateError(s.deps.Aux.SyncSystemPoolIndex(ctx, sys.ID, prevPoolID, sys.PoolID))
}

func (s *Service) syncDeletedSystemProjection(ctx context.Context, sys domain.System) error {
	sys.Status = domain.SystemDecommissioned
	if err := translateError(s.deps.Aux.SyncPoolSystem(ctx, sys, sys.Revision)); err != nil {
		return err
	}
	return translateError(s.deps.Aux.SyncSystemPoolIndex(ctx, sys.ID, sys.PoolID, ""))
}

func (s *Service) recordRuleVersionProjection(ctx context.Context, r domain.Rule) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return translateError(s.deps.Aux.RecordRuleVersion(ctx, r.ID, r.Revision, raw))
}

func (s *Service) syncRulePoolProjection(ctx context.Context, id, prevPoolID, nextPoolID string) error {
	return translateError(s.deps.Aux.SyncRulePoolIndex(ctx, id, prevPoolID, nextPoolID))
}

func (s *Service) recordRuleProjection(ctx context.Context, prevPoolID string, r domain.Rule) error {
	if err := s.recordRuleVersionProjection(ctx, r); err != nil {
		return err
	}
	return s.syncRulePoolProjection(ctx, r.ID, prevPoolID, r.PoolID)
}

func (s *Service) syncDeletedRuleProjection(ctx context.Context, prev domain.Rule) error {
	return s.syncRulePoolProjection(ctx, prev.ID, prev.PoolID, "")
}

func (s *Service) replayRulePutJournal(ctx context.Context, journal entityMutationJournal, current bool) error {
	var next domain.Rule
	if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
		return fmt.Errorf("control: decode journaled rule %q: %w", journal.EntityID, err)
	}
	if err := s.recordRuleVersionProjection(ctx, next); err != nil {
		return err
	}
	if !current {
		return nil
	}
	return s.syncRulePoolProjection(ctx, next.ID, bundleExistingPoolID(journal.PreviousPayload), next.PoolID)
}

func (s *Service) replayRuleDeleteJournal(ctx context.Context, journal entityMutationJournal) error {
	var prev domain.Rule
	if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
		return fmt.Errorf("control: decode journaled deleted rule %q: %w", journal.EntityID, err)
	}
	return s.syncDeletedRuleProjection(ctx, prev)
}

func bundleExistingPoolID(existing json.RawMessage) string {
	if len(existing) == 0 {
		return ""
	}
	var rec struct {
		PoolID string `json:"pool_id"`
	}
	if json.Unmarshal(existing, &rec) != nil {
		return ""
	}
	return rec.PoolID
}

func (s *Service) syncBundleItemProjections(ctx context.Context, it validatedBundleItem, prevPoolID, prevTenantID string, entityRev int64) error {
	if it.poolSys != nil {
		if err := s.deps.Aux.SyncPoolSystem(ctx, *it.poolSys, entityRev); err != nil {
			return translateError(err)
		}
		if err := s.deps.Aux.SyncSystemPoolIndex(ctx, it.poolSys.ID, prevPoolID, it.poolSys.PoolID); err != nil {
			return translateError(err)
		}
	}
	if it.rule != nil {
		if err := s.deps.Aux.SyncRulePoolIndex(ctx, it.rule.ID, prevPoolID, it.rule.PoolID); err != nil {
			return translateError(err)
		}
	}
	if it.budget != nil {
		if err := s.deps.Aux.SyncBudgetLimit(ctx, it.budget.ID, it.budget.Limit, entityRev); err != nil {
			return translateError(err)
		}
	}
	if it.tenantQuota != nil {
		if err := s.deps.Aux.SyncTenantQuotaTenantIndex(ctx, it.tenantQuota.ID, prevTenantID, it.tenantQuota.TenantID); err != nil {
			return translateError(err)
		}
	}
	return nil
}

func (s *Service) collectPoolSystems(ctx context.Context, poolID string) ([]ilb.SystemInput, error) {
	return s.collectPoolSystemsWithPrune(ctx, poolID, true)
}

func (s *Service) collectPoolSystemsWithPrune(ctx context.Context, poolID string, pruneStale bool) ([]ilb.SystemInput, error) {
	batchSize := max(s.cfg.MaxPageLimit, poolIndexBatchLimit)
	var out []ilb.SystemInput
	var staleIDs []string
	cursor := ""
	seenCursors := map[string]bool{"": true}
	for {
		ids, nextCursor, err := s.deps.Aux.ListSystemPoolIDs(ctx, poolID, cursor, batchSize)
		if err != nil {
			return nil, translateError(err)
		}
		batchSystems, batchStale, err := s.loadPoolSystemsBatch(ctx, poolID, ids)
		if err != nil {
			return nil, err
		}
		out = append(out, batchSystems...)
		staleIDs = append(staleIDs, batchStale...)
		if nextCursor == "" {
			break
		}
		if seenCursors[nextCursor] {
			return nil, conflict(ErrCodeStateConflict, "system pool index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
	if pruneStale && len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// schedule input, so a transient prune failure must not fail dispatch.
		_ = s.deps.Aux.PruneSystemPoolIDs(ctx, poolID, staleIDs...)
	}
	return out, nil
}

func (s *Service) loadPoolSystemsBatch(ctx context.Context, poolID string, ids []string) ([]ilb.SystemInput, []string, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}
	loaded, err := s.deps.Aux.LoadSystemsBatch(ctx, ids)
	if err != nil {
		return nil, nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, fmt.Errorf("control: unexpected batch system load count %d for %d ids", len(loaded), len(ids))
	}
	validSystems := make([]domain.System, 0, len(loaded))
	validIDs := make([]string, 0, len(loaded))
	var stale []string
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var sys domain.System
		if err := json.Unmarshal(entry.Payload, &sys); err != nil {
			return nil, nil, fmt.Errorf("control: decode system %q: %w", id, err)
		}
		if sys.PoolID != poolID {
			stale = append(stale, id)
			continue
		}
		validSystems = append(validSystems, sys)
		validIDs = append(validIDs, sys.ID)
	}
	if len(validSystems) == 0 {
		return nil, stale, nil
	}
	telemetry, err := s.deps.Aux.LoadPoolSystemsTelemetryBatch(ctx, poolID, validIDs, s.nowUTC().UnixMilli())
	if err != nil {
		return nil, nil, translateError(err)
	}
	if len(telemetry) != len(validSystems) {
		return nil, nil, fmt.Errorf("control: unexpected batch system telemetry count %d for %d systems", len(telemetry), len(validSystems))
	}
	out := make([]ilb.SystemInput, len(validSystems))
	for i, sys := range validSystems {
		out[i] = toILBSystemWithTelemetry(sys, telemetry[i])
	}
	return out, stale, nil
}

func (s *Service) matchRuleForPool(ctx context.Context, poolID string) (ilb.RuleInput, error) {
	return s.matchRuleForPoolWithPrune(ctx, poolID, true)
}

func (s *Service) matchRuleForPoolWithPrune(ctx context.Context, poolID string, pruneStale bool) (ilb.RuleInput, error) {
	var order RuleOrder
	if raw, _, err := s.deps.Aux.LoadRuleOrder(ctx); err == nil {
		if err := json.Unmarshal(raw, &order); err != nil {
			return ilb.RuleInput{}, fmt.Errorf("control: decode rule order: %w", err)
		}
	} else if !errors.Is(err, redisstore.ErrNotFound) {
		return ilb.RuleInput{}, translateError(err)
	}
	poolRuleIDs, err := s.listAllPoolRuleIDs(ctx, poolID)
	if err != nil {
		return ilb.RuleInput{}, err
	}
	if len(poolRuleIDs) == 0 {
		return ilb.RuleInput{}, nil
	}
	ordered, fallback := partitionPoolRuleCandidates(order.RuleIDs, poolRuleIDs)
	matched, found, staleIDs, err := s.findFirstValidPoolRule(ctx, poolID, ordered)
	if err != nil {
		return ilb.RuleInput{}, err
	}
	if !found {
		var fallbackStale []string
		matched, found, fallbackStale, err = s.findFirstValidPoolRule(ctx, poolID, fallback)
		if err != nil {
			return ilb.RuleInput{}, err
		}
		staleIDs = append(staleIDs, fallbackStale...)
	}
	if pruneStale && len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already skipped, so a
		// transient prune failure must not fail rule matching.
		_ = s.deps.Aux.PruneRulePoolIDs(ctx, poolID, staleIDs...)
	}
	if !found {
		return ilb.RuleInput{}, nil
	}
	return matched, nil
}

func (s *Service) listAllPoolRuleIDs(ctx context.Context, poolID string) ([]string, error) {
	batchSize := max(s.cfg.MaxPageLimit, poolIndexBatchLimit)
	var all []string
	cursor := ""
	seenCursors := map[string]bool{"": true}
	for {
		ids, nextCursor, err := s.deps.Aux.ListRulePoolIDs(ctx, poolID, cursor, batchSize)
		if err != nil {
			return nil, translateError(err)
		}
		all = append(all, ids...)
		if nextCursor == "" {
			return all, nil
		}
		if seenCursors[nextCursor] {
			return nil, conflict(ErrCodeStateConflict, "rule pool index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
}

func partitionPoolRuleCandidates(orderRuleIDs, poolRuleIDs []string) (ordered, fallback []string) {
	poolSet := make(map[string]struct{}, len(poolRuleIDs))
	for _, id := range poolRuleIDs {
		poolSet[id] = struct{}{}
	}
	seenOrdered := make(map[string]struct{}, len(poolRuleIDs))
	for _, rid := range orderRuleIDs {
		if _, inPool := poolSet[rid]; !inPool {
			continue
		}
		if _, dup := seenOrdered[rid]; dup {
			continue
		}
		ordered = append(ordered, rid)
		seenOrdered[rid] = struct{}{}
	}
	for _, id := range poolRuleIDs {
		if _, inOrdered := seenOrdered[id]; !inOrdered {
			fallback = append(fallback, id)
		}
	}
	return ordered, fallback
}

func (s *Service) findFirstValidPoolRule(ctx context.Context, poolID string, candidateIDs []string) (ilb.RuleInput, bool, []string, error) {
	var stale []string
	for start := 0; start < len(candidateIDs); start += poolIndexBatchLimit {
		end := min(start+poolIndexBatchLimit, len(candidateIDs))
		chunk := candidateIDs[start:end]
		loaded, err := s.deps.Aux.LoadRulesBatch(ctx, chunk)
		if err != nil {
			return ilb.RuleInput{}, false, stale, translateError(err)
		}
		if len(loaded) != len(chunk) {
			return ilb.RuleInput{}, false, stale, fmt.Errorf("control: unexpected batch rule load count %d for %d ids", len(loaded), len(chunk))
		}
		var matched ilb.RuleInput
		found := false
		for i, entry := range loaded {
			id := chunk[i]
			if !entry.Found {
				stale = append(stale, id)
				continue
			}
			var r domain.Rule
			if err := json.Unmarshal(entry.Payload, &r); err != nil {
				if !found {
					return ilb.RuleInput{}, false, stale, fmt.Errorf("control: decode rule %q: %w", id, err)
				}
				continue
			}
			if r.PoolID != poolID {
				stale = append(stale, id)
				continue
			}
			if !found {
				matched = toILBRule(r)
				found = true
			}
		}
		if found {
			return matched, true, stale, nil
		}
	}
	return ilb.RuleInput{}, false, stale, nil
}
