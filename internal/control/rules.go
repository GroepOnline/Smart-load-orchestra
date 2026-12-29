package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListRules lists Rule records with cursor pagination.
func (s *ruleService) ListRules(ctx context.Context, cursor string, limit int) (ListPage[domain.Rule], error) {
	return listEntities[domain.Rule](ctx, s.svc, domain.KindRule, cursor, limit)
}

// CreateRule creates a Rule, records its initial revision snapshot, and updates
// its pool secondary index.
func (s *ruleService) CreateRule(ctx context.Context, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return createEntity(ctx, s.svc, domain.KindRule, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Rule) error {
			return s.svc.recordRuleProjection(ctx, "", created)
		})
}

// GetRule loads a Rule by ID.
func (s *ruleService) GetRule(ctx context.Context, id string) (domain.Rule, int64, error) {
	return getEntity[domain.Rule](ctx, s.svc, domain.KindRule, id)
}

// PutRule updates a Rule with If-Match CAS, records an immutable version
// snapshot, and updates its pool secondary index.
func (s *ruleService) PutRule(ctx context.Context, id string, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return putEntity(ctx, s.svc, domain.KindRule, id, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.Rule) error {
			return s.svc.recordRuleProjection(ctx, prev.PoolID, next)
		})
}

// DeleteRule deletes a Rule with If-Match CAS and removes its pool secondary index entry.
func (s *ruleService) DeleteRule(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s.svc, domain.KindRule, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.Rule
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.svc.syncDeletedRuleProjection(ctx, prev)
	})
}

// PutRuleOrder updates the ordered rule evaluation list with If-Match CAS.
func (s *ruleService) PutRuleOrder(ctx context.Context, opts MutateOptions, order RuleOrder) (RuleOrder, int64, error) {
	var zero RuleOrder
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.validateRuleOrderIDs(ctx, order.RuleIDs); err != nil {
		return zero, 0, err
	}
	_, curRev, err := s.svc.deps.Aux.LoadRuleOrder(ctx)
	if err != nil {
		if !errors.Is(err, redisstore.ErrNotFound) {
			return zero, 0, translateError(err)
		}
		return zero, 0, notFound("rule order not initialized", err)
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("rule order revision %d != %d", curRev, pre.revision), nil)
	}
	if opts.DryRun {
		return order, curRev + 1, nil
	}
	raw, err := json.Marshal(order)
	if err != nil {
		return zero, 0, err
	}
	newRev, err := s.svc.deps.Aux.SaveRuleOrder(ctx, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.svc.emitEvent(ctx, "rules.reordered", "rule-order", nil, nil, map[string]any{"revision": newRev, "count": len(order.RuleIDs)}); err != nil {
		return zero, 0, err
	}
	return order, newRev, nil
}

func (s *ruleService) validateRuleOrderIDs(ctx context.Context, ids []string) error {
	if ids == nil {
		return unprocessable(ErrCodeUnprocessable, "rule_ids must be present", nil)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if err := domain.ValidateEntityID(domain.KindRule, id); err != nil {
			return unprocessable(ErrCodeUnprocessable, err.Error(), err)
		}
		if _, dup := seen[id]; dup {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate rule_id %q", id), nil)
		}
		seen[id] = struct{}{}
	}
	if len(ids) == 0 {
		return nil
	}
	loaded, err := s.svc.deps.Aux.LoadRulesBatch(ctx, ids)
	if err != nil {
		return translateError(err)
	}
	if len(loaded) != len(ids) {
		return fmt.Errorf("control: unexpected batch rule load count %d for %d ids", len(loaded), len(ids))
	}
	for i, entry := range loaded {
		if !entry.Found {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown rule_id %q", ids[i]), redisstore.ErrNotFound)
		}
	}
	return nil
}

// ListRuleVersions returns historical revisions of ruleID with cursor pagination.
func (s *ruleService) ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) (ListPage[domain.Rule], error) {
	var zero ListPage[domain.Rule]
	if err := domain.ValidateEntityID(domain.KindRule, ruleID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	n, err := s.svc.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	raws, next, err := s.svc.deps.Aux.ListRuleVersions(ctx, ruleID, cursor, n)
	if err != nil {
		return zero, translateError(err)
	}
	if len(raws) == 0 && cursor == "" {
		if _, _, loadErr := s.svc.deps.Entities.Load(ctx, domain.KindRule, ruleID); loadErr != nil {
			return zero, translateError(loadErr)
		}
	}
	items := make([]domain.Rule, 0, len(raws))
	for _, raw := range raws {
		var r domain.Rule
		if err := json.Unmarshal(raw, &r); err != nil {
			return zero, fmt.Errorf("control: decode rule version: %w", err)
		}
		items = append(items, r)
	}
	return ListPage[domain.Rule]{Items: items, NextCursor: next}, nil
}

// RollbackRule restores targetRevision of ruleID as a new monotonic revision.
func (s *ruleService) RollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64) (domain.Rule, int64, error) {
	var zero domain.Rule
	if err := domain.ValidateEntityID(domain.KindRule, ruleID); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	if targetRevision < 1 {
		return zero, 0, badRequest("target revision must be >= 1", nil)
	}
	pre, preRev, err := getEntity[domain.Rule](ctx, s.svc, domain.KindRule, ruleID)
	if err != nil {
		return zero, 0, err
	}
	sagaToken := ruleRollbackSagaToken(ruleID, preRev, s.svc.nowUTC())
	res, err := runIdempotent(ctx, s.svc, opts, "rule:rollback", ruleID, map[string]int64{"revision": targetRevision}, sagaToken, "",
		func(ctx context.Context, token string, recovering bool) (idemOutcome[domain.Rule], error) {
			return s.svc.executeRollbackRule(ctx, opts, ruleID, targetRevision, pre, token, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func ruleRollbackSagaToken(ruleID string, preRev int64, now time.Time) string {
	return ruleID + "#rev:" + strconv.FormatInt(preRev, 10) + "#at:" + strconv.FormatInt(now.UTC().UnixNano(), 10)
}

func parseRuleRollbackSagaToken(ruleID, token string) (int64, time.Time, error) {
	parts := strings.Split(token, "#")
	if len(parts) != 3 || parts[0] != ruleID || !strings.HasPrefix(parts[1], "rev:") || !strings.HasPrefix(parts[2], "at:") {
		return 0, time.Time{}, fmt.Errorf("control: malformed rule rollback recovery token")
	}
	preRev, err := strconv.ParseInt(strings.TrimPrefix(parts[1], "rev:"), 10, 64)
	if err != nil || preRev < 1 {
		return 0, time.Time{}, fmt.Errorf("control: malformed rule rollback recovery revision")
	}
	unixNano, err := strconv.ParseInt(strings.TrimPrefix(parts[2], "at:"), 10, 64)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("control: malformed rule rollback recovery timestamp")
	}
	return preRev, time.Unix(0, unixNano).UTC(), nil
}

func (s *ruleService) executeRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64, pre domain.Rule, token string, recovering bool) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	preRev, updatedAt, err := parseRuleRollbackSagaToken(ruleID, token)
	if err != nil {
		return out, err
	}
	cur, curRev, err := getEntity[domain.Rule](ctx, s.svc, domain.KindRule, ruleID)
	if err != nil {
		return out, err
	}
	target, err := s.svc.buildRollbackTarget(ctx, ruleID, targetRevision, preRev, updatedAt, pre.CreatedAt)
	if err != nil {
		return out, err
	}
	if recovering && curRev == preRev+1 {
		return s.svc.recoverRollbackRule(ctx, opts, ruleID, targetRevision, preRev, cur, curRev, target)
	}
	if curRev != preRev {
		return out, conflict(ErrCodeStateConflict, fmt.Sprintf("rule %q revision changed during rollback: expected %d, got %d", ruleID, preRev, curRev), nil)
	}
	if opts.DryRun {
		return idemOutcome[domain.Rule]{Value: target, Revision: target.Revision, Status: 200}, nil
	}
	return s.svc.persistRollbackRule(ctx, opts, ruleID, targetRevision, cur.PoolID, target, preRev)
}

func (s *ruleService) buildRollbackTarget(ctx context.Context, ruleID string, targetRevision, preRev int64, updatedAt, createdAt time.Time) (domain.Rule, error) {
	snapRaw, err := s.svc.deps.Aux.GetRuleVersion(ctx, ruleID, targetRevision)
	if err != nil {
		return domain.Rule{}, translateError(err)
	}
	var target domain.Rule
	if err := json.Unmarshal(snapRaw, &target); err != nil {
		return domain.Rule{}, fmt.Errorf("control: decode rule snapshot: %w", err)
	}
	target.ID = ruleID
	target.SchemaVersion = domain.SchemaV1
	target.Revision = preRev + 1
	target.CreatedAt = createdAt
	target.UpdatedAt = updatedAt
	return target, nil
}

func (s *ruleService) recoverRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision, preRev int64, cur domain.Rule, curRev int64, target domain.Rule) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	if !reflect.DeepEqual(cur, target) {
		return out, conflict(ErrCodeStateConflict, fmt.Sprintf("rule %q revision %d does not match rollback recovery payload", ruleID, curRev), nil)
	}
	prevPoolID := ""
	if snapRaw, err := s.svc.deps.Aux.GetRuleVersion(ctx, ruleID, preRev); err == nil {
		var prevRule domain.Rule
		if json.Unmarshal(snapRaw, &prevRule) == nil {
			prevPoolID = prevRule.PoolID
		}
	}
	if err := s.svc.completeRollbackProjection(ctx, opts, ruleID, targetRevision, curRev, prevPoolID, target); err != nil {
		return out, err
	}
	return idemOutcome[domain.Rule]{Value: cur, Revision: curRev, Status: 200}, nil
}

func (s *ruleService) persistRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64, prevPoolID string, target domain.Rule, preRev int64) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	raw, err := json.Marshal(target)
	if err != nil {
		return out, err
	}
	newRev, err := s.svc.deps.Entities.Save(ctx, domain.KindRule, raw, preRev)
	if err != nil {
		return out, translateError(err)
	}
	if err := s.svc.completeRollbackProjection(ctx, opts, ruleID, targetRevision, newRev, prevPoolID, target); err != nil {
		return out, err
	}
	return idemOutcome[domain.Rule]{Value: target, Revision: newRev, Status: 200}, nil
}

func (s *ruleService) completeRollbackProjection(ctx context.Context, opts MutateOptions, ruleID string, targetRevision, rev int64, prevPoolID string, target domain.Rule) error {
	raw, err := json.Marshal(target)
	if err != nil {
		return err
	}
	if err := s.svc.deps.Aux.RecordRuleVersion(ctx, ruleID, rev, raw); err != nil {
		return translateError(err)
	}
	if err := s.svc.syncRulePoolProjection(ctx, ruleID, prevPoolID, target.PoolID); err != nil {
		return err
	}
	return s.svc.emitEventWithID(ctx, sagaEventID(opts, "rule:rollback", ruleID), "rule.rolled_back", ruleID, nil, nil, map[string]any{"id": ruleID, "revision": rev, "from_revision": targetRevision})
}
