package control

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// RollbackRule restores targetRevision of ruleID as a new monotonic revision.
func (s *Service) RollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64) (domain.Rule, int64, error) {
	var zero domain.Rule
	if err := domain.ValidateEntityID(domain.KindRule, ruleID); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	if targetRevision < 1 {
		return zero, 0, badRequest("target revision must be >= 1", nil)
	}
	pre, preRev, err := getEntity[domain.Rule](ctx, s, domain.KindRule, ruleID)
	if err != nil {
		return zero, 0, err
	}
	sagaToken := ruleRollbackSagaToken(ruleID, preRev, s.nowUTC())
	res, err := runIdempotent(ctx, s, opts, "rule:rollback", ruleID, map[string]int64{"revision": targetRevision}, sagaToken, "",
		func(ctx context.Context, token string, recovering bool) (idemOutcome[domain.Rule], error) {
			return s.executeRollbackRule(ctx, opts, ruleID, targetRevision, pre, token, recovering)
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

func (s *Service) executeRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64, pre domain.Rule, token string, recovering bool) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	preRev, updatedAt, err := parseRuleRollbackSagaToken(ruleID, token)
	if err != nil {
		return out, err
	}
	cur, curRev, err := getEntity[domain.Rule](ctx, s, domain.KindRule, ruleID)
	if err != nil {
		return out, err
	}
	target, err := s.buildRollbackTarget(ctx, ruleID, targetRevision, preRev, updatedAt, pre.CreatedAt)
	if err != nil {
		return out, err
	}
	if recovering && curRev == preRev+1 {
		return s.recoverRollbackRule(ctx, opts, ruleID, targetRevision, preRev, cur, curRev, target)
	}
	if curRev != preRev {
		return out, conflict(ErrCodeStateConflict, fmt.Sprintf("rule %q revision changed during rollback: expected %d, got %d", ruleID, preRev, curRev), nil)
	}
	if opts.DryRun {
		return idemOutcome[domain.Rule]{Value: target, Revision: target.Revision, Status: 200}, nil
	}
	return s.persistRollbackRule(ctx, opts, ruleID, targetRevision, cur.PoolID, target, preRev)
}

func (s *Service) buildRollbackTarget(ctx context.Context, ruleID string, targetRevision, preRev int64, updatedAt, createdAt time.Time) (domain.Rule, error) {
	snapRaw, err := s.deps.Aux.GetRuleVersion(ctx, ruleID, targetRevision)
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

func (s *Service) recoverRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision, preRev int64, cur domain.Rule, curRev int64, target domain.Rule) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	if !reflect.DeepEqual(cur, target) {
		return out, conflict(ErrCodeStateConflict, fmt.Sprintf("rule %q revision %d does not match rollback recovery payload", ruleID, curRev), nil)
	}
	prevPoolID := ""
	if snapRaw, err := s.deps.Aux.GetRuleVersion(ctx, ruleID, preRev); err == nil {
		var prevRule domain.Rule
		if json.Unmarshal(snapRaw, &prevRule) == nil {
			prevPoolID = prevRule.PoolID
		}
	}
	if err := s.completeRollbackProjection(ctx, opts, ruleID, targetRevision, curRev, prevPoolID, target); err != nil {
		return out, err
	}
	return idemOutcome[domain.Rule]{Value: cur, Revision: curRev, Status: 200}, nil
}

func (s *Service) persistRollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64, prevPoolID string, target domain.Rule, preRev int64) (idemOutcome[domain.Rule], error) {
	var out idemOutcome[domain.Rule]
	raw, err := json.Marshal(target)
	if err != nil {
		return out, err
	}
	newRev, err := s.deps.Entities.Save(ctx, domain.KindRule, raw, preRev)
	if err != nil {
		return out, translateError(err)
	}
	if err := s.completeRollbackProjection(ctx, opts, ruleID, targetRevision, newRev, prevPoolID, target); err != nil {
		return out, err
	}
	return idemOutcome[domain.Rule]{Value: target, Revision: newRev, Status: 200}, nil
}

func (s *Service) completeRollbackProjection(ctx context.Context, opts MutateOptions, ruleID string, targetRevision, rev int64, prevPoolID string, target domain.Rule) error {
	raw, err := json.Marshal(target)
	if err != nil {
		return err
	}
	if err := s.deps.Aux.RecordRuleVersion(ctx, ruleID, rev, raw); err != nil {
		return translateError(err)
	}
	if err := s.syncRulePoolProjection(ctx, ruleID, prevPoolID, target.PoolID); err != nil {
		return err
	}
	return s.emitEventWithID(ctx, sagaEventID(opts, "rule:rollback", ruleID), "rule.rolled_back", ruleID, nil, nil, map[string]any{"id": ruleID, "revision": rev, "from_revision": targetRevision})
}
