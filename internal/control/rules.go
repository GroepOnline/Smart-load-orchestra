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

// ListRules lists Rule records with cursor pagination.
func (s *Service) ListRules(ctx context.Context, cursor string, limit int) (ListPage[domain.Rule], error) {
	return listEntities[domain.Rule](ctx, s, domain.KindRule, cursor, limit)
}

// CreateRule creates a Rule, records its initial revision snapshot, and updates
// its pool secondary index.
func (s *Service) CreateRule(ctx context.Context, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return createEntity(ctx, s, domain.KindRule, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Rule) error {
			return s.recordRuleProjection(ctx, "", created)
		})
}

// GetRule loads a Rule by ID.
func (s *Service) GetRule(ctx context.Context, id string) (domain.Rule, int64, error) {
	return getEntity[domain.Rule](ctx, s, domain.KindRule, id)
}

// PutRule updates a Rule with If-Match CAS, records an immutable version
// snapshot, and updates its pool secondary index.
func (s *Service) PutRule(ctx context.Context, id string, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return putEntity(ctx, s, domain.KindRule, id, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.Rule) error {
			return s.recordRuleProjection(ctx, prev.PoolID, next)
		})
}

// DeleteRule deletes a Rule with If-Match CAS and removes its pool secondary index entry.
func (s *Service) DeleteRule(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindRule, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.Rule
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.syncDeletedRuleProjection(ctx, prev)
	})
}

// PutRuleOrder updates the ordered rule evaluation list with If-Match CAS.
func (s *Service) PutRuleOrder(ctx context.Context, opts MutateOptions, order RuleOrder) (RuleOrder, int64, error) {
	var zero RuleOrder
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if err := s.validateRuleOrderIDs(ctx, order.RuleIDs); err != nil {
		return zero, 0, err
	}
	_, curRev, err := s.deps.Aux.LoadRuleOrder(ctx)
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
	newRev, err := s.deps.Aux.SaveRuleOrder(ctx, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.emitEvent(ctx, "rules.reordered", "rule-order", nil, nil, map[string]any{"revision": newRev, "count": len(order.RuleIDs)}); err != nil {
		return zero, 0, err
	}
	return order, newRev, nil
}

func (s *Service) validateRuleOrderIDs(ctx context.Context, ids []string) error {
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
	loaded, err := s.deps.Aux.LoadRulesBatch(ctx, ids)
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
func (s *Service) ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) (ListPage[domain.Rule], error) {
	var zero ListPage[domain.Rule]
	if err := domain.ValidateEntityID(domain.KindRule, ruleID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	raws, next, err := s.deps.Aux.ListRuleVersions(ctx, ruleID, cursor, n)
	if err != nil {
		return zero, translateError(err)
	}
	if len(raws) == 0 && cursor == "" {
		if _, _, loadErr := s.deps.Entities.Load(ctx, domain.KindRule, ruleID); loadErr != nil {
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

// EvaluateRule evaluates placement for job using ilb.Scheduler and produces a
// DecisionTrace. Supports ?dry_run=true with zero Valkey mutations.
func (s *Service) EvaluateRule(ctx context.Context, opts MutateOptions, job domain.Job) (domain.DecisionTrace, error) {
	var zero domain.DecisionTrace
	candidateTraceID, err := s.deps.IDs.NewEntityID(domain.KindDecisionTrace)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s, opts, "rule:evaluate", "", job, candidateTraceID, job.PoolID,
		func(ctx context.Context, traceID string, recovering bool) (idemOutcome[domain.DecisionTrace], error) {
			return s.executeEvaluateRule(ctx, opts, job, traceID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeEvaluateRule(ctx context.Context, opts MutateOptions, job domain.Job, traceID string, recovering bool) (idemOutcome[domain.DecisionTrace], error) {
	var out idemOutcome[domain.DecisionTrace]
	if recovering {
		recovered, ok, err := s.recoverDecisionTrace(ctx, opts, traceID)
		if err != nil {
			return out, err
		}
		if ok {
			return recovered, nil
		}
	}
	preparedJob, err := s.prepareEvalJob(ctx, job)
	if err != nil {
		return out, err
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, preparedJob.ProfileID)
	if err != nil {
		return out, err
	}
	in, err := s.buildScheduleInputWithPrune(ctx, preparedJob, profile, !opts.DryRun)
	if err != nil {
		return out, err
	}
	dec, schedErr := s.scheduler.Schedule(in)
	if schedErr != nil && !errors.Is(schedErr, ilb.ErrAdmission) && !errors.Is(schedErr, ilb.ErrDeadSelector) {
		return out, translateError(schedErr)
	}
	trace := toDomainTrace(traceID, preparedJob.ID, dec.Trace, s.nowUTC())
	raw, err := json.Marshal(trace)
	if err != nil {
		return out, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, trace.Validate); err != nil {
		return out, err
	}
	if opts.DryRun {
		return idemOutcome[domain.DecisionTrace]{Value: trace, Revision: 1, Status: 200}, nil
	}
	if err := s.persistDecisionTrace(ctx, opts, traceID, trace, raw, preparedJob.ID); err != nil {
		return out, err
	}
	return idemOutcome[domain.DecisionTrace]{Value: trace, Revision: 1, Status: 200}, nil
}

func (s *Service) recoverDecisionTrace(ctx context.Context, opts MutateOptions, traceID string) (idemOutcome[domain.DecisionTrace], bool, error) {
	existing, rev, err := getEntity[domain.DecisionTrace](ctx, s, domain.KindDecisionTrace, traceID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return idemOutcome[domain.DecisionTrace]{}, false, nil
		}
		return idemOutcome[domain.DecisionTrace]{}, false, err
	}
	if err := s.emitDecisionTraceEvent(ctx, opts, traceID, existing, existing.JobID); err != nil {
		return idemOutcome[domain.DecisionTrace]{}, false, err
	}
	return idemOutcome[domain.DecisionTrace]{Value: existing, Revision: rev, Status: 200}, true, nil
}

func (s *Service) persistDecisionTrace(ctx context.Context, opts MutateOptions, traceID string, trace domain.DecisionTrace, raw json.RawMessage, jobID string) error {
	if err := s.deps.Entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return s.emitDecisionTraceEvent(ctx, opts, traceID, trace, jobID)
}

func (s *Service) emitDecisionTraceEvent(ctx context.Context, opts MutateOptions, traceID string, trace domain.DecisionTrace, jobID string) error {
	return s.emitEventWithID(ctx, deterministicEventID("control-rule-evaluated-v1", traceID), "rule.evaluated", traceID, trace.FromSystemID, trace.ToSystemID, map[string]any{"trace_id": traceID, "job_id": jobID})
}
