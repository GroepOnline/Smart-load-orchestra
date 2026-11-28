package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListRules lists Rule records with cursor pagination.
func (s *Service) ListRules(ctx context.Context, cursor string, limit int) (ListPage[domain.Rule], error) {
	return listEntities[domain.Rule](ctx, s, domain.KindRule, cursor, limit)
}

// CreateRule creates a Rule and records its initial revision snapshot.
func (s *Service) CreateRule(ctx context.Context, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return createEntity(ctx, s, domain.KindRule, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.Rule) error {
			raw, err := json.Marshal(created)
			if err != nil {
				return err
			}
			return translateError(s.deps.Aux.RecordRuleVersion(ctx, created.ID, created.Revision, raw))
		})
}

// GetRule loads a Rule by ID.
func (s *Service) GetRule(ctx context.Context, id string) (domain.Rule, int64, error) {
	return getEntity[domain.Rule](ctx, s, domain.KindRule, id)
}

// PutRule updates a Rule with If-Match CAS and records an immutable version snapshot.
func (s *Service) PutRule(ctx context.Context, id string, opts MutateOptions, r domain.Rule) (domain.Rule, int64, error) {
	return putEntity(ctx, s, domain.KindRule, id, opts, r, func(v *domain.Rule) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, _, next domain.Rule) error {
			raw, err := json.Marshal(next)
			if err != nil {
				return err
			}
			return translateError(s.deps.Aux.RecordRuleVersion(ctx, next.ID, next.Revision, raw))
		})
}

// DeleteRule deletes a Rule with If-Match CAS.
func (s *Service) DeleteRule(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindRule, id, opts, nil)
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
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if err := domain.ValidateEntityID(domain.KindRule, id); err != nil {
			return unprocessable(ErrCodeUnprocessable, err.Error(), err)
		}
		if seen[id] {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate rule_id %q", id), nil)
		}
		seen[id] = true
		if _, _, err := s.deps.Entities.Load(ctx, domain.KindRule, id); err != nil {
			if errors.Is(err, redisstore.ErrNotFound) {
				return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown rule_id %q", id), err)
			}
			return translateError(err)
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

// RollbackRule restores targetRevision of ruleID as a new monotonic revision.
func (s *Service) RollbackRule(ctx context.Context, opts MutateOptions, ruleID string, targetRevision int64) (domain.Rule, int64, error) {
	var zero domain.Rule
	if err := domain.ValidateEntityID(domain.KindRule, ruleID); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	if targetRevision < 1 {
		return zero, 0, badRequest("target revision must be >= 1", nil)
	}
	res, err := runIdempotent(ctx, s, opts, "rule:rollback", ruleID, map[string]int64{"revision": targetRevision}, ruleID, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[domain.Rule], error) {
			var out idemOutcome[domain.Rule]
			cur, curRev, err := getEntity[domain.Rule](ctx, s, domain.KindRule, ruleID)
			if err != nil {
				return out, err
			}
			snapRaw, err := s.deps.Aux.GetRuleVersion(ctx, ruleID, targetRevision)
			if err != nil {
				return out, translateError(err)
			}
			var target domain.Rule
			if err := json.Unmarshal(snapRaw, &target); err != nil {
				return out, fmt.Errorf("control: decode rule snapshot: %w", err)
			}
			target.ID = ruleID
			target.SchemaVersion = domain.SchemaV1
			target.Revision = curRev + 1
			target.CreatedAt = cur.CreatedAt
			target.UpdatedAt = s.nowUTC()
			if opts.DryRun {
				return idemOutcome[domain.Rule]{Value: target, Revision: target.Revision, Status: 200}, nil
			}
			raw, err := json.Marshal(target)
			if err != nil {
				return out, err
			}
			newRev, err := s.deps.Entities.Save(ctx, domain.KindRule, raw, curRev)
			if err != nil {
				return out, translateError(err)
			}
			if err := s.deps.Aux.RecordRuleVersion(ctx, ruleID, newRev, raw); err != nil {
				return out, translateError(err)
			}
			if err := s.emitEventWithID(ctx, sagaEventID(opts, "rule:rollback", ruleID), "rule.rolled_back", ruleID, nil, nil, map[string]any{"id": ruleID, "revision": newRev, "from_revision": targetRevision}); err != nil {
				return out, err
			}
			return idemOutcome[domain.Rule]{Value: target, Revision: newRev, Status: 200}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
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
		func(ctx context.Context, traceID string, _ bool) (idemOutcome[domain.DecisionTrace], error) {
			var out idemOutcome[domain.DecisionTrace]
			preparedJob, err := s.prepareEvalJob(ctx, job)
			if err != nil {
				return out, err
			}
			in, err := s.buildScheduleInput(ctx, preparedJob)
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
			if !opts.DryRun {
				if err := s.deps.Entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
					return out, translateError(err)
				}
				if err := s.emitEventWithID(ctx, sagaEventID(opts, "rule:evaluate", ""), "rule.evaluated", traceID, trace.FromSystemID, trace.ToSystemID, map[string]any{"trace_id": traceID, "job_id": preparedJob.ID}); err != nil {
					return out, err
				}
			}
			return idemOutcome[domain.DecisionTrace]{Value: trace, Revision: 1, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) prepareEvalJob(ctx context.Context, job domain.Job) (domain.Job, error) {
	now := s.nowUTC()
	if job.ID == "" {
		id, err := s.deps.IDs.NewEntityID(domain.KindJob)
		if err != nil {
			return domain.Job{}, err
		}
		job.ID = id
	}
	if job.SchemaVersion == "" {
		job.SchemaVersion = domain.SchemaV1
	}
	if job.Revision < 1 {
		job.Revision = 1
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = now
	}
	if job.State == "" {
		job.State = domain.JobQueued
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return domain.Job{}, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindJob, raw, job.Validate); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func (s *Service) buildScheduleInput(ctx context.Context, job domain.Job) (ilb.ScheduleInput, error) {
	pool, _, err := getEntity[domain.Pool](ctx, s, domain.KindPool, job.PoolID)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	systems, err := s.collectPoolSystems(ctx, pool.ID)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	ruleInput, err := s.matchRuleForPool(ctx, pool.ID)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	return ilb.ScheduleInput{
		Job:     toILBJob(job, profile),
		Rule:    ruleInput,
		Pool:    toILBPool(pool),
		Systems: systems,
		NowMs:   s.nowUTC().UnixMilli(),
	}, nil
}

func (s *Service) collectPoolSystems(ctx context.Context, poolID string) ([]ilb.SystemInput, error) {
	var out []ilb.SystemInput
	cursor := ""
	for {
		page, err := listEntities[domain.System](ctx, s, domain.KindSystem, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return nil, err
		}
		for _, sys := range page.Items {
			if sys.PoolID == poolID {
				out = append(out, toILBSystem(sys))
			}
		}
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

func (s *Service) matchRuleForPool(ctx context.Context, poolID string) (ilb.RuleInput, error) {
	var order RuleOrder
	if raw, _, err := s.deps.Aux.LoadRuleOrder(ctx); err == nil {
		if err := json.Unmarshal(raw, &order); err != nil {
			return ilb.RuleInput{}, fmt.Errorf("control: decode rule order: %w", err)
		}
	}
	for _, rid := range order.RuleIDs {
		r, _, err := getEntity[domain.Rule](ctx, s, domain.KindRule, rid)
		if err == nil && r.PoolID == poolID {
			return toILBRule(r), nil
		}
	}
	cursor := ""
	for {
		page, err := listEntities[domain.Rule](ctx, s, domain.KindRule, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return ilb.RuleInput{}, err
		}
		for _, r := range page.Items {
			if r.PoolID == poolID {
				return toILBRule(r), nil
			}
		}
		if page.NextCursor == "" {
			return ilb.RuleInput{}, nil
		}
		cursor = page.NextCursor
	}
}

func toILBPool(p domain.Pool) ilb.PoolInput {
	tiers := make([]ilb.PoolTier, len(p.Tiers))
	for i, t := range p.Tiers {
		tiers[i] = ilb.PoolTier{Tier: int(t.Tier), Placement: string(t.Placement)}
	}
	return ilb.PoolInput{ID: p.ID, Tiers: tiers}
}

func toILBSystem(sys domain.System) ilb.SystemInput {
	res := ilb.Resources{CPUMillis: sys.Resources.CPUMillis, MemoryBytes: sys.Resources.MemoryBytes}
	if sys.Resources.DiskBytes != nil {
		res.DiskBytes = *sys.Resources.DiskBytes
	}
	modes := make([]string, len(sys.HandoffModes))
	for i, m := range sys.HandoffModes {
		modes[i] = string(m)
	}
	var budRef string
	if sys.BudgetRef != nil {
		budRef = *sys.BudgetRef
	}
	var maxBurst int64
	if sys.MaxBurstStartsPerMinute != nil {
		maxBurst = *sys.MaxBurstStartsPerMinute
	}
	return ilb.SystemInput{
		ID:                      sys.ID,
		PoolID:                  sys.PoolID,
		Tier:                    int(sys.Tier),
		Status:                  string(sys.Status),
		Resources:               res,
		MaxConcurrency:          sys.MaxConcurrency,
		SupportedIsolation:      slices.Clone(sys.SupportedIsolation),
		HandoffModes:            modes,
		Capabilities:            slices.Clone(sys.Capabilities),
		BudgetRef:               budRef,
		MaxBurstStartsPerMinute: maxBurst,
	}
}

func toILBJob(job domain.Job, profile domain.ExecutionProfile) ilb.JobInput {
	res := profile.DefaultResources
	if job.ResourcesOverride != nil {
		res = *job.ResourcesOverride
	}
	ilbRes := ilb.Resources{CPUMillis: res.CPUMillis, MemoryBytes: res.MemoryBytes}
	if res.DiskBytes != nil {
		ilbRes.DiskBytes = *res.DiskBytes
	}
	var iso string
	if len(profile.PreferredIsolationOrder) > 0 {
		iso = profile.PreferredIsolationOrder[0]
	}
	var bud string
	if job.BudgetID != nil {
		bud = *job.BudgetID
	}
	return ilb.JobInput{
		ID:                job.ID,
		PoolID:            job.PoolID,
		SourceClass:       job.TrustTier,
		RequiredIsolation: iso,
		HandoffMode:       string(domain.HandoffJITEphemeral),
		Resources:         ilbRes,
		BudgetRef:         bud,
		EstimatedUnits:    1,
	}
}

func toILBRule(r domain.Rule) ilb.RuleInput {
	hyst := r.TierHysteresis
	return ilb.RuleInput{
		AllowedIsolation: slices.Clone(r.AllowedIsolation),
		TierHysteresis:   &hyst,
	}
}

func toDomainTrace(traceID, jobID string, tr ilb.DecisionTrace, now time.Time) domain.DecisionTrace {
	var fromPtr, toPtr *string
	if tr.FromSystemID != "" {
		v := tr.FromSystemID
		fromPtr = &v
	}
	if tr.ToSystemID != "" {
		v := tr.ToSystemID
		toPtr = &v
	}
	cands := make([]domain.TraceCandidate, 0, len(tr.Candidates))
	for _, c := range tr.Candidates {
		subs := c.Subscores
		if subs == nil {
			subs = map[string]int64{}
		}
		rejs := c.RejectionReasons
		if rejs == nil {
			rejs = []string{}
		}
		cands = append(cands, domain.TraceCandidate{
			SystemID:         c.SystemID,
			ScoreMicro:       c.ScoreMicro,
			Subscores:        subs,
			RejectionReasons: rejs,
		})
	}
	return domain.DecisionTrace{
		Envelope: domain.Envelope{
			ID:            traceID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:          jobID,
		FromSystemID:   fromPtr,
		ToSystemID:     toPtr,
		Candidates:     cands,
		TierEscalation: tr.TierEscalation,
	}
}
