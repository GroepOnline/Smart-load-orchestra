package control

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"slices"
	"strings"
	"time"
)

// EvaluateRule evaluates placement for job using ilb.Scheduler and produces a
// DecisionTrace. Supports ?dry_run=true with zero Valkey mutations.
func (s *ruleService) EvaluateRule(ctx context.Context, opts MutateOptions, job domain.Job) (domain.DecisionTrace, error) {
	var zero domain.DecisionTrace
	candidateTraceID, err := s.svc.deps.IDs.NewEntityID(domain.KindDecisionTrace)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "rule:evaluate", "", job, candidateTraceID, job.PoolID,
		func(ctx context.Context, traceID string, recovering bool) (idemOutcome[domain.DecisionTrace], error) {
			return s.svc.executeEvaluateRule(ctx, opts, job, traceID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *ruleService) executeEvaluateRule(ctx context.Context, opts MutateOptions, job domain.Job, traceID string, recovering bool) (idemOutcome[domain.DecisionTrace], error) {
	var out idemOutcome[domain.DecisionTrace]
	if recovering {
		recovered, ok, err := s.svc.recoverDecisionTrace(ctx, opts, traceID)
		if err != nil {
			return out, err
		}
		if ok {
			return recovered, nil
		}
	}
	preparedJob, err := s.svc.prepareEvalJob(ctx, job)
	if err != nil {
		return out, err
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, preparedJob.ProfileID)
	if err != nil {
		return out, err
	}
	in, err := s.svc.buildScheduleInputWithPrune(ctx, preparedJob, profile, !opts.DryRun)
	if err != nil {
		return out, err
	}
	dec, schedErr := s.svc.activeScheduler().Schedule(in)
	if schedErr != nil && !errors.Is(schedErr, ilb.ErrAdmission) && !errors.Is(schedErr, ilb.ErrDeadSelector) {
		return out, translateError(schedErr)
	}
	trace := toDomainTrace(traceID, preparedJob.ID, dec.Trace, s.svc.nowUTC())
	raw, err := json.Marshal(trace)
	if err != nil {
		return out, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, trace.Validate); err != nil {
		return out, err
	}
	if opts.DryRun {
		return idemOutcome[domain.DecisionTrace]{Value: trace, Revision: 1, Status: 200}, nil
	}
	if err := s.svc.persistDecisionTrace(ctx, opts, traceID, trace, raw, preparedJob.ID); err != nil {
		return out, err
	}
	return idemOutcome[domain.DecisionTrace]{Value: trace, Revision: 1, Status: 200}, nil
}

func (s *ruleService) recoverDecisionTrace(ctx context.Context, opts MutateOptions, traceID string) (idemOutcome[domain.DecisionTrace], bool, error) {
	existing, rev, err := getEntity[domain.DecisionTrace](ctx, s.svc, domain.KindDecisionTrace, traceID)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return idemOutcome[domain.DecisionTrace]{}, false, nil
		}
		return idemOutcome[domain.DecisionTrace]{}, false, err
	}
	if err := s.svc.emitDecisionTraceEvent(ctx, opts, traceID, existing, existing.JobID); err != nil {
		return idemOutcome[domain.DecisionTrace]{}, false, err
	}
	return idemOutcome[domain.DecisionTrace]{Value: existing, Revision: rev, Status: 200}, true, nil
}

func (s *ruleService) persistDecisionTrace(ctx context.Context, opts MutateOptions, traceID string, trace domain.DecisionTrace, raw json.RawMessage, jobID string) error {
	if err := s.svc.deps.Entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return s.svc.emitDecisionTraceEvent(ctx, opts, traceID, trace, jobID)
}

func (s *ruleService) emitDecisionTraceEvent(ctx context.Context, opts MutateOptions, traceID string, trace domain.DecisionTrace, jobID string) error {
	data := map[string]any{"trace_id": traceID, "job_id": jobID}
	if trace.PolicyRole != "" {
		data["policy_role"] = trace.PolicyRole
	}
	if trace.PolicyDigest != "" {
		data["policy_digest"] = trace.PolicyDigest
	}
	return s.svc.emitEventWithID(ctx, deterministicEventID("control-rule-evaluated-v1", traceID), "rule.evaluated", traceID, trace.FromSystemID, trace.ToSystemID, data)
}

func (s *ruleService) prepareEvalJob(ctx context.Context, job domain.Job) (domain.Job, error) {
	now := s.svc.nowUTC()
	if job.ID == "" {
		id, err := s.svc.deps.IDs.NewEntityID(domain.KindJob)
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
	if err := s.svc.validateRawAndDomain(ctx, domain.KindJob, raw, job.Validate); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func (s *ruleService) buildScheduleInput(ctx context.Context, job domain.Job, profile domain.ExecutionProfile) (ilb.ScheduleInput, error) {
	return s.svc.buildScheduleInputWithPrune(ctx, job, profile, true)
}

func (s *ruleService) buildScheduleInputWithPrune(ctx context.Context, job domain.Job, profile domain.ExecutionProfile, pruneStale bool) (ilb.ScheduleInput, error) {
	pool, _, err := getEntity[domain.Pool](ctx, s.svc, domain.KindPool, job.PoolID)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	systems, err := s.svc.collectPoolSystemsWithPrune(ctx, pool.ID, pruneStale)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	ruleInput, err := s.svc.matchRuleForPoolWithPrune(ctx, pool.ID, pruneStale)
	if err != nil {
		return ilb.ScheduleInput{}, err
	}
	return ilb.ScheduleInput{
		Job:     toILBJob(job, profile),
		Rule:    ruleInput,
		Pool:    toILBPool(pool),
		Systems: systems,
		NowMs:   s.svc.nowUTC().UnixMilli(),
	}, nil
}

func toILBPool(p domain.Pool) ilb.PoolInput {
	tiers := make([]ilb.PoolTier, len(p.Tiers))
	for i, t := range p.Tiers {
		tiers[i] = ilb.PoolTier{Tier: int(t.Tier), Placement: string(t.Placement)}
	}
	return ilb.PoolInput{ID: p.ID, Tiers: tiers}
}

func toolchainComponentNames(probes []domain.ToolchainComponentProbe) []string {
	if len(probes) == 0 {
		return nil
	}
	components := make([]string, 0, len(probes))
	for _, probe := range probes {
		components = append(components, probe.Component)
	}
	return components
}

func toILBSystemWithTelemetry(sys domain.System, tel redisstore.PoolSystemTelemetry) ilb.SystemInput {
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
	toolchains := make([]ilb.ToolchainCapabilityInput, 0, len(sys.ToolchainCapabilities))
	for _, capability := range sys.ToolchainCapabilities {
		toolchains = append(toolchains, ilb.ToolchainCapabilityInput{Toolchain: capability.Toolchain, Version: capability.Version, Components: toolchainComponentNames(capability.ComponentProbes)})
	}
	inFlight := max(int64(0), tel.InFlight)
	if tel.AvailableSlots != nil && sys.MaxConcurrency > 0 {
		reportedInFlight := max(int64(0), sys.MaxConcurrency-*tel.AvailableSlots)
		if reportedInFlight > inFlight {
			inFlight = reportedInFlight
		}
	}
	return ilb.SystemInput{
		ID:                      sys.ID,
		PoolID:                  sys.PoolID,
		Tier:                    int(sys.Tier),
		Status:                  string(sys.Status),
		Resources:               res,
		MaxConcurrency:          sys.MaxConcurrency,
		InFlight:                inFlight,
		SupportedIsolation:      slices.Clone(sys.SupportedIsolation),
		HandoffModes:            modes,
		Capabilities:            slices.Clone(sys.Capabilities),
		ToolchainCapabilities:   toolchains,
		CachedImageDigests:      slices.Clone(tel.CachedImageDigests),
		PSI:                     tel.PSI,
		Learn:                   tel.Learn,
		BudgetRef:               budRef,
		MaxBurstStartsPerMinute: maxBurst,
		BurstStartsRecent:       max(int64(0), tel.BurstStartsRecent),
	}
}

func jobResources(job domain.Job, profile domain.ExecutionProfile) domain.Resources {
	if job.ResourcesOverride != nil {
		return *job.ResourcesOverride
	}
	return profile.DefaultResources
}

func extractRequiredImageDigest(profile domain.ExecutionProfile, iso string) string {
	if iso == "" || len(profile.SpecsByIsolation) == 0 {
		return ""
	}
	spec := profile.SpecsByIsolation[iso]
	raw, ok := spec["image"].(string)
	if !ok {
		return ""
	}
	_, digest, found := strings.Cut(strings.TrimSpace(raw), "@")
	if !found || !strings.HasPrefix(digest, "sha256:") || len(digest) != len("sha256:")+64 {
		return ""
	}
	return strings.ToLower(digest)
}

func toILBJob(job domain.Job, profile domain.ExecutionProfile) ilb.JobInput {
	res := jobResources(job, profile)
	ilbRes := ilb.Resources{CPUMillis: res.CPUMillis, MemoryBytes: res.MemoryBytes}
	if res.DiskBytes != nil {
		ilbRes.DiskBytes = *res.DiskBytes
	}
	var iso string
	if len(profile.PreferredIsolationOrder) > 0 {
		iso = profile.PreferredIsolationOrder[0]
	}
	reqImageDigest := extractRequiredImageDigest(profile, iso)
	var bud string
	if job.BudgetID != nil {
		bud = *job.BudgetID
	}
	var requiredToolchains []ilb.ToolchainRequirementInput
	if job.Impact != nil && len(job.Impact.ToolchainRequirements) != 0 {
		requiredToolchains = make([]ilb.ToolchainRequirementInput, 0, len(job.Impact.ToolchainRequirements))
		for _, requirement := range job.Impact.ToolchainRequirements {
			requiredToolchains = append(requiredToolchains, ilb.ToolchainRequirementInput{Toolchain: requirement.Toolchain, VersionSpec: requirement.VersionSpec, Components: append([]string(nil), requirement.Components...)})
		}
	}
	return ilb.JobInput{
		ID:                  job.ID,
		PoolID:              job.PoolID,
		TenantID:            job.TenantID,
		Priority:            job.Priority,
		SourceClass:         job.TrustTier,
		RequiredIsolation:   iso,
		RequiredImageDigest: reqImageDigest,
		RequiredToolchains:  requiredToolchains,
		HandoffMode:         string(job.HandoffMode),
		Resources:           ilbRes,
		BudgetRef:           bud,
		EstimatedUnits:      job.EstimatedUnits,
	}
}

func toILBRule(r domain.Rule) ilb.RuleInput {
	hyst := r.TierHysteresis
	out := ilb.RuleInput{
		AllowedIsolation: slices.Clone(r.AllowedIsolation),
		TierHysteresis:   &hyst,
		Preemption:       r.Preemption,
	}
	if len(r.Weights) > 0 {
		out.WeightOverrides = &ilb.Weights{
			Fit:       r.Weights["fit"],
			Load:      r.Weights["load"],
			Pressure:  r.Weights["pressure"],
			Latency:   r.Weights["latency"],
			Health:    r.Weights["health"],
			Cost:      r.Weights["cost"],
			WarmImage: r.Weights["warm_image"],
		}
	}
	if len(r.PsiThresholds) > 0 {
		out.PSIOverrides = &ilb.PSILimits{
			CPUAvg10:    int64(r.PsiThresholds["cpu_avg10_micro_pct"]),
			MemoryAvg10: int64(r.PsiThresholds["memory_avg10_micro_pct"]),
			IOAvg10:     int64(r.PsiThresholds["io_avg10_micro_pct"]),
			MaxAgeMs:    int64(r.PsiThresholds["max_age_ms"]),
		}
	}
	return out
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
	cands := make([]domain.TraceCandidate, len(tr.Candidates))
	for i, c := range tr.Candidates {
		rejs := c.RejectionReasons
		if rejs == nil {
			rejs = []string{}
		}
		cands[i] = domain.TraceCandidate{
			SystemID: c.SystemID, ScoreMicro: c.ScoreMicro,
			Subscores: c.Subscores.Map(), RejectionReasons: rejs,
		}
	}
	return domain.DecisionTrace{
		ID:             traceID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		JobID:          jobID,
		FromSystemID:   fromPtr,
		ToSystemID:     toPtr,
		Candidates:     cands,
		TierEscalation: tr.TierEscalation,
	}
}
