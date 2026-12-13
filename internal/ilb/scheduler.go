package ilb

import (
	"math"
	"slices"
	"sort"
)

func addNonnegative(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// Scheduler is the deterministic placement engine: a validated PolicyConfig
// plus pure functions over explicit inputs. It holds no state and no clock —
// every timestamp arrives as nowMs.
type Scheduler struct {
	policy PolicyConfig
}

// NewScheduler validates the policy and returns a ready scheduler.
func NewScheduler(policy PolicyConfig) (Scheduler, error) {
	if err := policy.Validate(); err != nil {
		return Scheduler{}, err
	}
	return Scheduler{policy: policy}, nil
}

// Policy returns the validated configuration the scheduler runs on.
func (s Scheduler) Policy() PolicyConfig { return s.policy }

// admission lists the gate failures for a job before any system is scored:
// the job must carry a positive estimate inside policy bounds, a valid
// handoff mode, positive CPU and memory demand, an allowed isolation when it
// names one, and stay under its source class inflight cap.
func (s Scheduler) admission(in ScheduleInput) []string {
	var reasons []string
	job := in.Job
	if job.PoolID != "" && job.PoolID != in.Pool.ID {
		reasons = append(reasons, "pool_mismatch")
	}
	if job.EstimatedUnits < s.policy.MinEstimatedUnits || job.EstimatedUnits <= 0 {
		reasons = append(reasons, "estimated_units")
	}
	switch job.HandoffMode {
	case HandoffJITEphemeral, HandoffExternalCI, HandoffBurst, HandoffCD:
	default:
		reasons = append(reasons, "handoff_mode")
	}
	if job.Resources.CPUMillis <= 0 || job.Resources.MemoryBytes <= 0 {
		reasons = append(reasons, "resources")
	}
	if job.RequiredIsolation != "" && len(in.Rule.AllowedIsolation) > 0 &&
		!contains(in.Rule.AllowedIsolation, job.RequiredIsolation) {
		reasons = append(reasons, "isolation_not_allowed")
	}
	if cap, ok := s.policy.SourceClassCaps[job.SourceClass]; ok && job.SourceInflight >= cap {
		reasons = append(reasons, "source_cap_exceeded:"+job.SourceClass)
	}
	return reasons
}

// FilterReasons evaluates every per-system exclusion predicate and returns
// the machine-readable reasons a candidate is ineligible. An empty result
// means the candidate may be scored.
func FilterReasons(sys SystemInput, job JobInput, policy PolicyConfig, nowMs int64) []string {
	reasons := fitReasons(sys, job)
	reasons = append(reasons, psiReasons(sys, policy.PSILimits, nowMs)...)
	if policy.MaxErrorStreak >= 0 && sys.Learn.ErrStreak > policy.MaxErrorStreak &&
		(policy.ErrorStreakCooldownMs <= 0 || !sys.Learn.hasOutcome() || !elapsedBeyond(nowMs, sys.Learn.LastOutcomeMs, policy.ErrorStreakCooldownMs)) {
		reasons = append(reasons, "error_streak")
	}
	if job.HandoffMode == HandoffBurst {
		cap := minPositive(sys.MaxBurstStartsPerMinute, policy.MaxBurstStartsPerMinute)
		if cap > 0 && sys.BurstStartsRecent >= cap {
			reasons = append(reasons, "burst_limited")
		}
	}
	return reasons
}

// fitReasons reports the static fit and capacity mismatches for one system.
func fitReasons(sys SystemInput, job JobInput) []string {
	var reasons []string
	if sys.Status != StatusOnline {
		reasons = append(reasons, "system_not_online")
	}
	if job.RequiredIsolation != "" && !contains(sys.SupportedIsolation, job.RequiredIsolation) {
		reasons = append(reasons, "isolation_unsupported")
	}
	if job.HandoffMode != "" && !contains(sys.HandoffModes, job.HandoffMode) {
		reasons = append(reasons, "handoff_unsupported")
	}
	for _, capability := range job.RequiredCapabilities {
		if !contains(sys.Capabilities, capability) {
			reasons = append(reasons, "capability_missing:"+capability)
		}
	}
	for _, requirement := range job.RequiredToolchains {
		if !systemSatisfiesToolchain(sys, requirement) {
			reasons = append(reasons, "toolchain_missing:"+requirement.Toolchain+":"+requirement.VersionSpec)
		}
	}
	if sys.Resources.CPUMillis < job.Resources.CPUMillis ||
		sys.Resources.MemoryBytes < job.Resources.MemoryBytes ||
		sys.Resources.DiskBytes < job.Resources.DiskBytes {
		reasons = append(reasons, "insufficient_resources")
	}
	if sys.MaxConcurrency > 0 && sys.InFlight >= sys.MaxConcurrency {
		reasons = append(reasons, "at_capacity")
	}
	return reasons
}

func systemSatisfiesToolchain(sys SystemInput, requirement ToolchainRequirementInput) bool {
	for _, capability := range sys.ToolchainCapabilities {
		if capability.Toolchain != requirement.Toolchain || !ToolchainVersionSatisfies(requirement.VersionSpec, capability.Version) {
			continue
		}
		present := map[string]bool{}
		for _, component := range capability.Components {
			present[component] = true
		}
		missing := false
		for _, component := range requirement.Components {
			if !present[component] {
				missing = true
				break
			}
		}
		if !missing {
			return true
		}
	}
	return false
}

// psiReasons reports every pressure limit the system currently violates.
func psiReasons(sys SystemInput, limits PSILimits, nowMs int64) []string {
	var reasons []string
	if limits.MaxAgeMs > 0 && (sys.PSI.AsOfMs <= 0 || nowMs-sys.PSI.AsOfMs > limits.MaxAgeMs) {
		reasons = append(reasons, "psi_stale")
	}
	if limits.CPUAvg10 > 0 && sys.PSI.CPUAvg10 > limits.CPUAvg10 {
		reasons = append(reasons, "psi_cpu")
	}
	if limits.MemoryAvg10 > 0 && sys.PSI.MemoryAvg10 > limits.MemoryAvg10 {
		reasons = append(reasons, "psi_memory")
	}
	if limits.IOAvg10 > 0 && sys.PSI.IOAvg10 > limits.IOAvg10 {
		reasons = append(reasons, "psi_io")
	}
	return reasons
}

// effectivePolicy applies the rule's overrides to the scheduler policy.
func effectivePolicy(base PolicyConfig, rule RuleInput) PolicyConfig {
	if rule.PSIOverrides != nil {
		base.PSILimits = *rule.PSIOverrides
	}
	if rule.WeightOverrides != nil {
		base.Weights = *rule.WeightOverrides
	}
	if rule.TierHysteresis != nil {
		base.TierHysteresis = *rule.TierHysteresis
	}
	return base
}

// scopedPool keeps the systems of one pool, ordered by tier then id, and sums
// their assignments.
func scopedPool(systems []SystemInput, poolID string) ([]SystemInput, int64) {
	var scoped []SystemInput
	var totalMicro int64
	for _, sys := range systems {
		if sys.PoolID != poolID {
			continue
		}
		scoped = append(scoped, sys)
		totalMicro = addNonnegative(totalMicro, max(0, sys.Learn.AssignmentsMicro))
	}
	sort.Slice(scoped, func(i, j int) bool {
		if scoped[i].Tier != scoped[j].Tier {
			return scoped[i].Tier < scoped[j].Tier
		}
		return scoped[i].ID < scoped[j].ID
	})
	return scoped, totalMicro
}

// baseTierOf picks the cascade base: the pool's lowest configured tier, so
// escalation is measured against what the pool prefers, not what is present.
func baseTierOf(scoped []SystemInput, tiers []PoolTier) int {
	base := scoped[0].Tier
	for _, t := range tiers {
		if t.Tier < base {
			base = t.Tier
		}
	}
	return base
}

func elapsedBeyond(now, then, limit int64) bool {
	return now > then && uint64(now)-uint64(then) > uint64(limit)
}

func contains(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func minPositive(a, b int64) int64 {
	switch {
	case a <= 0:
		return b
	case b <= 0:
		return a
	case a < b:
		return a
	default:
		return b
	}
}

// placementOf resolves the tier's placement strategy; unknown or missing
// tiers default to spread.
func placementOf(pool PoolInput, tier int) string {
	for _, t := range pool.Tiers {
		if t.Tier == tier {
			if t.Placement == PlacementBinpack {
				return PlacementBinpack
			}
			return PlacementSpread
		}
	}
	return PlacementSpread
}

// TopKPerBudgetRef keeps the first k ranked candidates of every budget_ref
// group, preserving rank order inside each group. k <= 0 keeps everything.
func TopKPerBudgetRef(ranked []ScoredCandidate, k int) []ScoredCandidate {
	if k <= 0 {
		return append([]ScoredCandidate(nil), ranked...)
	}
	counts := make(map[string]int, len(ranked))
	out := make([]ScoredCandidate, 0, len(ranked))
	for _, candidate := range ranked {
		if counts[candidate.BudgetRef] >= k {
			continue
		}
		counts[candidate.BudgetRef]++
		out = append(out, candidate)
	}
	return out
}

// Schedule runs the full deterministic placement pipeline for one job:
// admission gate, per-system filters, lowest-nonempty-tier cascade with
// hysteresis, weighted scoring with the exploration bonus, and the top-K
// per-budget_ref winner set. The DecisionTrace is populated even when the
// gate or the dead-selector alarm rejects the request.
func (s Scheduler) Schedule(in ScheduleInput) (Decision, error) {
	dec := Decision{Trace: DecisionTrace{JobID: in.Job.ID, FromSystemID: in.Job.FromSystemID, AtMs: in.NowMs}}
	if reasons := s.admission(in); len(reasons) > 0 {
		return dec, &AdmissionError{JobID: in.Job.ID, Reasons: reasons}
	}
	policy := effectivePolicy(s.policy, in.Rule)
	if err := policy.Validate(); err != nil {
		return dec, &AdmissionError{JobID: in.Job.ID, Reasons: []string{"invalid_rule_policy: " + err.Error()}}
	}

	scoped, totalMicro := scopedPool(in.Systems, in.Pool.ID)
	if len(scoped) == 0 {
		return dec, &DeadSelectorError{JobID: in.Job.ID, PoolID: in.Pool.ID, Reasons: map[string]int{"pool_empty": 0}}
	}
	baseTier := baseTierOf(scoped, in.Pool.Tiers)

	evaluated := make([]ScoredCandidate, 0, len(scoped))
	var eligibleTiers []int
	denominators := newFitDenominators(in.Job, policy.FitSaturation)
	poolLogMicro := lnMicro(totalMicro)
	for _, sys := range scoped {
		scored := scorePool(Candidate{
			System:         sys,
			Job:            in.Job,
			PoolTotalMicro: totalMicro,
			TierOffset:     sys.Tier - baseTier,
			Placement:      placementOf(in.Pool, sys.Tier),
		}, policy, in.NowMs, denominators, poolLogMicro)
		evaluated = append(evaluated, scored)
		if len(scored.RejectionReasons) == 0 && !slices.Contains(eligibleTiers, scored.Tier) {
			eligibleTiers = append(eligibleTiers, scored.Tier)
		}
	}
	slices.SortStableFunc(evaluated, compareRanked)
	dec.Trace.Candidates = evaluated

	chosenTier, foundTier := 0, false
	for _, tier := range tiersOf(scoped) {
		if slices.Contains(eligibleTiers, tier) {
			chosenTier, foundTier = tier, true
			break
		}
	}
	if !foundTier {
		reasons := map[string]int{}
		for _, candidate := range evaluated {
			for _, reason := range candidate.RejectionReasons {
				reasons[reason]++
			}
		}
		return dec, &DeadSelectorError{JobID: in.Job.ID, PoolID: in.Pool.ID, Reasons: reasons}
	}
	ranked := make([]ScoredCandidate, 0, len(evaluated))
	for _, candidate := range evaluated {
		if candidate.Tier == chosenTier && len(candidate.RejectionReasons) == 0 {
			ranked = append(ranked, candidate)
		}
	}

	dec.Chosen = ranked[0]
	dec.Winners = TopKPerBudgetRef(ranked, policy.TopKPerBudget)
	dec.Trace.ToSystemID = dec.Chosen.SystemID
	dec.Trace.ScoreMicro = dec.Chosen.ScoreMicro
	dec.Trace.TierEscalation = chosenTier > baseTier
	return dec, nil
}

// tiersOf returns the distinct tier numbers present among the scoped systems
// in ascending order — the cascade walks them lowest first.
func tiersOf(systems []SystemInput) []int {
	var tiers []int
	for _, sys := range systems {
		found := false
		for _, tier := range tiers {
			if tier == sys.Tier {
				found = true
				break
			}
		}
		if !found {
			tiers = append(tiers, sys.Tier)
		}
	}
	sort.Ints(tiers)
	return tiers
}
