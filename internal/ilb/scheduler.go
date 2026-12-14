package ilb

import (
	"cmp"
	"math"
	"slices"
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
	policy    PolicyConfig
	prepared  preparedScorePolicy
	validated bool
}

// NewScheduler validates the policy and returns a ready scheduler.
func NewScheduler(policy PolicyConfig) (Scheduler, error) {
	if err := policy.Validate(); err != nil {
		return Scheduler{}, err
	}
	return Scheduler{
		policy:    policy,
		prepared:  prepareScorePolicy(policy),
		validated: true,
	}, nil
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
	return filterReasons(&sys, &job, &policy, nowMs)
}

func filterReasons(sys *SystemInput, job *JobInput, policy *PolicyConfig, nowMs int64) []string {
	reasons := appendFitReasons(nil, sys, job)
	reasons = appendPSIReasons(reasons, sys, policy.PSILimits, nowMs)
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

// appendFitReasons appends the static fit and capacity mismatches for one system.
func appendFitReasons(reasons []string, sys *SystemInput, job *JobInput) []string {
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
	for i := range job.RequiredToolchains {
		requirement := &job.RequiredToolchains[i]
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

func systemSatisfiesToolchain(sys *SystemInput, requirement *ToolchainRequirementInput) bool {
	for i := range sys.ToolchainCapabilities {
		capability := &sys.ToolchainCapabilities[i]
		if capability.Toolchain != requirement.Toolchain || !ToolchainVersionSatisfies(requirement.VersionSpec, capability.Version) {
			continue
		}
		if len(requirement.Components) == 0 {
			return true
		}
		if len(capability.Components) <= 16 || len(requirement.Components) <= 4 {
			missing := false
			for _, component := range requirement.Components {
				if !contains(capability.Components, component) {
					missing = true
					break
				}
			}
			if !missing {
				return true
			}
			continue
		}
		present := make(map[string]struct{}, len(capability.Components))
		for _, component := range capability.Components {
			present[component] = struct{}{}
		}
		missing := false
		for _, component := range requirement.Components {
			if _, ok := present[component]; !ok {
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

// appendPSIReasons appends every pressure limit the system currently violates.
func appendPSIReasons(reasons []string, sys *SystemInput, limits PSILimits, nowMs int64) []string {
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

func ruleHasPolicyOverrides(rule RuleInput) bool {
	return rule.PSIOverrides != nil || rule.WeightOverrides != nil || rule.TierHysteresis != nil
}

// scopedPoolSummary counts systems belonging to one pool, sums their
// assignments, and computes the lowest tier present in the pool.
func scopedPoolSummary(systems []SystemInput, poolID string) (count int, baseTier int, totalMicro int64) {
	for i := range systems {
		sys := &systems[i]
		if sys.PoolID != poolID {
			continue
		}
		if count == 0 || sys.Tier < baseTier {
			baseTier = sys.Tier
		}
		count++
		totalMicro = addNonnegative(totalMicro, max(0, sys.Learn.AssignmentsMicro))
	}
	return count, baseTier, totalMicro
}

// baseTierWithPool lowers baseTier to the pool's lowest configured tier, so
// escalation is measured against what the pool prefers, not what is present.
func baseTierWithPool(baseTier int, tiers []PoolTier) int {
	for _, t := range tiers {
		if t.Tier < baseTier {
			baseTier = t.Tier
		}
	}
	return baseTier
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

type budgetCount struct {
	ref   string
	count int
}

const smallBudgetLimit = 16

type budgetCounter struct {
	small    [smallBudgetLimit]budgetCount
	smallLen int
	overflow map[string]int
}

func (c *budgetCounter) allow(ref string, k int) bool {
	if c.overflow != nil {
		if c.overflow[ref] >= k {
			return false
		}
		c.overflow[ref]++
		return true
	}
	for i := 0; i < c.smallLen; i++ {
		if c.small[i].ref == ref {
			if c.small[i].count >= k {
				return false
			}
			c.small[i].count++
			return true
		}
	}
	if c.smallLen < smallBudgetLimit {
		c.small[c.smallLen] = budgetCount{ref: ref, count: 1}
		c.smallLen++
		return true
	}
	c.overflow = make(map[string]int, smallBudgetLimit*2)
	for i := 0; i < c.smallLen; i++ {
		c.overflow[c.small[i].ref] = c.small[i].count
	}
	c.overflow[ref] = 1
	return true
}

// TopKPerBudgetRef keeps the first k ranked candidates of every budget_ref
// group, preserving rank order inside each group. k <= 0 keeps everything.
func TopKPerBudgetRef(ranked []ScoredCandidate, k int) []ScoredCandidate {
	if k <= 0 {
		return append([]ScoredCandidate(nil), ranked...)
	}
	if len(ranked) == 0 {
		return []ScoredCandidate{}
	}
	if len(ranked) <= k {
		return append([]ScoredCandidate(nil), ranked...)
	}
	var counts budgetCounter
	out := make([]ScoredCandidate, 0, min(len(ranked), smallBudgetLimit))
	for _, candidate := range ranked {
		if !counts.allow(candidate.BudgetRef, k) {
			continue
		}
		out = append(out, candidate)
	}
	return out
}

func selectChosenAndWinners(evaluated []ScoredCandidate, chosenTier, chosenCount, k int) (ScoredCandidate, []ScoredCandidate) {
	var chosen ScoredCandidate
	hasChosen := false
	if k <= 0 || chosenCount <= k {
		winners := make([]ScoredCandidate, 0, chosenCount)
		for i := range evaluated {
			candidate := &evaluated[i]
			if candidate.Tier != chosenTier || len(candidate.RejectionReasons) != 0 {
				continue
			}
			if !hasChosen {
				chosen = *candidate
				hasChosen = true
			}
			winners = append(winners, *candidate)
		}
		return chosen, winners
	}
	var counts budgetCounter
	winners := make([]ScoredCandidate, 0, min(chosenCount, smallBudgetLimit))
	for i := range evaluated {
		candidate := &evaluated[i]
		if candidate.Tier != chosenTier || len(candidate.RejectionReasons) != 0 {
			continue
		}
		if !hasChosen {
			chosen = *candidate
			hasChosen = true
		}
		if !counts.allow(candidate.BudgetRef, k) {
			continue
		}
		winners = append(winners, *candidate)
	}
	return chosen, winners
}

func compareEvaluated(a, b ScoredCandidate) int {
	if c := compareRanked(a, b); c != 0 {
		return c
	}
	return cmp.Compare(a.Tier, b.Tier)
}

func (s Scheduler) resolvePolicy(rule RuleInput) (PolicyConfig, preparedScorePolicy, error) {
	if s.validated && !ruleHasPolicyOverrides(rule) {
		return s.policy, s.prepared, nil
	}
	policy := effectivePolicy(s.policy, rule)
	if err := policy.Validate(); err != nil {
		return PolicyConfig{}, preparedScorePolicy{}, err
	}
	return policy, prepareScorePolicy(policy), nil
}

func aggregateRejections(evaluated []ScoredCandidate) map[string]int {
	reasons := map[string]int{}
	for _, candidate := range evaluated {
		for _, reason := range candidate.RejectionReasons {
			reasons[reason]++
		}
	}
	return reasons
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
	policy, prepared, err := s.resolvePolicy(in.Rule)
	if err != nil {
		return dec, &AdmissionError{JobID: in.Job.ID, Reasons: []string{"invalid_rule_policy: " + err.Error()}}
	}

	scopedCount, minTier, totalMicro := scopedPoolSummary(in.Systems, in.Pool.ID)
	if scopedCount == 0 {
		return dec, &DeadSelectorError{JobID: in.Job.ID, PoolID: in.Pool.ID, Reasons: map[string]int{"pool_empty": 0}}
	}
	baseTier := baseTierWithPool(minTier, in.Pool.Tiers)

	evaluated := make([]ScoredCandidate, 0, scopedCount)
	denominators := newFitDenominators(in.Job, policy.FitSaturation)
	poolLogMicro := lnMicro(totalMicro)
	chosenTier, foundTier, chosenCount := 0, false, 0
	hasPrevTier := false
	prevTier := 0
	placement := ""
	for i := range in.Systems {
		sys := &in.Systems[i]
		if sys.PoolID != in.Pool.ID {
			continue
		}
		if !hasPrevTier || sys.Tier != prevTier {
			hasPrevTier = true
			prevTier = sys.Tier
			placement = placementOf(in.Pool, sys.Tier)
		}
		scored := scorePool(
			sys,
			&in.Job,
			sys.Tier-baseTier,
			placement,
			&policy,
			in.NowMs,
			denominators,
			poolLogMicro,
			prepared,
		)
		evaluated = append(evaluated, scored)
		if len(scored.RejectionReasons) == 0 {
			if !foundTier || scored.Tier < chosenTier {
				chosenTier, foundTier, chosenCount = scored.Tier, true, 1
			} else if scored.Tier == chosenTier {
				chosenCount++
			}
		}
	}
	slices.SortFunc(evaluated, compareEvaluated)
	dec.Trace.Candidates = evaluated

	if !foundTier {
		return dec, &DeadSelectorError{JobID: in.Job.ID, PoolID: in.Pool.ID, Reasons: aggregateRejections(evaluated)}
	}

	dec.Chosen, dec.Winners = selectChosenAndWinners(evaluated, chosenTier, chosenCount, policy.TopKPerBudget)
	dec.Trace.ToSystemID = dec.Chosen.SystemID
	dec.Trace.ScoreMicro = dec.Chosen.ScoreMicro
	dec.Trace.TierEscalation = chosenTier > baseTier
	return dec, nil
}
