package ilb

import (
	"cmp"
	"math"
	"slices"
)

// clamp01 bounds a float factor into [0,1] with two comparisons; never NaN for
// finite inputs produced inside this package.
func clamp01(x float64) float64 {
	if !(x >= 0) {
		return 0
	}
	if x > 1 {
		return 1
	}
	return x
}

func ratioBelow(value, limit int64) float64 {
	if limit <= 0 {
		return 0
	}
	return clamp01(float64(value) / float64(limit))
}

// fitScore measures how comfortably the job's demand fits inside the system's
// capacity: it saturates at 1 once the smaller of the CPU and memory ratios
// reaches FitSaturation times the requirement.
type fitDenominators struct {
	cpu    float64
	memory float64
	disk   float64
}

func newFitDenominators(job JobInput, fitSaturation float64) fitDenominators {
	var out fitDenominators
	if job.Resources.CPUMillis > 0 {
		out.cpu = mul(fitSaturation, float64(job.Resources.CPUMillis))
	}
	if job.Resources.MemoryBytes > 0 {
		out.memory = mul(fitSaturation, float64(job.Resources.MemoryBytes))
	}
	if job.Resources.DiskBytes > 0 {
		out.disk = mul(fitSaturation, float64(job.Resources.DiskBytes))
	}
	return out
}

func fitScore(sys SystemInput, job JobInput, fitSaturation float64) float64 {
	return fitScoreWithDenominators(&sys, &job, fitSaturation, newFitDenominators(job, fitSaturation))
}

func fitScoreWithDenominators(sys *SystemInput, job *JobInput, fitSaturation float64, denominators fitDenominators) float64 {
	if fitSaturation <= 0 {
		return 1
	}
	best := math.Inf(1)
	if job.Resources.CPUMillis > 0 {
		best = min(best, float64(sys.Resources.CPUMillis)/denominators.cpu)
	}
	if job.Resources.MemoryBytes > 0 {
		best = min(best, float64(sys.Resources.MemoryBytes)/denominators.memory)
	}
	if job.Resources.DiskBytes > 0 {
		best = min(best, float64(sys.Resources.DiskBytes)/denominators.disk)
	}
	if math.IsInf(best, 1) {
		return 1
	}
	return clamp01(best)
}

// loadScore is the placement-direction utilization factor. Spread prefers
// emptier systems, binpack prefers fuller ones; both use the same inflight
// share so the scores are mirror images.
func loadScore(sys SystemInput, placement string) float64 {
	return loadScorePtr(&sys, placement)
}

func loadScorePtr(sys *SystemInput, placement string) float64 {
	cap := sys.MaxConcurrency
	if cap <= 0 {
		cap = 1
	}
	util := clamp01(float64(sys.InFlight) / float64(cap))
	if placement == PlacementBinpack {
		return util
	}
	return float64(1) - util
}

// pressureScore is the headroom below the tightest PSI limit; rejected
// systems never reach it because the filter runs first, so this only
// differentiates among systems under every threshold.
func pressureScore(psi PSI, limits PSILimits) float64 {
	worst := ratioBelow(psi.CPUAvg10, limits.CPUAvg10)
	if v := ratioBelow(psi.MemoryAvg10, limits.MemoryAvg10); v > worst {
		worst = v
	}
	if v := ratioBelow(psi.IOAvg10, limits.IOAvg10); v > worst {
		worst = v
	}
	return clamp01(float64(1) - worst)
}

// latencyScore normalizes the peak-EWMA latency tracker against the policy
// saturation point. Cold trackers score optimistically so unexplored systems
// are not pre-emptively starved — the UCB1 bonus then decides the order of
// their first samples.
func latencyScore(st LearnState, saturationMs int64) float64 {
	if saturationMs <= 0 {
		return 1
	}
	if !st.hasOutcome() {
		return 1
	}
	return clamp01(float64(1) - Dequantize(st.LatencyPeakMicro)/float64(saturationMs))
}

// healthScore decays 1/(1+errStreak): one failure halves the factor, and the
// filter independently rejects systems past MaxErrorStreak.
func healthScore(st LearnState) float64 {
	return float64(1) / (float64(max(0, st.ErrStreak)) + 1)
}

// costScore normalizes the cost EWMA against the policy saturation point;
// cold trackers score optimistically for the same exploration reason as
// latency.
func costScore(st LearnState, saturationUnits float64) float64 {
	if saturationUnits <= 0 || !st.hasOutcome() {
		return 1
	}
	return clamp01(float64(1) - Dequantize(st.CostMicro)/saturationUnits)
}

type preparedScorePolicy struct {
	weights     Weights
	denominator float64
	muMicro     int64
}

func prepareScorePolicy(policy PolicyConfig) preparedScorePolicy {
	w := policy.Weights
	// Rescale only when the sum could overflow; preserve ordinary rounding.
	if largest := max(w.Fit, w.Load, w.Pressure, w.Latency, w.Health, w.Cost); largest > math.MaxFloat64/6 {
		w = Weights{
			Fit:      w.Fit / largest,
			Load:     w.Load / largest,
			Pressure: w.Pressure / largest,
			Latency:  w.Latency / largest,
			Health:   w.Health / largest,
			Cost:     w.Cost / largest,
		}
	}
	return preparedScorePolicy{
		weights:     w,
		denominator: w.Fit + w.Load + w.Pressure + w.Latency + w.Health + w.Cost,
		muMicro:     Quantize(policy.UCB1Mu),
	}
}

// ScorePool evaluates one candidate system deterministically and returns its
// quantized micro score plus the trace breakdown. Ineligible candidates are
// returned with RejectionReasons set and ScoreMicro at the rejection floor so
// ranking can never resurrect them.
//
// The float pipeline uses only correctly rounded IEEE-754 operations with an
// explicit conversion guarding every product (FMA-safe); all transcendentals
// in the exploration bonus are integer fixed-point. The same inputs therefore
// always produce the same score_micro on amd64 and arm64.
func ScorePool(c Candidate, policy PolicyConfig, nowMs int64) ScoredCandidate {
	return scorePool(
		&c.System,
		&c.Job,
		c.TierOffset,
		c.Placement,
		&policy,
		nowMs,
		newFitDenominators(c.Job, policy.FitSaturation),
		lnMicro(c.PoolTotalMicro),
		prepareScorePolicy(policy),
	)
}

func scorePool(
	sys *SystemInput,
	job *JobInput,
	tierOffset int,
	placement string,
	policy *PolicyConfig,
	nowMs int64,
	denominators fitDenominators,
	poolLogMicro int64,
	prepared preparedScorePolicy,
) ScoredCandidate {
	fit := fitScoreWithDenominators(sys, job, policy.FitSaturation, denominators)
	load := loadScorePtr(sys, placement)
	pressure := pressureScore(sys.PSI, policy.PSILimits)
	latency := latencyScore(sys.Learn, policy.LatencySaturationMs)
	health := healthScore(sys.Learn)
	cost := costScore(sys.Learn, policy.CostSaturationUnits)
	w := prepared.weights
	numerator := mul(w.Fit, fit)
	numerator += mul(w.Load, load)
	numerator += mul(w.Pressure, pressure)
	numerator += mul(w.Latency, latency)
	numerator += mul(w.Health, health)
	numerator += mul(w.Cost, cost)
	var base float64
	if prepared.denominator > 0 {
		base = numerator / prepared.denominator
	}
	bonus := ucb1BonusMicroForLog(sys.Learn.AssignmentsMicro, poolLogMicro, prepared.muMicro)
	penalty := mul(policy.TierHysteresis, float64(max(0, tierOffset)))
	out := ScoredCandidate{
		SystemID:  sys.ID,
		BudgetRef: sys.BudgetRef,
		Tier:      sys.Tier,
		Subscores: Subscores{
			Fit:         ScoreMicro(fit),
			Load:        ScoreMicro(load),
			Pressure:    ScoreMicro(pressure),
			Latency:     ScoreMicro(latency),
			Health:      ScoreMicro(health),
			Cost:        ScoreMicro(cost),
			Exploration: bonus,
			TierPenalty: ScoreMicro(penalty),
			Base:        ScoreMicro(base),
		},
	}
	if reasons := filterReasons(sys, job, policy, nowMs); len(reasons) > 0 {
		out.RejectionReasons = reasons
		out.ScoreMicro = rejectedScoreMicro
		return out
	}
	// Single rounding boundary (AGENTS.md §4.1): the final float score
	// base+bonus-penalty is quantized exactly once. Bonus stays in the float
	// pipeline as Dequantize(bonus) so no integer addition happens after
	// rounding; Quantize clamps the saturated ±int64 edges.
	score := ScoreMicro(base + Dequantize(bonus) - penalty)
	out.ScoreMicro = max(rejectedScoreMicro+1, score)
	return out
}

// lessRanked is the total order used for every ranked list: higher score
// first, ties broken by ascending system ID — the deterministic tie-break the
// spec requires so equal scores resolve identically everywhere.
func compareRanked(a, b ScoredCandidate) int {
	if a.ScoreMicro != b.ScoreMicro {
		if a.ScoreMicro > b.ScoreMicro {
			return -1
		}
		return 1
	}
	if a.SystemID != b.SystemID {
		if a.SystemID < b.SystemID {
			return -1
		}
		return 1
	}
	return 0
}

func lessRanked(a, b ScoredCandidate) bool {
	return compareRanked(a, b) < 0
}

const stackRankLimit = 128

type rankKey struct {
	scoreMicro int64
	index      int
}

// sortEvaluated sorts evaluated candidates in-place by descending ScoreMicro,
// ascending SystemID, and ascending Tier. Sorting compact 16-byte keys and
// permuting once avoids copying 144-byte ScoredCandidate values on every
// comparison and swap while staying stack-backed for pools up to 128 systems.
func sortEvaluated(evaluated []ScoredCandidate) {
	if len(evaluated) < 2 {
		return
	}
	var stackKeys [stackRankLimit]rankKey
	var keys []rankKey
	if len(evaluated) <= stackRankLimit {
		keys = stackKeys[:len(evaluated)]
	} else {
		keys = make([]rankKey, len(evaluated))
	}
	for i := range evaluated {
		keys[i] = rankKey{scoreMicro: evaluated[i].ScoreMicro, index: i}
	}
	slices.SortFunc(keys, func(a, b rankKey) int {
		if c := cmp.Compare(b.scoreMicro, a.scoreMicro); c != 0 {
			return c
		}
		if c := cmp.Compare(evaluated[a.index].SystemID, evaluated[b.index].SystemID); c != 0 {
			return c
		}
		return cmp.Compare(evaluated[a.index].Tier, evaluated[b.index].Tier)
	})
	permuteEvaluated(evaluated, keys)
}

func permuteEvaluated(evaluated []ScoredCandidate, keys []rankKey) {
	for i := range keys {
		src := keys[i].index
		if src < 0 || src == i {
			keys[i].index = -1
			continue
		}
		saved := evaluated[i]
		for cur := i; ; {
			next := keys[cur].index
			keys[cur].index = -1
			if next == i {
				evaluated[cur] = saved
				break
			}
			evaluated[cur] = evaluated[next]
			cur = next
		}
	}
}
