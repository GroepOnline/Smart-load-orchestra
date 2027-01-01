package ilb

import (
	"math"
	"math/bits"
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

// loadScorePtr is the placement-direction utilization factor. Spread prefers
// emptier systems, binpack prefers fuller ones; both use the same inflight
// share so the scores are mirror images.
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

// cacheWarmthScore converts the EWMA cache hit ratio into [0,1]. Cold trackers
// score optimistically so unexplored systems are not starved.
func cacheWarmthScore(st LearnState) float64 {
	if !st.HasCacheOutcome {
		return 1
	}
	return clamp01(Dequantize(st.CacheHitRatioMicro))
}

// warmImageScore returns 1 when the job requests a pinned container image
// digest that is already present in the candidate system's warm cache, and 0
// otherwise.
func warmImageScore(sys *SystemInput, job *JobInput) float64 {
	if job.RequiredImageDigest == "" || len(sys.CachedImageDigests) == 0 {
		return 0
	}
	if slices.Contains(sys.CachedImageDigests, job.RequiredImageDigest) {
		return 1
	}
	return 0
}

type preparedScorePolicy struct {
	weights     Weights
	denominator float64
	muMicro     int64
}

func prepareScorePolicy(policy PolicyConfig) preparedScorePolicy {
	w := policy.Weights
	// Rescale only when the sum could overflow; preserve ordinary rounding.
	if largest := max(w.Fit, w.Load, w.Pressure, w.Latency, w.Health, w.Cost, w.CacheWarmth, w.WarmImage); largest > math.MaxFloat64/8 {
		w = Weights{
			Fit:         w.Fit / largest,
			Load:        w.Load / largest,
			Pressure:    w.Pressure / largest,
			Latency:     w.Latency / largest,
			Health:      w.Health / largest,
			Cost:        w.Cost / largest,
			CacheWarmth: w.CacheWarmth / largest,
			WarmImage:   w.WarmImage / largest,
		}
	}
	return preparedScorePolicy{
		weights:     w,
		denominator: w.Fit + w.Load + w.Pressure + w.Latency + w.Health + w.Cost + w.CacheWarmth + w.WarmImage,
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
	var out ScoredCandidate
	var filterPrep preparedJobFilter
	filterPrep.init(&c.Job)
	scorePoolInto(
		&out, &c.System, &c.Job, c.TierOffset, c.Placement, &policy, nowMs,
		newFitDenominators(c.Job, policy.FitSaturation), lnMicro(c.PoolTotalMicro),
		prepareScorePolicy(policy), &filterPrep, nil,
	)
	return out
}

func scorePoolInto(
	out *ScoredCandidate, sys *SystemInput, job *JobInput,
	tierOffset int, placement string, policy *PolicyConfig, nowMs int64,
	denominators fitDenominators, poolLogMicro int64, prepared preparedScorePolicy,
	filterPrep *preparedJobFilter, slab *reasonSlab,
) {
	fit := fitScoreWithDenominators(sys, job, policy.FitSaturation, denominators)
	load := loadScorePtr(sys, placement)
	pressure := pressureScore(sys.PSI, policy.PSILimits)
	latency := latencyScore(sys.Learn, policy.LatencySaturationMs)
	health := healthScore(sys.Learn)
	cost := costScore(sys.Learn, policy.CostSaturationUnits)
	cacheWarmth := cacheWarmthScore(sys.Learn)
	w := prepared.weights
	numerator := mul(w.Fit, fit)
	numerator += mul(w.Load, load)
	numerator += mul(w.Pressure, pressure)
	numerator += mul(w.Latency, latency)
	numerator += mul(w.Health, health)
	numerator += mul(w.Cost, cost)
	if w.CacheWarmth > 0 {
		numerator += mul(w.CacheWarmth, cacheWarmth)
	}
	if w.WarmImage > 0 {
		numerator += mul(w.WarmImage, warmImageScore(sys, job))
	}
	var base float64
	if prepared.denominator > 0 {
		base = numerator / prepared.denominator
	}
	bonus := ucb1BonusMicroForLog(sys.Learn.AssignmentsMicro, poolLogMicro, prepared.muMicro)
	penalty := mul(policy.TierHysteresis, float64(max(0, tierOffset)))
	out.SystemID = sys.ID
	out.BudgetRef = sys.BudgetRef
	out.Tier = sys.Tier
	out.Subscores = Subscores{
		Fit:            quantizeNonNeg(fit),
		Load:           quantizeNonNeg(load),
		Pressure:       quantizeNonNeg(pressure),
		Latency:        quantizeNonNeg(latency),
		Health:         quantizeNonNeg(health),
		Cost:           quantizeNonNeg(cost),
		CacheWarmth:    int32(quantizeNonNeg(cacheWarmth)), //nolint:gosec // cacheWarmth is clamped to [0,1], quantized value is in [0,1_000_000]
		hasCacheWarmth: w.CacheWarmth > 0,
		Exploration:    bonus,
		TierPenalty:    quantizeNonNeg(penalty),
		Base:           quantizeNonNeg(base),
	}
	if reasons := filterReasonsWithPrep(sys, job, policy, nowMs, filterPrep, slab); len(reasons) > 0 {
		out.RejectionReasons = reasons
		out.ScoreMicro = rejectedScoreMicro
		return
	}
	out.RejectionReasons = nil
	// Single rounding boundary (AGENTS.md §4.1): the final float score
	// base+bonus-penalty is quantized exactly once. Bonus stays in the float
	// pipeline as Dequantize(bonus) so no integer addition happens after
	// rounding; Quantize clamps the saturated ±int64 edges.
	score := quantizeNonNeg(base + Dequantize(bonus) - penalty)
	out.ScoreMicro = max(rejectedScoreMicro+1, score)
}

const (
	stackRankLimit      = 128
	insertionSortCutoff = 16
)

type rankKey struct {
	scoreMicro int64
	index      int
}

func rankKeyLess(a, b rankKey, evaluated []ScoredCandidate) bool {
	if a.scoreMicro != b.scoreMicro {
		return a.scoreMicro > b.scoreMicro
	}
	ea := &evaluated[a.index]
	eb := &evaluated[b.index]
	if ea.SystemID != eb.SystemID {
		return ea.SystemID < eb.SystemID
	}
	return ea.Tier < eb.Tier
}

func insertionSortRankKeys(keys []rankKey, evaluated []ScoredCandidate) {
	for i := 1; i < len(keys); i++ {
		cur := keys[i]
		j := i - 1
		for j >= 0 && rankKeyLess(cur, keys[j], evaluated) {
			keys[j+1] = keys[j]
			j--
		}
		keys[j+1] = cur
	}
}

func siftDownRankKeys(keys []rankKey, root, limit int, evaluated []ScoredCandidate) {
	for {
		child := 2*root + 1
		if child >= limit {
			return
		}
		if child+1 < limit && rankKeyLess(keys[child], keys[child+1], evaluated) {
			child++
		}
		if !rankKeyLess(keys[root], keys[child], evaluated) {
			return
		}
		keys[root], keys[child] = keys[child], keys[root]
		root = child
	}
}

func heapSortRankKeys(keys []rankKey, evaluated []ScoredCandidate) {
	n := len(keys)
	for i := n/2 - 1; i >= 0; i-- {
		siftDownRankKeys(keys, i, n, evaluated)
	}
	for i := n - 1; i > 0; i-- {
		keys[0], keys[i] = keys[i], keys[0]
		siftDownRankKeys(keys, 0, i, evaluated)
	}
}

func introSortRankKeys(keys []rankKey, evaluated []ScoredCandidate, maxDepth int) {
	for len(keys) > insertionSortCutoff {
		if maxDepth == 0 {
			heapSortRankKeys(keys, evaluated)
			return
		}
		maxDepth--
		n := len(keys)
		mid := n >> 1
		if rankKeyLess(keys[mid], keys[0], evaluated) {
			keys[0], keys[mid] = keys[mid], keys[0]
		}
		if rankKeyLess(keys[n-1], keys[mid], evaluated) {
			keys[mid], keys[n-1] = keys[n-1], keys[mid]
			if rankKeyLess(keys[mid], keys[0], evaluated) {
				keys[0], keys[mid] = keys[mid], keys[0]
			}
		}
		pivot := keys[mid]
		i, j := 0, n-1
		for {
			for {
				i++
				if !rankKeyLess(keys[i], pivot, evaluated) {
					break
				}
			}
			for {
				j--
				if !rankKeyLess(pivot, keys[j], evaluated) {
					break
				}
			}
			if i >= j {
				break
			}
			keys[i], keys[j] = keys[j], keys[i]
		}
		left := keys[:j+1]
		right := keys[j+1:]
		if len(left) < len(right) {
			introSortRankKeys(left, evaluated, maxDepth)
			keys = right
		} else {
			introSortRankKeys(right, evaluated, maxDepth)
			keys = left
		}
	}
	insertionSortRankKeys(keys, evaluated)
}

// sortEvaluated sorts evaluated candidates in-place by descending ScoreMicro,
// ascending SystemID, and ascending Tier. Sorting compact 16-byte keys with a
// direct inlined introsort and permuting once avoids both closure overhead and
// copying 144-byte ScoredCandidate values on every comparison and swap while
// staying stack-backed for pools up to 128 systems.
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
	introSortRankKeys(keys, evaluated, 2*bits.Len(uint(len(keys))))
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
