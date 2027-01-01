package ilb

import (
	"math/bits"
)

// BacklogOrderConfig parameterizes deterministic backlog effective-priority
// aging and tenant fair-share ranking.
type BacklogOrderConfig struct {
	// AgeStepMs is the wait duration that earns +1 effective priority point.
	// Zero disables aging.
	AgeStepMs int64
	// MaxAgeBoost caps the wait-time priority boost so aging prevents
	// starvation without inverting extreme priority tiers unboundedly.
	MaxAgeBoost int64
}

// BacklogCandidate represents one queued job eligible for fair-share dispatch.
type BacklogCandidate struct {
	JobID          string
	TenantID       string
	Priority       int64
	EnqueuedAtMs   int64
	TenantInFlight int64
	FrontOfTier    bool
}

// RankedBacklogCandidate is a BacklogCandidate annotated with its computed
// effective priority, wait time, and deterministic fair-share sort key.
type RankedBacklogCandidate struct {
	BacklogCandidate
	WaitMs            int64
	EffectivePriority int64
	FairShareScore    int64
	Rank              int
}

const fairShareScale = 1_000_000

// EffectivePriority computes job priority plus bounded wait-time aging.
func EffectivePriority(priority, enqueuedAtMs, nowMs int64, cfg BacklogOrderConfig) (effective, waitMs int64) {
	if nowMs > enqueuedAtMs && enqueuedAtMs > 0 {
		waitMs = nowMs - enqueuedAtMs
	}
	boost := int64(0)
	if cfg.AgeStepMs > 0 && cfg.MaxAgeBoost > 0 && waitMs > 0 {
		boost = min(waitMs/cfg.AgeStepMs, cfg.MaxAgeBoost)
	}
	return priority + boost, waitMs
}

// fairShareScoreMicro computes a deterministic fixed-point fair-share score
// weighted inversely by (1 + tenantInFlight). Higher effective priority tiers
// dominate, while within comparable priority tiers tenants with fewer active
// jobs in the pool rank ahead of noisy tenants.
func fairShareScoreMicro(effectivePriority, tenantInFlight int64) int64 {
	denom := max(int64(1), tenantInFlight+1)
	if effectivePriority >= 0 {
		return ((effectivePriority + 1) * fairShareScale) / denom
	}
	// Preserve ordering for negative priorities while still rewarding lower in-flight share.
	return effectivePriority*fairShareScale - tenantInFlight
}

// OrderBacklogCandidates deterministically ranks queued jobs by effective
// priority, tenant fair-share weight, front-of-tier preemption status, enqueue
// timestamp, and job ID.
func OrderBacklogCandidates(candidates []BacklogCandidate, cfg BacklogOrderConfig, nowMs int64) []RankedBacklogCandidate {
	if len(candidates) == 0 {
		return nil
	}
	ranked := make([]RankedBacklogCandidate, len(candidates))
	for i := range candidates {
		c := &candidates[i]
		eff, waitMs := EffectivePriority(c.Priority, c.EnqueuedAtMs, nowMs, cfg)
		ranked[i] = RankedBacklogCandidate{
			BacklogCandidate:  *c,
			WaitMs:            waitMs,
			EffectivePriority: eff,
			FairShareScore:    fairShareScoreMicro(eff, max(int64(0), c.TenantInFlight)),
		}
	}
	sortRankedBacklog(ranked)
	for i := range ranked {
		ranked[i].Rank = i + 1
	}
	return ranked
}

type backlogRankKey struct {
	score int64
	index int
}

func backlogRankKeyLess(a, b backlogRankKey, ranked []RankedBacklogCandidate) bool {
	if a.score != b.score {
		return a.score > b.score
	}
	return backlogTieBreakLess(&ranked[a.index], &ranked[b.index], a.index, b.index)
}

func backlogTieBreakLess(ea, eb *RankedBacklogCandidate, idxA, idxB int) bool {
	if ea.EffectivePriority != eb.EffectivePriority {
		return ea.EffectivePriority > eb.EffectivePriority
	}
	if ea.FrontOfTier != eb.FrontOfTier {
		return ea.FrontOfTier
	}
	if ea.TenantInFlight != eb.TenantInFlight {
		return ea.TenantInFlight < eb.TenantInFlight
	}
	if ea.EnqueuedAtMs != eb.EnqueuedAtMs {
		return ea.EnqueuedAtMs < eb.EnqueuedAtMs
	}
	if ea.JobID != eb.JobID {
		return ea.JobID < eb.JobID
	}
	return idxA < idxB
}

func insertionSortBacklogKeys(keys []backlogRankKey, ranked []RankedBacklogCandidate) {
	for i := 1; i < len(keys); i++ {
		cur := keys[i]
		j := i - 1
		for j >= 0 && backlogRankKeyLess(cur, keys[j], ranked) {
			keys[j+1] = keys[j]
			j--
		}
		keys[j+1] = cur
	}
}

func siftDownBacklogKeys(keys []backlogRankKey, root, limit int, ranked []RankedBacklogCandidate) {
	for {
		child := 2*root + 1
		if child >= limit {
			return
		}
		if child+1 < limit && backlogRankKeyLess(keys[child], keys[child+1], ranked) {
			child++
		}
		if !backlogRankKeyLess(keys[root], keys[child], ranked) {
			return
		}
		keys[root], keys[child] = keys[child], keys[root]
		root = child
	}
}

func heapSortBacklogKeys(keys []backlogRankKey, ranked []RankedBacklogCandidate) {
	n := len(keys)
	for i := n/2 - 1; i >= 0; i-- {
		siftDownBacklogKeys(keys, i, n, ranked)
	}
	for i := n - 1; i > 0; i-- {
		keys[0], keys[i] = keys[i], keys[0]
		siftDownBacklogKeys(keys, 0, i, ranked)
	}
}

func partitionBacklogKeys(keys []backlogRankKey, ranked []RankedBacklogCandidate) int {
	n := len(keys)
	mid := n >> 1
	if backlogRankKeyLess(keys[mid], keys[0], ranked) {
		keys[0], keys[mid] = keys[mid], keys[0]
	}
	if backlogRankKeyLess(keys[n-1], keys[mid], ranked) {
		keys[mid], keys[n-1] = keys[n-1], keys[mid]
		if backlogRankKeyLess(keys[mid], keys[0], ranked) {
			keys[0], keys[mid] = keys[mid], keys[0]
		}
	}
	pivot := keys[mid]
	i, j := 0, n-1
	for {
		for {
			i++
			if !backlogRankKeyLess(keys[i], pivot, ranked) {
				break
			}
		}
		for {
			j--
			if !backlogRankKeyLess(pivot, keys[j], ranked) {
				break
			}
		}
		if i >= j {
			return j
		}
		keys[i], keys[j] = keys[j], keys[i]
	}
}

func introSortBacklogKeys(keys []backlogRankKey, ranked []RankedBacklogCandidate, maxDepth int) {
	for len(keys) > insertionSortCutoff {
		if maxDepth == 0 {
			heapSortBacklogKeys(keys, ranked)
			return
		}
		maxDepth--
		j := partitionBacklogKeys(keys, ranked)
		left := keys[:j+1]
		right := keys[j+1:]
		if len(left) < len(right) {
			introSortBacklogKeys(left, ranked, maxDepth)
			keys = right
		} else {
			introSortBacklogKeys(right, ranked, maxDepth)
			keys = left
		}
	}
	insertionSortBacklogKeys(keys, ranked)
}

const backlogStackRankLimit = 256

func sortRankedBacklog(ranked []RankedBacklogCandidate) {
	if len(ranked) < 2 {
		return
	}
	var stackKeys [backlogStackRankLimit]backlogRankKey
	var keys []backlogRankKey
	if len(ranked) <= backlogStackRankLimit {
		keys = stackKeys[:len(ranked)]
	} else {
		keys = make([]backlogRankKey, len(ranked))
	}
	for i := range ranked {
		keys[i] = backlogRankKey{score: ranked[i].FairShareScore, index: i}
	}
	introSortBacklogKeys(keys, ranked, 2*bits.Len(uint(len(keys))))
	permuteRankedBacklog(ranked, keys)
}

func permuteRankedBacklog(ranked []RankedBacklogCandidate, keys []backlogRankKey) {
	for i := range keys {
		src := keys[i].index
		if src < 0 || src == i {
			keys[i].index = -1
			continue
		}
		saved := ranked[i]
		for cur := i; ; {
			next := keys[cur].index
			keys[cur].index = -1
			if next == i {
				ranked[cur] = saved
				break
			}
			ranked[cur] = ranked[next]
			cur = next
		}
	}
}
