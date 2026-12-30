package ilb

import (
	"cmp"
	"slices"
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
	for i, c := range candidates {
		eff, waitMs := EffectivePriority(c.Priority, c.EnqueuedAtMs, nowMs, cfg)
		ranked[i] = RankedBacklogCandidate{
			BacklogCandidate:  c,
			WaitMs:            waitMs,
			EffectivePriority: eff,
			FairShareScore:    fairShareScoreMicro(eff, max(int64(0), c.TenantInFlight)),
		}
	}
	slices.SortStableFunc(ranked, compareRankedBacklog)
	for i := range ranked {
		ranked[i].Rank = i + 1
	}
	return ranked
}

func compareRankedBacklog(a, b RankedBacklogCandidate) int {
	if c := cmp.Compare(b.FairShareScore, a.FairShareScore); c != 0 {
		return c
	}
	if c := cmp.Compare(b.EffectivePriority, a.EffectivePriority); c != 0 {
		return c
	}
	if a.FrontOfTier != b.FrontOfTier {
		if a.FrontOfTier {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(a.TenantInFlight, b.TenantInFlight); c != 0 {
		return c
	}
	if c := cmp.Compare(a.EnqueuedAtMs, b.EnqueuedAtMs); c != 0 {
		return c
	}
	return cmp.Compare(a.JobID, b.JobID)
}
