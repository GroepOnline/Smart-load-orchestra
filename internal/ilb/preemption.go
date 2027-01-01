package ilb

import (
	"cmp"
)

// ActiveAttemptCandidate describes one live attempt in the target pool that may
// be considered for graceful preemption.
type ActiveAttemptCandidate struct {
	AttemptID         string
	JobID             string
	SystemID          string
	TenantID          string
	Priority          int64
	HandoffMode       string
	StartedAtMs       int64
	PreemptionCount   int64
	AlreadyCancelling bool
}

// PreemptionInput bundles the incoming high-priority job, matched rule, active
// attempts in the pool, and preemption guardrails.
type PreemptionInput struct {
	Incoming             JobInput
	Rule                 RuleInput
	ActiveAttempts       []ActiveAttemptCandidate
	EligibleSystemIDs    map[string]bool
	MaxPreemptionsPerJob int64
	MinRuntimeGraceMs    int64
	NowMs                int64
}

// PreemptionVictim identifies the selected victim attempt to gracefully cancel.
type PreemptionVictim struct {
	AttemptID       string
	JobID           string
	SystemID        string
	TenantID        string
	Priority        int64
	PreemptionCount int64
	StartedAtMs     int64
}

// EligiblePreemptionSystemIDs returns the set of system IDs in systems that
// satisfy static placement fit for job (online status, pool membership when
// specified, isolation class, handoff mode, capabilities, toolchains, and node
// resources) while ignoring transient at_capacity saturation.
func EligiblePreemptionSystemIDs(job JobInput, systems []SystemInput) map[string]bool {
	if len(systems) == 0 {
		return map[string]bool{}
	}
	var prep preparedJobFilter
	prep.init(&job)
	var stackIDs [stackRankLimit]string
	matched := stackIDs[:0]
	for i := range systems {
		sys := &systems[i]
		if sys.ID == "" {
			continue
		}
		if job.PoolID != "" && sys.PoolID != job.PoolID {
			continue
		}
		if systemSatisfiesStaticFit(sys, &job, &prep) {
			matched = append(matched, sys.ID)
		}
	}
	if len(matched) == 0 {
		return map[string]bool{}
	}
	eligible := make(map[string]bool, len(matched))
	for _, id := range matched {
		eligible[id] = true
	}
	return eligible
}

// SelectPreemptionVictim deterministically selects the lowest-priority
// preemptible active attempt when Rule.Preemption is enabled and the victim
// runs on an explicitly eligible system.
func SelectPreemptionVictim(in PreemptionInput) (PreemptionVictim, bool) {
	if !in.Rule.Preemption || len(in.ActiveAttempts) == 0 || len(in.EligibleSystemIDs) == 0 {
		return PreemptionVictim{}, false
	}
	if in.Incoming.RequiredIsolation != "" && len(in.Rule.AllowedIsolation) > 0 &&
		!contains(in.Rule.AllowedIsolation, in.Incoming.RequiredIsolation) {
		return PreemptionVictim{}, false
	}
	var best *ActiveAttemptCandidate
	for i := range in.ActiveAttempts {
		cand := &in.ActiveAttempts[i]
		if !isPreemptibleCandidateGuard(cand, &in) {
			continue
		}
		if best != nil && comparePreemptionCandidatePtrs(cand, best) >= 0 {
			continue
		}
		if !in.EligibleSystemIDs[cand.SystemID] {
			continue
		}
		best = cand
	}
	if best == nil {
		return PreemptionVictim{}, false
	}
	return PreemptionVictim{
		AttemptID:       best.AttemptID,
		JobID:           best.JobID,
		SystemID:        best.SystemID,
		TenantID:        best.TenantID,
		Priority:        best.Priority,
		PreemptionCount: best.PreemptionCount,
		StartedAtMs:     best.StartedAtMs,
	}, true
}

func isPreemptibleCandidateGuard(cand *ActiveAttemptCandidate, in *PreemptionInput) bool {
	if cand.AlreadyCancelling || cand.Priority >= in.Incoming.Priority {
		return false
	}
	if cand.AttemptID == "" || cand.JobID == "" || cand.JobID == in.Incoming.ID {
		return false
	}
	if cand.HandoffMode == HandoffCD {
		return false
	}
	if in.MaxPreemptionsPerJob > 0 && cand.PreemptionCount >= in.MaxPreemptionsPerJob {
		return false
	}
	if in.MinRuntimeGraceMs > 0 && cand.StartedAtMs > 0 && in.NowMs-cand.StartedAtMs < in.MinRuntimeGraceMs {
		return false
	}
	return true
}

func comparePreemptionCandidatePtrs(a, b *ActiveAttemptCandidate) int {
	if c := cmp.Compare(a.Priority, b.Priority); c != 0 {
		return c
	}
	if c := cmp.Compare(a.PreemptionCount, b.PreemptionCount); c != 0 {
		return c
	}
	// Prefer youngest running attempt to minimize wasted work.
	if c := cmp.Compare(b.StartedAtMs, a.StartedAtMs); c != 0 {
		return c
	}
	return cmp.Compare(a.AttemptID, b.AttemptID)
}
