package ilb

import (
	"cmp"
	"slices"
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

// SelectPreemptionVictim deterministically selects the lowest-priority
// preemptible active attempt when Rule.Preemption is enabled.
func SelectPreemptionVictim(in PreemptionInput) (PreemptionVictim, bool) {
	if !in.Rule.Preemption || len(in.ActiveAttempts) == 0 {
		return PreemptionVictim{}, false
	}
	eligible := make([]ActiveAttemptCandidate, 0, len(in.ActiveAttempts))
	for _, cand := range in.ActiveAttempts {
		if !isPreemptibleCandidate(cand, in) {
			continue
		}
		eligible = append(eligible, cand)
	}
	if len(eligible) == 0 {
		return PreemptionVictim{}, false
	}
	slices.SortStableFunc(eligible, comparePreemptionCandidates)
	chosen := eligible[0]
	return PreemptionVictim{
		AttemptID:       chosen.AttemptID,
		JobID:           chosen.JobID,
		SystemID:        chosen.SystemID,
		TenantID:        chosen.TenantID,
		Priority:        chosen.Priority,
		PreemptionCount: chosen.PreemptionCount,
		StartedAtMs:     chosen.StartedAtMs,
	}, true
}

func isPreemptibleCandidate(cand ActiveAttemptCandidate, in PreemptionInput) bool {
	if cand.AttemptID == "" || cand.JobID == "" || cand.JobID == in.Incoming.ID {
		return false
	}
	if cand.AlreadyCancelling {
		return false
	}
	if cand.HandoffMode == HandoffCD {
		return false
	}
	if cand.Priority >= in.Incoming.Priority {
		return false
	}
	if in.MaxPreemptionsPerJob > 0 && cand.PreemptionCount >= in.MaxPreemptionsPerJob {
		return false
	}
	if in.MinRuntimeGraceMs > 0 && cand.StartedAtMs > 0 && in.NowMs-cand.StartedAtMs < in.MinRuntimeGraceMs {
		return false
	}
	if len(in.EligibleSystemIDs) > 0 && !in.EligibleSystemIDs[cand.SystemID] {
		return false
	}
	return true
}

func comparePreemptionCandidates(a, b ActiveAttemptCandidate) int {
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
