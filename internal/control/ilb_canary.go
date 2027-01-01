package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/ilbpolicy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type ilbPlacementResult struct {
	decision     ilb.Decision
	policyRole   string
	policyDigest string
	policyEpoch  int64
}

func canaryBucketForJob(jobID string) int { return ilbpolicy.CanaryBucketForJob(jobID) }

const ilbCanaryRolloutFlagKey = "orchestra_ilb_canary_enabled"

// placeJobWithILB executes deterministic weighted canary routing with fail-closed isolation.
func (s *ilbPolicyService) placeJobWithILB(ctx context.Context, jobID string, in ilb.ScheduleInput) (ilbPlacementResult, error) {
	state := s.ilbState.Load()
	if state.shadow != nil && state.canaryWeightPct > 0 && canaryBucketForJob(jobID) < state.canaryWeightPct {
		canaryEnabled := true
		if s.svc != nil && s.svc.deps.FeatureFlags != nil {
			canaryEnabled = s.svc.deps.FeatureFlags.EvaluateBoolFlag(ilbCanaryRolloutFlagKey, jobID, true)
		}
		if canaryEnabled {
			if res, ok := s.tryCanaryPlacement(ctx, state, in); ok {
				return res, nil
			}
		}
	}
	dec, schedErr := state.active.Schedule(in)
	if state.shadow != nil {
		s.evaluateShadow(ctx, state, in, dec, schedErr)
	}
	if state.previous != nil || state.sloGuardrails.Enabled {
		deltas := ilbpolicy.BuildActiveDeltas(state.active.Policy().PSILimits, in.Systems, dec, schedErr)
		s.recordILBCounters(ctx, state.activeDigest, state.epochs.active, deltas)
	}
	if schedErr != nil {
		return ilbPlacementResult{}, translateError(schedErr)
	}
	if dec.Chosen.SystemID == "" {
		return ilbPlacementResult{}, conflict(ErrCodeStateConflict, "live dispatch selected no system", nil)
	}
	return ilbPlacementResult{decision: dec, policyRole: ilbPolicyRoleActive, policyDigest: state.activeDigest, policyEpoch: state.epochs.active}, nil
}

func (s *ilbPolicyService) tryCanaryPlacement(ctx context.Context, state *ilbSchedulerState, in ilb.ScheduleInput) (ilbPlacementResult, bool) {
	dec, deltas, ok := ilbpolicy.EvalCanary(ctx, *state.shadow, in)
	s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)
	if !ok {
		return ilbPlacementResult{}, false
	}
	return ilbPlacementResult{decision: dec, policyRole: ilbPolicyRoleCanary, policyDigest: state.shadowDigest, policyEpoch: state.epochs.shadow}, true
}

func (s *ilbPolicyService) recordDispatchFailoverMetric(ctx context.Context, role, digest string, epoch int64) {
	if digest == "" {
		return
	}
	field := "active_failovers"
	if role == ilbPolicyRoleCanary {
		field = "canary_failovers"
	}
	s.recordILBCounters(ctx, digest, epoch, map[string]int64{field: 1})
}
