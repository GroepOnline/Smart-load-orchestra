package control

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"log/slog"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type ilbPlacementResult struct {
	decision     ilb.Decision
	policyRole   string
	policyDigest string
	policyEpoch  int64
}

func canaryBucketForJob(jobID string) int {
	sum := sha256.Sum256([]byte(jobID))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

const ilbCanaryRolloutFlagKey = "orchestra_ilb_canary_enabled"

// placeJobWithILB executes deterministic weighted canary routing with fail-closed
// isolation: any canary error or panic is counted in Valkey and falls back to the
// active scheduler so live job placement is never disrupted by a bad candidate.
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
		recordActivePlacementMetrics(ctx, s, state, in, dec, schedErr)
	}
	if schedErr != nil {
		return ilbPlacementResult{}, translateError(schedErr)
	}
	if dec.Chosen.SystemID == "" {
		return ilbPlacementResult{}, conflict(ErrCodeStateConflict, "live dispatch selected no system", nil)
	}
	return ilbPlacementResult{
		decision:     dec,
		policyRole:   ilbPolicyRoleActive,
		policyDigest: state.activeDigest,
		policyEpoch:  state.epochs.active,
	}, nil
}

func (s *ilbPolicyService) tryCanaryPlacement(ctx context.Context, state *ilbSchedulerState, in ilb.ScheduleInput) (ilbPlacementResult, bool) {
	canarySched := *state.shadow
	canaryIn := cloneScheduleInputForShadow(in)
	deltas := map[string]int64{"canary_observations": 1}

	var (
		dec      ilb.Decision
		schedErr error
		panicked bool
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
				deltas["canary_panics"] = 1
				slog.WarnContext(ctx, "control: canary scheduler panicked; falling back to active scheduler", "panic", rec, "job_id", in.Job.ID)
			}
		}()
		dec, schedErr = canarySched.Schedule(canaryIn)
	}()

	if panicked {
		s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)
		return ilbPlacementResult{}, false
	}
	if schedErr != nil || dec.Chosen.SystemID == "" {
		deltas["canary_errors"] = 1
		s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)
		slog.WarnContext(ctx, "control: canary scheduler failed; falling back to active scheduler", "error", schedErr, "job_id", in.Job.ID)
		return ilbPlacementResult{}, false
	}
	offline, psi := checkShadowSafety(canarySched.Policy().PSILimits, canaryIn.Systems, dec, nil)
	if offline {
		deltas["canary_offline_assigns"] = 1
	}
	if psi {
		deltas["canary_psi_assigns"] = 1
	}
	s.recordILBCounters(ctx, state.shadowDigest, state.epochs.shadow, deltas)
	return ilbPlacementResult{
		decision:     dec,
		policyRole:   ilbPolicyRoleCanary,
		policyDigest: state.shadowDigest,
		policyEpoch:  state.epochs.shadow,
	}, true
}

func recordActivePlacementMetrics(ctx context.Context, s *ilbPolicyService, state *ilbSchedulerState, in ilb.ScheduleInput, dec ilb.Decision, schedErr error) {
	deltas := map[string]int64{"active_observations": 1}
	if schedErr != nil || dec.Chosen.SystemID == "" {
		deltas["active_errors"] = 1
	} else {
		offline, psi := checkShadowSafety(state.active.Policy().PSILimits, in.Systems, dec, nil)
		if offline {
			deltas["active_offline_assigns"] = 1
		}
		if psi {
			deltas["active_psi_assigns"] = 1
		}
	}
	s.recordILBCounters(ctx, state.activeDigest, state.epochs.active, deltas)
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
