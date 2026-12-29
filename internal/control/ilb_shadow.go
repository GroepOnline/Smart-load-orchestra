package control

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func cloneScheduleInput(in ilb.ScheduleInput) ilb.ScheduleInput {
	out := in
	if in.Job.RequiredCapabilities != nil {
		out.Job.RequiredCapabilities = slices.Clone(in.Job.RequiredCapabilities)
	}
	if in.Job.RequiredToolchains != nil {
		out.Job.RequiredToolchains = make([]ilb.ToolchainRequirementInput, len(in.Job.RequiredToolchains))
		for i, req := range in.Job.RequiredToolchains {
			req.Components = slices.Clone(req.Components)
			out.Job.RequiredToolchains[i] = req
		}
	}
	if in.Rule.AllowedIsolation != nil {
		out.Rule.AllowedIsolation = slices.Clone(in.Rule.AllowedIsolation)
	}
	if in.Pool.Tiers != nil {
		out.Pool.Tiers = slices.Clone(in.Pool.Tiers)
	}
	if in.Systems != nil {
		out.Systems = make([]ilb.SystemInput, len(in.Systems))
		for i, sys := range in.Systems {
			sys.SupportedIsolation = slices.Clone(sys.SupportedIsolation)
			sys.HandoffModes = slices.Clone(sys.HandoffModes)
			sys.Capabilities = slices.Clone(sys.Capabilities)
			out.Systems[i] = sys
		}
	}
	return out
}

func shadowExceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

func (s *Service) runShadowScheduleSafe(shadowSched ilb.Scheduler, in ilb.ScheduleInput) (dec ilb.Decision, panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			dec = ilb.Decision{}
			err = nil
		}
	}()
	if hookPtr := s.scheduler.shadowHook.Load(); hookPtr != nil && *hookPtr != nil {
		dec, err = (*hookPtr)(shadowSched, in)
		return dec, false, err
	}
	dec, err = shadowSched.Schedule(in)
	return dec, false, err
}

// evaluateShadow runs the staged shadow scheduler side-by-side with live
// placement without mutating live dispatch state. Panics, errors, or latency
// spikes are captured in atomic telemetry counters and never block or alter
// live placement.
func (s *Service) evaluateShadow(ctx context.Context, snap *schedulerSnapshot, in ilb.ScheduleInput, liveDec ilb.Decision, liveErr error) {
	if snap == nil || snap.shadow == nil {
		return
	}
	cloned := cloneScheduleInput(in)
	started := time.Now()
	shadowDec, panicked, shadowErr := s.runShadowScheduleSafe(*snap.shadow, cloned)
	elapsedNs := time.Since(started).Nanoseconds()

	metrics := &s.scheduler.metrics
	metrics.evaluations.Add(1)
	metrics.recordDuration(elapsedNs)
	if threshold := s.scheduler.latencySpikeThreshold.Load(); threshold > 0 && elapsedNs > threshold {
		metrics.latencySpikes.Add(1)
	}
	if panicked {
		metrics.panics.Add(1)
		slog.WarnContext(ctx, "control: shadow ILB scheduler panicked; live placement unaffected",
			"job_id", in.Job.ID, "pool_id", in.Job.PoolID)
		return
	}
	if shadowErr != nil {
		metrics.errors.Add(1)
		s.emitShadowTelemetryBestEffort(ctx, in.Job.ID, in.Job.PoolID, liveDec.Chosen.SystemID, "", liveErr == nil, true, false, elapsedNs)
		return
	}

	safetyViolation := false
	if shadowDec.Chosen.SystemID != "" {
		safetyViolation = s.checkShadowSafety(cloned.Systems, shadowDec.Chosen.SystemID, snap.activePolicy.PSILimits)
	}
	diverged := liveErr != nil || liveDec.Chosen.SystemID != shadowDec.Chosen.SystemID
	if diverged {
		metrics.divergences.Add(1)
	} else {
		metrics.agreements.Add(1)
	}
	s.emitShadowTelemetryBestEffort(ctx, in.Job.ID, in.Job.PoolID, liveDec.Chosen.SystemID, shadowDec.Chosen.SystemID, diverged, false, safetyViolation, elapsedNs)
}

func (s *Service) checkShadowSafety(systems []ilb.SystemInput, chosenID string, activeLimits ilb.PSILimits) bool {
	violated := false
	for i := range systems {
		if systems[i].ID != chosenID {
			continue
		}
		if systems[i].Status != ilb.StatusOnline {
			s.scheduler.metrics.offlineViolations.Add(1)
			violated = true
		}
		if shadowExceedsPSILimits(systems[i].PSI, activeLimits) {
			s.scheduler.metrics.psiViolations.Add(1)
			violated = true
		}
		return violated
	}
	return violated
}

func (s *Service) emitShadowTelemetryBestEffort(
	ctx context.Context,
	jobID, poolID, liveSysID, shadowSysID string,
	diverged, hadErr, safetyViolation bool,
	durationNs int64,
) {
	if s.deps.Outbox == nil {
		return
	}
	var toSys *string
	if shadowSysID != "" {
		toSys = &shadowSysID
	}
	_ = s.emitEvent(ctx, "ilb.shadow.evaluated", jobID, nil, toSys, map[string]any{
		"job_id":            jobID,
		"pool_id":           poolID,
		"live_system_id":    liveSysID,
		"shadow_system_id":  shadowSysID,
		"diverged":          diverged,
		"shadow_error":      hadErr,
		"safety_violation":  safetyViolation,
		"shadow_duration_ns": durationNs,
	})
}
