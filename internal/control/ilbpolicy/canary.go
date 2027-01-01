package ilbpolicy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"log/slog"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// CanaryBucketForJob deterministically hashes jobID into [0, 99].
func CanaryBucketForJob(jobID string) int {
	sum := sha256.Sum256([]byte(jobID))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

// ShadowEvalOutcome captures the side-by-side shadow evaluation result and counter deltas.
type ShadowEvalOutcome struct {
	ShadowSystemID string
	Deltas         map[string]int64
	Panicked       bool
	Diverged       bool
	ShadowError    bool
	OfflineBreach  bool
	PSIBreach      bool
}

// EvalShadow runs a shadow scheduler side by side with a live decision, recovering panics.
func EvalShadow(ctx context.Context, shadowSched ilb.Scheduler, in ilb.ScheduleInput, liveDec ilb.Decision, liveErr error) ShadowEvalOutcome {
	shadowIn := CloneScheduleInput(in)
	out := ShadowEvalOutcome{Deltas: map[string]int64{"observations": 1}}
	var (
		shadowDec ilb.Decision
		shadowErr error
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				out.Panicked = true
				out.Deltas["panics"] = 1
				slog.WarnContext(ctx, "control: shadow scheduler panicked (isolated from live placement)", "panic", rec)
			}
		}()
		shadowDec, shadowErr = shadowSched.Schedule(shadowIn)
	}()
	if out.Panicked {
		return out
	}
	out.ShadowSystemID = shadowDec.Chosen.SystemID
	out.ShadowError = shadowErr != nil
	out.Diverged = (liveErr == nil) != (shadowErr == nil) || (liveErr == nil && shadowErr == nil && shadowDec.Chosen.SystemID != liveDec.Chosen.SystemID)
	out.OfflineBreach, out.PSIBreach = CheckShadowSafety(shadowSched.Policy().PSILimits, shadowIn.Systems, shadowDec, shadowErr)
	if out.ShadowError {
		out.Deltas["errors"] = 1
	}
	if out.Diverged {
		out.Deltas["divergences"] = 1
	}
	if out.OfflineBreach {
		out.Deltas["offline_assigns"] = 1
	}
	if out.PSIBreach {
		out.Deltas["psi_assigns"] = 1
	}
	return out
}

// EvalCanary executes a canary scheduler with panic/error recovery and returns counter deltas.
func EvalCanary(ctx context.Context, canarySched ilb.Scheduler, in ilb.ScheduleInput) (ilb.Decision, map[string]int64, bool) {
	canaryIn := CloneScheduleInput(in)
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
		return ilb.Decision{}, deltas, false
	}
	if schedErr != nil || dec.Chosen.SystemID == "" {
		deltas["canary_errors"] = 1
		slog.WarnContext(ctx, "control: canary scheduler failed; falling back to active scheduler", "error", schedErr, "job_id", in.Job.ID)
		return ilb.Decision{}, deltas, false
	}
	offline, psi := CheckShadowSafety(canarySched.Policy().PSILimits, canaryIn.Systems, dec, nil)
	if offline {
		deltas["canary_offline_assigns"] = 1
	}
	if psi {
		deltas["canary_psi_assigns"] = 1
	}
	return dec, deltas, true
}

// BuildActiveDeltas computes active placement telemetry counter deltas.
func BuildActiveDeltas(limits ilb.PSILimits, systems []ilb.SystemInput, dec ilb.Decision, schedErr error) map[string]int64 {
	deltas := map[string]int64{"active_observations": 1}
	if schedErr != nil || dec.Chosen.SystemID == "" {
		deltas["active_errors"] = 1
		return deltas
	}
	offline, psi := CheckShadowSafety(limits, systems, dec, nil)
	if offline {
		deltas["active_offline_assigns"] = 1
	}
	if psi {
		deltas["active_psi_assigns"] = 1
	}
	return deltas
}
