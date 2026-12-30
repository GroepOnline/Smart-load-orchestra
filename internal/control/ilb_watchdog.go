package control

import (
	"context"
	"fmt"
	"time"
)

// EvaluateILBSLOWatchdog inspects cluster-aggregated Valkey telemetry for an
// active canary or a post-promotion soak window and executes a CAS-guarded
// rollback automatically when configured SLO thresholds are breached.
func (s *ilbPolicyService) EvaluateILBSLOWatchdog(ctx context.Context) (bool, string, error) {
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		return false, "", err
	}
	st := s.ilbState.Load()
	if st == nil || !st.sloGuardrails.Enabled {
		return false, "", nil
	}

	if st.shadow != nil && st.canaryWeightPct > 0 {
		counts, err := s.loadILBCounters(ctx, st.shadowDigest)
		if err != nil {
			return false, "", err
		}
		if reason := evaluateSLOBreach("canary", counts, st.sloGuardrails); reason != "" {
			if err := s.triggerAutoRollback(ctx, true, reason); err != nil {
				return false, "", err
			}
			return true, reason, nil
		}
	}

	if st.previous != nil && !st.promotedAt.IsZero() && st.sloGuardrails.SoakWindowSec > 0 {
		soakWindow := time.Duration(st.sloGuardrails.SoakWindowSec) * time.Second
		if s.svc.nowUTC().Sub(st.promotedAt) <= soakWindow {
			counts, err := s.loadILBCounters(ctx, st.activeDigest)
			if err != nil {
				return false, "", err
			}
			if reason := evaluateSLOBreach("active", counts, st.sloGuardrails); reason != "" {
				if err := s.triggerAutoRollback(ctx, false, reason); err != nil {
					return false, "", err
				}
				return true, reason, nil
			}
		}
	}
	return false, "", nil
}

func (s *ilbPolicyService) triggerAutoRollback(ctx context.Context, canaryOnly bool, reason string) error {
	_, curRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return err
	}
	etag := fmt.Sprintf(`"rev-%d"`, curRev)
	_, _, err = s.rollbackILBPolicyInternal(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: &etag},
	}, true, canaryOnly, reason)
	return err
}

func evaluateSLOBreach(role string, counts map[string]int64, g ILBSLOGuardrails) string {
	prefix := role + "_"
	obs := counts[prefix+"observations"]
	errs := counts[prefix+"errors"]
	panics := counts[prefix+"panics"]
	failovers := counts[prefix+"failovers"]
	offline := counts[prefix+"offline_assigns"]
	psi := counts[prefix+"psi_assigns"]

	if panics > 0 {
		return fmt.Sprintf("auto-rollback: %s scheduler panics=%d", role, panics)
	}
	if offline > 0 {
		return fmt.Sprintf("auto-rollback: %s offline system assignments=%d", role, offline)
	}
	if g.MaxPSIBreaches > 0 && psi >= g.MaxPSIBreaches {
		return fmt.Sprintf("auto-rollback: %s PSI breaches=%d reached threshold=%d", role, psi, g.MaxPSIBreaches)
	}
	if g.MaxErrors > 0 && errs >= g.MaxErrors {
		return fmt.Sprintf("auto-rollback: %s errors=%d reached threshold=%d", role, errs, g.MaxErrors)
	}
	minSamples := max(g.MinSamples, int64(1))
	if obs < minSamples {
		return ""
	}
	if g.MaxErrorRatePct > 0 {
		errRate := float64(errs+panics) * 100 / float64(obs)
		if errRate > g.MaxErrorRatePct {
			return fmt.Sprintf("auto-rollback: %s error rate %.2f%% exceeded threshold %.2f%% (%d/%d)", role, errRate, g.MaxErrorRatePct, errs+panics, obs)
		}
	}
	if g.MaxFailoverRatePct > 0 {
		failoverRate := float64(failovers) * 100 / float64(obs)
		if failoverRate > g.MaxFailoverRatePct {
			return fmt.Sprintf("auto-rollback: %s failover rate %.2f%% exceeded threshold %.2f%% (%d/%d)", role, failoverRate, g.MaxFailoverRatePct, failovers, obs)
		}
	}
	return ""
}
