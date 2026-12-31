package control

import (
	"context"
	"fmt"
	"math"
	"time"
)

func validateSLOPercent(name string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
		return badRequest(fmt.Sprintf("slo_guardrails.%s must be between 0 and 100", name), nil)
	}
	return nil
}

func validateSLOGuardrails(g ILBSLOGuardrails) error {
	pctChecks := []struct {
		name string
		val  float64
	}{
		{"max_error_rate_pct", g.MaxErrorRatePct},
		{"max_failover_rate_pct", g.MaxFailoverRatePct},
		{"max_exec_failure_rate_pct", g.MaxExecFailureRatePct},
		{"max_exec_timeout_rate_pct", g.MaxExecTimeoutRatePct},
		{"max_exec_infra_error_rate_pct", g.MaxExecInfraErrorRatePct},
		{"max_exec_latency_breach_rate_pct", g.MaxExecLatencyBreachRatePct},
	}
	for _, c := range pctChecks {
		if err := validateSLOPercent(c.name, c.val); err != nil {
			return err
		}
	}
	if g.MaxErrors < 0 || g.MaxPSIBreaches < 0 || g.MinSamples < 0 || g.SoakWindowSec < 0 || g.MaxExecLatencyMS < 0 {
		return badRequest("slo_guardrails numeric thresholds must be >= 0", nil)
	}
	return nil
}

func buildCanaryStats(counts map[string]int64, prefix string, startedAt time.Time) *ILBCanaryStats {
	obs := counts[prefix+"observations"]
	errs := counts[prefix+"errors"]
	panics := counts[prefix+"panics"]
	failovers := counts[prefix+"failovers"]
	offline := counts[prefix+"offline_assigns"]
	psi := counts[prefix+"psi_assigns"]
	var errRate, failoverRate float64
	if obs > 0 {
		errRate = float64(errs+panics) * 100 / float64(obs)
		failoverRate = float64(failovers) * 100 / float64(obs)
	}
	stats := &ILBCanaryStats{
		Observations:     obs,
		Errors:           errs,
		Panics:           panics,
		Failovers:        failovers,
		OfflineAssigns:   offline,
		PSIAssigns:       psi,
		SafetyViolations: offline + psi,
		ErrorRatePct:     errRate,
		FailoverRatePct:  failoverRate,
	}
	if !startedAt.IsZero() {
		t := startedAt
		stats.StartedAt = &t
	}
	return stats
}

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
		if rolledBack, reason, err := evaluateRoleWatchdog(ctx, s, "canary", st.shadowDigest, st.epochs.shadow, true, st.sloGuardrails); err != nil || rolledBack {
			return rolledBack, reason, err
		}
	}

	if st.previous != nil && !st.promotedAt.IsZero() && st.sloGuardrails.SoakWindowSec > 0 {
		soakWindow := time.Duration(st.sloGuardrails.SoakWindowSec) * time.Second
		if s.svc.nowUTC().Sub(st.promotedAt) <= soakWindow {
			return evaluateRoleWatchdog(ctx, s, "active", st.activeDigest, st.epochs.active, false, st.sloGuardrails)
		}
	}
	return false, "", nil
}

func evaluateRoleWatchdog(ctx context.Context, s *ilbPolicyService, role, digest string, epoch int64, canaryOnly bool, g ILBSLOGuardrails) (bool, string, error) {
	counts, err := s.loadILBCounters(ctx, digest, epoch)
	if err != nil {
		return false, "", err
	}
	reason := evaluateSLOBreach(role, counts, g)
	if reason == "" {
		return false, "", nil
	}
	if err := triggerAutoRollback(ctx, s, canaryOnly, reason); err != nil {
		return false, "", err
	}
	return true, reason, nil
}

func triggerAutoRollback(ctx context.Context, s *ilbPolicyService, canaryOnly bool, reason string) error {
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
	if obs >= minSamples {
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
	}
	return evaluateExecSLOBreach(role, counts, g, minSamples)
}

func evaluateExecSLOBreach(role string, counts map[string]int64, g ILBSLOGuardrails, minSamples int64) string {
	prefix := role + "_"
	completed := counts[prefix+"exec_completed"]
	if completed < minSamples {
		return ""
	}
	rateChecks := []struct {
		label     string
		count     int64
		threshold float64
	}{
		{"execution failure", counts[prefix+"exec_failed"], g.MaxExecFailureRatePct},
		{"execution timeout", counts[prefix+"exec_timed_out"], g.MaxExecTimeoutRatePct},
		{"execution infra-error", counts[prefix+"exec_infra_error"], g.MaxExecInfraErrorRatePct},
		{"execution latency breach", counts[prefix+"exec_latency_breaches"], g.MaxExecLatencyBreachRatePct},
	}
	for _, rc := range rateChecks {
		if rc.threshold <= 0 {
			continue
		}
		rate := float64(rc.count) * 100 / float64(completed)
		if rate > rc.threshold {
			return fmt.Sprintf("auto-rollback: %s %s rate %.2f%% exceeded threshold %.2f%% (%d/%d)", role, rc.label, rate, rc.threshold, rc.count, completed)
		}
	}
	if g.MaxExecLatencyMS > 0 {
		meanMs := counts[prefix+"exec_latency_ms_sum"] / completed
		if meanMs > g.MaxExecLatencyMS {
			return fmt.Sprintf("auto-rollback: %s execution mean latency %dms exceeded threshold %dms (%d completed)", role, meanMs, g.MaxExecLatencyMS, completed)
		}
	}
	return ""
}
