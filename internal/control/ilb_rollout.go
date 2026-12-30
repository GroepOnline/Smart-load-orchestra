package control

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func validateSLOGuardrails(g ILBSLOGuardrails) error {
	if math.IsNaN(g.MaxErrorRatePct) || math.IsInf(g.MaxErrorRatePct, 0) || g.MaxErrorRatePct < 0 || g.MaxErrorRatePct > 100 {
		return badRequest("slo_guardrails.max_error_rate_pct must be between 0 and 100", nil)
	}
	if math.IsNaN(g.MaxFailoverRatePct) || math.IsInf(g.MaxFailoverRatePct, 0) || g.MaxFailoverRatePct < 0 || g.MaxFailoverRatePct > 100 {
		return badRequest("slo_guardrails.max_failover_rate_pct must be between 0 and 100", nil)
	}
	if g.MaxErrors < 0 || g.MaxPSIBreaches < 0 || g.MinSamples < 0 || g.SoakWindowSec < 0 {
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

func (s *ilbPolicyService) snapshotILBStatus(ctx context.Context, policyRev int64, st *ilbSchedulerState) ILBPolicyStatus {
	out := ILBPolicyStatus{
		PolicyRevision:     policyRev,
		ActiveRevision:     st.activeRevision,
		ActiveDigest:       st.activeDigest,
		ActivePolicy:       st.active.Policy(),
		HasPrevious:        st.previous != nil,
		PreviousDigest:     st.previousDigest,
		HasShadow:          st.shadow != nil,
		ShadowRevision:     st.shadowRevision,
		ShadowDigest:       st.shadowDigest,
		CanaryWeightPct:    st.canaryWeightPct,
		SLOGuardrails:      st.sloGuardrails,
		LastRollbackReason: st.lastRollbackReason,
		SyncStatus:         s.ilbSync.snapshot(st.stateRevision),
	}
	if !st.promotedAt.IsZero() {
		t := st.promotedAt
		out.PromotedAt = &t
	}
	if !st.lastRollbackAt.IsZero() {
		t := st.lastRollbackAt
		out.LastRollbackAt = &t
	}
	if st.shadow != nil {
		s.populateShadowStatus(ctx, st, &out)
	}
	if st.previous != nil || st.sloGuardrails.SoakWindowSec > 0 {
		activeCounts, err := s.loadILBCounters(ctx, st.activeDigest)
		if err == nil && (activeCounts["active_observations"] > 0 || !st.promotedAt.IsZero()) {
			out.ActiveStats = buildCanaryStats(activeCounts, "active_", st.promotedAt)
		}
	}
	return out
}

func (s *ilbPolicyService) populateShadowStatus(ctx context.Context, st *ilbSchedulerState, out *ILBPolicyStatus) {
	pol := st.shadow.Policy()
	out.ShadowPolicy = &pol
	counts, err := s.loadILBCounters(ctx, st.shadowDigest)
	if err != nil {
		counts = map[string]int64{}
	}
	obs := counts["observations"]
	divs := counts["divergences"]
	errs := counts["errors"]
	panics := counts["panics"]
	offline := counts["offline_assigns"]
	psi := counts["psi_assigns"]
	safety := offline + psi
	elapsed := s.svc.nowUTC().Sub(st.shadowStagedAt)
	ready := err == nil && safety == 0 && errs == 0 && panics == 0 && obs >= st.shadowMinObs && elapsed >= st.shadowMinWin
	out.ShadowStats = &ILBShadowStats{
		Observations:          obs,
		Divergences:           divs,
		Errors:                errs,
		Panics:                panics,
		OfflineAssigns:        offline,
		PSIAssigns:            psi,
		SafetyViolations:      safety,
		StagedAt:              st.shadowStagedAt,
		MinObservations:       st.shadowMinObs,
		MinObservationWindowS: int64(st.shadowMinWin / time.Second),
		ReadyToPromote:        ready,
	}
	if st.canaryWeightPct > 0 || counts["canary_observations"] > 0 {
		out.CanaryStats = buildCanaryStats(counts, "canary_", st.canaryStartedAt)
	}
}

// GetILBPolicyStatus reconciles durable Valkey state and returns the cluster-wide
// ILB policy status along with the current PlatformPolicy revision for If-Match.
func (s *ilbPolicyService) GetILBPolicyStatus(ctx context.Context) (ILBPolicyStatus, int64, error) {
	_, rev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	_ = s.ReconcileILBPolicy(ctx)
	return s.snapshotILBStatus(ctx, rev, s.ilbState.Load()), rev, nil
}

func (s *ilbPolicyService) bumpPlatformPolicyRevision(ctx context.Context, opts MutateOptions) (domain.PlatformPolicy, int64, error) {
	var zero domain.PlatformPolicy
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	cur, curRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return zero, 0, err
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("policy revision %d != %d", curRev, pre.revision), nil)
	}
	cur.Revision = curRev + 1
	cur.UpdatedAt = s.svc.nowUTC()
	raw, err := json.Marshal(cur)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindPlatformPolicy, raw, cur.Validate); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return cur, curRev + 1, nil
	}
	newRev, err := s.svc.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	return cur, newRev, nil
}

// StageShadowILBPolicy validates and stages a candidate ILB scheduler for live
// shadow and optional canary evaluation, persisted in Valkey and synced cluster-wide.
func (s *ilbPolicyService) StageShadowILBPolicy(ctx context.Context, opts MutateOptions, req StageShadowILBPolicyRequest) (ILBPolicyStatus, int64, error) {
	if req.MinObservations < 0 || req.MinObservationWindowS < 0 {
		return ILBPolicyStatus{}, 0, badRequest("shadow minimum observations and window must be >= 0", nil)
	}
	sched, err := ilb.NewScheduler(req.Policy)
	if err != nil {
		return ILBPolicyStatus{}, 0, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("invalid ILB policy: %v", err), err)
	}

	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "mutation"); err != nil {
		return ILBPolicyStatus{}, 0, translateError(err)
	}

	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	cur := s.ilbState.Load()
	next := *cur
	next.policyRevision = newRev
	next.shadow = &sched
	next.shadowRevision = newRev
	next.shadowDigest = ilbPolicyDigest(sched.Policy())
	next.shadowStagedAt = s.svc.nowUTC()
	next.shadowMinObs = req.MinObservations
	next.shadowMinWin = time.Duration(req.MinObservationWindowS) * time.Second
	next.canaryWeightPct = 0
	next.canaryStartedAt = time.Time{}

	if opts.DryRun {
		return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
	}
	if err := s.persistILBStateLocked(ctx, &next); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	s.ilbState.Store(&next)
	s.ilbSync.record(s.svc.nowUTC(), "mutation")
	if err := s.svc.emitEvent(ctx, "ilb.shadow_staged", pol.ID, nil, nil, map[string]any{
		"policy_id":        pol.ID,
		"revision":         newRev,
		"shadow_digest":    next.shadowDigest,
		"min_observations": next.shadowMinObs,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
}

func validateCanaryRequest(req ConfigureILBCanaryRequest) error {
	if req.CanaryWeightPct < 0 || req.CanaryWeightPct > 100 {
		return badRequest("canary_weight_pct must be between 0 and 100", nil)
	}
	if req.SLOGuardrails != nil {
		return validateSLOGuardrails(*req.SLOGuardrails)
	}
	return nil
}

// ConfigureILBCanary sets the deterministic weighted canary percentage (0..100)
// and optional SLO guardrails for the currently staged shadow policy.
func (s *ilbPolicyService) ConfigureILBCanary(ctx context.Context, opts MutateOptions, req ConfigureILBCanaryRequest) (ILBPolicyStatus, int64, error) {
	if err := validateCanaryRequest(req); err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "mutation"); err != nil {
		return ILBPolicyStatus{}, 0, translateError(err)
	}

	cur := s.ilbState.Load()
	if req.CanaryWeightPct > 0 && cur.shadow == nil {
		return ILBPolicyStatus{}, 0, conflict(ErrCodeStateConflict, "cannot enable canary routing without a staged shadow ILB policy", nil)
	}
	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	next := *cur
	next.policyRevision = newRev
	next.canaryWeightPct = req.CanaryWeightPct
	if req.CanaryWeightPct > 0 && next.canaryStartedAt.IsZero() {
		next.canaryStartedAt = s.svc.nowUTC()
	} else if req.CanaryWeightPct == 0 {
		next.canaryStartedAt = time.Time{}
	}
	if req.SLOGuardrails != nil {
		next.sloGuardrails = *req.SLOGuardrails
	}
	if opts.DryRun {
		return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
	}
	if err := s.persistILBStateLocked(ctx, &next); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	s.ilbState.Store(&next)
	s.ilbSync.record(s.svc.nowUTC(), "mutation")
	if err := s.svc.emitEvent(ctx, "ilb.canary_configured", pol.ID, nil, nil, map[string]any{
		"policy_id":         pol.ID,
		"revision":          newRev,
		"shadow_digest":     next.shadowDigest,
		"canary_weight_pct": next.canaryWeightPct,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
}

// UpdateILBSLOGuardrails updates the durable SLO watchdog guardrail thresholds.
func (s *ilbPolicyService) UpdateILBSLOGuardrails(ctx context.Context, opts MutateOptions, req UpdateILBSLOGuardrailsRequest) (ILBPolicyStatus, int64, error) {
	if err := validateSLOGuardrails(req.SLOGuardrails); err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "mutation"); err != nil {
		return ILBPolicyStatus{}, 0, translateError(err)
	}

	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	cur := s.ilbState.Load()
	next := *cur
	next.policyRevision = newRev
	next.sloGuardrails = req.SLOGuardrails
	if opts.DryRun {
		return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
	}
	if err := s.persistILBStateLocked(ctx, &next); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	s.ilbState.Store(&next)
	s.ilbSync.record(s.svc.nowUTC(), "mutation")
	if err := s.svc.emitEvent(ctx, "ilb.guardrails_updated", pol.ID, nil, nil, map[string]any{
		"policy_id": pol.ID,
		"revision":  newRev,
		"enabled":   next.sloGuardrails.Enabled,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
}

// PromoteShadowILBPolicy atomically promotes the staged shadow scheduler to
// active after verifying cluster-wide zero safety violations, zero errors/panics,
// and both minimum observation count and window gates.
func (s *ilbPolicyService) PromoteShadowILBPolicy(ctx context.Context, opts MutateOptions, req PromoteShadowILBPolicyRequest) (ILBPolicyStatus, int64, error) {
	if req.MinObservations < 0 || req.MinObservationWindowS < 0 {
		return ILBPolicyStatus{}, 0, badRequest("promotion thresholds must be >= 0", nil)
	}

	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "mutation"); err != nil {
		return ILBPolicyStatus{}, 0, translateError(err)
	}

	cur := s.ilbState.Load()
	if cur.shadow == nil {
		return ILBPolicyStatus{}, 0, conflict(ErrCodeStateConflict, "no shadow ILB policy is currently staged", nil)
	}
	if err := s.verifyShadowPromotionGates(ctx, cur, req); err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	prev := cur.active
	next := ilbSchedulerState{
		policyRevision:     newRev,
		stateRevision:      cur.stateRevision,
		active:             *cur.shadow,
		activeRevision:     newRev,
		activeDigest:       cur.shadowDigest,
		promotedAt:         s.svc.nowUTC(),
		previous:           &prev,
		previousRev:        cur.activeRevision,
		previousDigest:     cur.activeDigest,
		sloGuardrails:      cur.sloGuardrails,
		lastRollbackReason: cur.lastRollbackReason,
		lastRollbackAt:     cur.lastRollbackAt,
	}
	if opts.DryRun {
		return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
	}
	if err := s.persistILBStateLocked(ctx, &next); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	s.ilbState.Store(&next)
	s.ilbSync.record(s.svc.nowUTC(), "mutation")
	if err := s.svc.emitEvent(ctx, "ilb.policy_promoted", pol.ID, nil, nil, map[string]any{
		"policy_id":       pol.ID,
		"revision":        newRev,
		"active_digest":   next.activeDigest,
		"previous_digest": next.previousDigest,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
}

func (s *ilbPolicyService) verifyShadowPromotionGates(ctx context.Context, st *ilbSchedulerState, req PromoteShadowILBPolicyRequest) error {
	counts, err := s.loadILBCounters(ctx, st.shadowDigest)
	if err != nil {
		return translateError(err)
	}
	offline := counts["offline_assigns"] + counts["canary_offline_assigns"]
	psi := counts["psi_assigns"] + counts["canary_psi_assigns"]
	if offline > 0 || psi > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has safety violations (offline=%d psi=%d)", offline, psi), nil)
	}
	errs := counts["errors"] + counts["canary_errors"]
	panics := counts["panics"] + counts["canary_panics"]
	if errs > 0 || panics > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has runtime failures (errors=%d panics=%d)", errs, panics), nil)
	}
	obs := counts["observations"] + counts["canary_observations"]
	minObs := max(st.shadowMinObs, req.MinObservations)
	if obs < minObs {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy observations %d below required minimum %d", obs, minObs), nil)
	}
	minWin := max(st.shadowMinWin, time.Duration(req.MinObservationWindowS)*time.Second)
	if elapsed := s.svc.nowUTC().Sub(st.shadowStagedAt); elapsed < minWin {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow observation window %s below required %s", elapsed, minWin), nil)
	}
	return nil
}

// RollbackILBPolicy atomically restores the previous active ILB scheduler (or
// clears a staged shadow/canary when no previous active policy exists).
func (s *ilbPolicyService) RollbackILBPolicy(ctx context.Context, opts MutateOptions) (ILBPolicyStatus, int64, error) {
	return s.rollbackILBPolicyInternal(ctx, opts, false, false, "")
}

func (s *ilbPolicyService) rollbackILBPolicyInternal(ctx context.Context, opts MutateOptions, autoRollback, canaryOnly bool, reason string) (ILBPolicyStatus, int64, error) {
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()
	if err := s.syncILBStateLocked(ctx, "mutation"); err != nil {
		return ILBPolicyStatus{}, 0, translateError(err)
	}

	cur := s.ilbState.Load()
	if cur.previous == nil && cur.shadow == nil {
		return ILBPolicyStatus{}, 0, conflict(ErrCodeStateConflict, "no previous or shadow ILB policy available for rollback", nil)
	}
	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	next := *cur
	next.policyRevision = newRev
	if !canaryOnly && cur.previous != nil {
		next.active = *cur.previous
		next.activeRevision = newRev
		next.activeDigest = cur.previousDigest
		next.promotedAt = time.Time{}
		next.previous = nil
		next.previousRev = 0
		next.previousDigest = ""
	}
	next.shadow = nil
	next.shadowRevision = 0
	next.shadowDigest = ""
	next.shadowStagedAt = time.Time{}
	next.canaryWeightPct = 0
	next.canaryStartedAt = time.Time{}
	if reason != "" {
		next.lastRollbackReason = reason
		next.lastRollbackAt = s.svc.nowUTC()
	}

	if opts.DryRun {
		return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
	}
	if err := s.persistILBStateLocked(ctx, &next); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	s.ilbState.Store(&next)
	s.ilbSync.record(s.svc.nowUTC(), "mutation")

	eventData := map[string]any{
		"policy_id":     pol.ID,
		"revision":      newRev,
		"active_digest": next.activeDigest,
	}
	if autoRollback {
		eventData["auto_rollback"] = true
	}
	if reason != "" {
		eventData["reason"] = reason
	}
	if err := s.svc.emitEvent(ctx, "ilb.policy_rolled_back", pol.ID, nil, nil, eventData); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(ctx, newRev, &next), newRev, nil
}
