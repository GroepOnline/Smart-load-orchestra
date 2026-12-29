package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// ILBPolicyStatus describes the active, optional shadow, and optional previous
// ILB scheduling policies together with live shadow comparison telemetry.
type ILBPolicyStatus struct {
	PolicyID             string             `json:"policy_id"`
	PolicyRevision       int64              `json:"policy_revision"`
	ActiveRevision       int64              `json:"active_revision"`
	Active               ilb.PolicyConfig   `json:"active"`
	Shadow               *ilb.PolicyConfig  `json:"shadow,omitempty"`
	Previous             *ilb.PolicyConfig  `json:"previous,omitempty"`
	ShadowStagedAt       *time.Time         `json:"shadow_staged_at,omitempty"`
	ObservationWindowSec int64              `json:"observation_window_sec"`
	ShadowMetrics        ILBShadowMetrics   `json:"shadow_metrics"`
}

// ILBPromotionGate configures the safety and observation-window gates required
// before promoting a staged shadow ILB policy to active.
type ILBPromotionGate struct {
	MinEvaluations       int64 `json:"min_evaluations"`
	MinObservationSec    int64 `json:"min_observation_sec"`
	MaxDivergenceRatio   float64 `json:"max_divergence_ratio,omitempty"`
	AllowLatencySpikes   bool  `json:"allow_latency_spikes,omitempty"`
}

func (s *Service) buildILBPolicyStatus(pol domain.PlatformPolicy, rev int64, snap *schedulerSnapshot) ILBPolicyStatus {
	st := ILBPolicyStatus{
		PolicyID:       pol.ID,
		PolicyRevision: rev,
		ActiveRevision: snap.activeRevision,
		Active:         cloneILBPolicy(snap.activePolicy),
		ShadowMetrics:  s.scheduler.shadowMetrics(),
	}
	if snap.shadowPolicy != nil {
		cp := cloneILBPolicy(*snap.shadowPolicy)
		st.Shadow = &cp
	}
	if snap.previousPolicy != nil {
		cp := cloneILBPolicy(*snap.previousPolicy)
		st.Previous = &cp
	}
	if !snap.shadowStagedAt.IsZero() {
		ts := snap.shadowStagedAt.UTC()
		st.ShadowStagedAt = &ts
		elapsed := int64(s.nowUTC().Sub(ts).Seconds())
		if elapsed > 0 {
			st.ObservationWindowSec = elapsed
		}
	}
	return st
}

// SyncILBPolicyFromStore reloads the atomic active/shadow ILB schedulers from
// the persisted PlatformPolicy when an ILB state is present.
func (s *Service) SyncILBPolicyFromStore(ctx context.Context) error {
	pol, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return nil
		}
		return err
	}
	if pol.ILB == nil {
		return nil
	}
	return s.scheduler.applyState(s.cfg.ILBPolicy, pol.ILB, false)
}

// GetILBPolicyStatus returns the active/shadow/previous ILB policies and live
// shadow telemetry backed by the singleton PlatformPolicy revision.
func (s *Service) GetILBPolicyStatus(ctx context.Context) (ILBPolicyStatus, int64, error) {
	pol, rev, err := s.loadActivePolicy(ctx)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.buildILBPolicyStatus(pol, rev, s.scheduler.snapshot()), rev, nil
}

// StageShadowILBPolicy validates and stages a candidate ILB policy for
// side-by-side shadow evaluation using If-Match CAS and ?dry_run=true.
func (s *Service) StageShadowILBPolicy(ctx context.Context, opts MutateOptions, candidate ilb.PolicyConfig) (ILBPolicyStatus, int64, error) {
	var zero ILBPolicyStatus
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if err := candidate.Validate(); err != nil {
		return zero, 0, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("invalid candidate ILB policy: %v", err), err)
	}
	cur, curRev, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, 0, err
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("policy revision %d != %d", curRev, pre.revision), nil)
	}
	now := s.nowUTC()
	next := cur
	next.Revision = curRev + 1
	next.UpdatedAt = now
	state := cloneOrInitILBState(cur.ILB, s.scheduler.activePolicy())
	shadowSpec := ilbPolicyToDomain(candidate)
	state.Shadow = &shadowSpec
	state.ShadowStagedAt = &now
	next.ILB = state

	raw, err := s.marshalAndValidatePlatformPolicy(ctx, next)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		proj := *s.scheduler.snapshot()
		cp := cloneILBPolicy(candidate)
		proj.shadowPolicy = &cp
		proj.shadowStagedAt = now
		return s.buildILBPolicyStatus(next, curRev+1, &proj), curRev + 1, nil
	}
	newRev, err := s.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.scheduler.applyState(s.cfg.ILBPolicy, next.ILB, true); err != nil {
		return zero, 0, err
	}
	if err := s.emitEvent(ctx, "ilb_policy.shadow_staged", next.ID, nil, nil, map[string]any{
		"policy_id": next.ID,
		"revision":  newRev,
	}); err != nil {
		return zero, 0, err
	}
	return s.buildILBPolicyStatus(next, newRev, s.scheduler.snapshot()), newRev, nil
}

// PromoteShadowILBPolicy atomically promotes the staged shadow ILB policy to
// active after verifying safety invariants and minimum observation windows.
func (s *Service) PromoteShadowILBPolicy(ctx context.Context, opts MutateOptions, gate ILBPromotionGate) (ILBPolicyStatus, int64, error) {
	var zero ILBPolicyStatus
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	cur, curRev, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, 0, err
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("policy revision %d != %d", curRev, pre.revision), nil)
	}
	snap := s.scheduler.snapshot()
	if cur.ILB == nil || cur.ILB.Shadow == nil || snap.shadowPolicy == nil {
		return zero, 0, conflict(ErrCodeStateConflict, "no shadow ILB policy is currently staged", nil)
	}
	if err := s.validatePromotionGate(snap, gate); err != nil {
		return zero, 0, err
	}

	now := s.nowUTC()
	next := cur
	next.Revision = curRev + 1
	next.UpdatedAt = now
	state := cloneOrInitILBState(cur.ILB, snap.activePolicy)
	prevSpec := ilbPolicyToDomain(snap.activePolicy)
	state.Previous = &prevSpec
	state.Active = cur.ILB.Shadow
	state.Shadow = nil
	state.ShadowStagedAt = nil
	state.ActiveRevision = max(state.ActiveRevision, 1) + 1
	next.ILB = state

	raw, err := s.marshalAndValidatePlatformPolicy(ctx, next)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		proj := *snap
		proj.previousPolicy = &snap.activePolicy
		proj.activePolicy = cloneILBPolicy(*snap.shadowPolicy)
		proj.activeRevision = state.ActiveRevision
		proj.shadowPolicy = nil
		proj.shadowStagedAt = time.Time{}
		return s.buildILBPolicyStatus(next, curRev+1, &proj), curRev + 1, nil
	}
	newRev, err := s.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.scheduler.applyState(s.cfg.ILBPolicy, next.ILB, true); err != nil {
		return zero, 0, err
	}
	if err := s.emitEvent(ctx, "ilb_policy.promoted", next.ID, nil, nil, map[string]any{
		"policy_id":       next.ID,
		"revision":        newRev,
		"active_revision": state.ActiveRevision,
	}); err != nil {
		return zero, 0, err
	}
	return s.buildILBPolicyStatus(next, newRev, s.scheduler.snapshot()), newRev, nil
}

// RollbackILBPolicy atomically restores the previous active ILB policy without
// restarting chef-server, using If-Match CAS and ?dry_run=true.
func (s *Service) RollbackILBPolicy(ctx context.Context, opts MutateOptions) (ILBPolicyStatus, int64, error) {
	var zero ILBPolicyStatus
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	cur, curRev, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, 0, err
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("policy revision %d != %d", curRev, pre.revision), nil)
	}
	if cur.ILB == nil || cur.ILB.Previous == nil {
		return zero, 0, conflict(ErrCodeStateConflict, "no previous ILB policy revision is available for rollback", nil)
	}

	now := s.nowUTC()
	next := cur
	next.Revision = curRev + 1
	next.UpdatedAt = now
	snap := s.scheduler.snapshot()
	state := cloneOrInitILBState(cur.ILB, snap.activePolicy)
	prevActive := ilbPolicyToDomain(snap.activePolicy)
	state.Active = cur.ILB.Previous
	state.Previous = &prevActive
	state.Shadow = nil
	state.ShadowStagedAt = nil
	state.ActiveRevision = max(state.ActiveRevision, 1) + 1
	next.ILB = state

	raw, err := s.marshalAndValidatePlatformPolicy(ctx, next)
	if err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		proj := *snap
		restored := domainToILBPolicy(*cur.ILB.Previous)
		proj.activePolicy = restored
		proj.previousPolicy = &snap.activePolicy
		proj.activeRevision = state.ActiveRevision
		proj.shadowPolicy = nil
		proj.shadowStagedAt = time.Time{}
		return s.buildILBPolicyStatus(next, curRev+1, &proj), curRev + 1, nil
	}
	newRev, err := s.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.scheduler.applyState(s.cfg.ILBPolicy, next.ILB, true); err != nil {
		return zero, 0, err
	}
	if err := s.emitEvent(ctx, "ilb_policy.rolled_back", next.ID, nil, nil, map[string]any{
		"policy_id":       next.ID,
		"revision":        newRev,
		"active_revision": state.ActiveRevision,
	}); err != nil {
		return zero, 0, err
	}
	return s.buildILBPolicyStatus(next, newRev, s.scheduler.snapshot()), newRev, nil
}

func (s *Service) validatePromotionGate(snap *schedulerSnapshot, gate ILBPromotionGate) error {
	m := s.scheduler.shadowMetrics()
	if m.SafetyViolations > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has %d safety violation(s) (offline=%d psi=%d)", m.SafetyViolations, m.OfflineViolations, m.PSIViolations), nil)
	}
	if m.Panics > 0 || m.Errors > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy recorded panics=%d errors=%d", m.Panics, m.Errors), nil)
	}
	if !gate.AllowLatencySpikes && m.LatencySpikes > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy recorded %d latency spike(s)", m.LatencySpikes), nil)
	}
	minEvals := max(gate.MinEvaluations, 1)
	if m.Evaluations < minEvals {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has %d evaluations, requires at least %d", m.Evaluations, minEvals), nil)
	}
	if gate.MinObservationSec > 0 && !snap.shadowStagedAt.IsZero() {
		elapsed := int64(s.nowUTC().Sub(snap.shadowStagedAt).Seconds())
		if elapsed < gate.MinObservationSec {
			return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow observation window %ds < required %ds", elapsed, gate.MinObservationSec), nil)
		}
	}
	if gate.MaxDivergenceRatio > 0 && m.Evaluations > 0 {
		ratio := float64(m.Divergences) / float64(m.Evaluations)
		if ratio > gate.MaxDivergenceRatio {
			return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow divergence ratio %.4f exceeds limit %.4f", ratio, gate.MaxDivergenceRatio), nil)
		}
	}
	return nil
}

func cloneOrInitILBState(existing *domain.ILBPolicyState, active ilb.PolicyConfig) *domain.ILBPolicyState {
	if existing == nil {
		activeSpec := ilbPolicyToDomain(active)
		return &domain.ILBPolicyState{
			Active:         &activeSpec,
			ActiveRevision: 1,
		}
	}
	cp := *existing
	if cp.Active == nil {
		activeSpec := ilbPolicyToDomain(active)
		cp.Active = &activeSpec
	}
	if cp.ActiveRevision < 1 {
		cp.ActiveRevision = 1
	}
	return &cp
}

func (s *Service) marshalAndValidatePlatformPolicy(ctx context.Context, pol domain.PlatformPolicy) (json.RawMessage, error) {
	raw, err := json.Marshal(pol)
	if err != nil {
		return nil, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindPlatformPolicy, raw, pol.Validate); err != nil {
		return nil, err
	}
	return raw, nil
}
