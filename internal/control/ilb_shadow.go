package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

type ilbSchedulerState struct {
	active         ilb.Scheduler
	activeRevision int64
	activeDigest   string
	previous       *ilb.Scheduler
	previousRev    int64
	previousDigest string
	shadow         *ilb.Scheduler
	shadowRevision int64
	shadowDigest   string
	shadowStagedAt time.Time
	shadowMinObs   int64
	shadowMinWin   time.Duration
}

type shadowCountersSnapshot struct {
	observations   int64
	divergences    int64
	errors         int64
	panics         int64
	offlineAssigns int64
	psiAssigns     int64
}

type shadowCounters struct {
	mu             sync.Mutex
	observations   int64
	divergences    int64
	errors         int64
	panics         int64
	offlineAssigns int64
	psiAssigns     int64
}

func (c *shadowCounters) reset() {
	c.mu.Lock()
	c.observations = 0
	c.divergences = 0
	c.errors = 0
	c.panics = 0
	c.offlineAssigns = 0
	c.psiAssigns = 0
	c.mu.Unlock()
}

func (c *shadowCounters) record(fn func(*shadowCounters)) {
	c.mu.Lock()
	fn(c)
	c.mu.Unlock()
}

func (c *shadowCounters) recordOutcome(hasErr, diverged, offlineBreach, psiBreach bool) {
	if !hasErr && !diverged && !offlineBreach && !psiBreach {
		return
	}
	c.mu.Lock()
	if hasErr {
		c.errors++
	}
	if diverged {
		c.divergences++
	}
	if offlineBreach {
		c.offlineAssigns++
	}
	if psiBreach {
		c.psiAssigns++
	}
	c.mu.Unlock()
}

func (c *shadowCounters) snapshot() shadowCountersSnapshot {
	c.mu.Lock()
	snap := shadowCountersSnapshot{
		observations:   c.observations,
		divergences:    c.divergences,
		errors:         c.errors,
		panics:         c.panics,
		offlineAssigns: c.offlineAssigns,
		psiAssigns:     c.psiAssigns,
	}
	c.mu.Unlock()
	return snap
}

// ILBShadowStats captures live side-by-side shadow scheduler telemetry.
type ILBShadowStats struct {
	Observations          int64     `json:"observations"`
	Divergences           int64     `json:"divergences"`
	Errors                int64     `json:"errors"`
	Panics                int64     `json:"panics"`
	OfflineAssigns        int64     `json:"offline_assigns"`
	PSIAssigns            int64     `json:"psi_assigns"`
	SafetyViolations      int64     `json:"safety_violations"`
	StagedAt              time.Time `json:"staged_at,omitempty"`
	MinObservations       int64     `json:"min_observations"`
	MinObservationWindowS int64     `json:"min_observation_window_sec"`
	ReadyToPromote        bool      `json:"ready_to_promote"`
}

// ILBPolicyStatus describes the active, previous, and optional shadow ILB schedulers.
type ILBPolicyStatus struct {
	PolicyRevision int64             `json:"policy_revision"`
	ActiveRevision int64             `json:"active_revision"`
	ActiveDigest   string            `json:"active_digest"`
	ActivePolicy   ilb.PolicyConfig  `json:"active_policy"`
	HasPrevious    bool              `json:"has_previous"`
	PreviousDigest string            `json:"previous_digest,omitempty"`
	HasShadow      bool              `json:"has_shadow"`
	ShadowRevision int64             `json:"shadow_revision,omitempty"`
	ShadowDigest   string            `json:"shadow_digest,omitempty"`
	ShadowPolicy   *ilb.PolicyConfig `json:"shadow_policy,omitempty"`
	ShadowStats    *ILBShadowStats   `json:"shadow_stats,omitempty"`
}

// StageShadowILBPolicyRequest stages a candidate ILB PolicyConfig for live shadow evaluation.
type StageShadowILBPolicyRequest struct {
	Policy                ilb.PolicyConfig `json:"policy"`
	MinObservations       int64            `json:"min_observations,omitempty"`
	MinObservationWindowS int64            `json:"min_observation_window_sec,omitempty"`
}

// PromoteShadowILBPolicyRequest optionally overrides minimum gate thresholds at promotion time
// (cannot weaken below staged requirements).
type PromoteShadowILBPolicyRequest struct {
	MinObservations       int64 `json:"min_observations,omitempty"`
	MinObservationWindowS int64 `json:"min_observation_window_sec,omitempty"`
}

func ilbPolicyDigest(pol ilb.PolicyConfig) string {
	raw, err := json.Marshal(pol)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *ilbPolicyService) activeScheduler() ilb.Scheduler {
	return s.ilbState.Load().active
}

func cloneScheduleInputForShadow(in ilb.ScheduleInput) ilb.ScheduleInput {
	cp := in
	cp.Job.RequiredToolchains = slices.Clone(in.Job.RequiredToolchains)
	cp.Rule.AllowedIsolation = slices.Clone(in.Rule.AllowedIsolation)
	cp.Pool.Tiers = slices.Clone(in.Pool.Tiers)
	cp.Systems = make([]ilb.SystemInput, len(in.Systems))
	for i := range in.Systems {
		sys := in.Systems[i]
		sys.SupportedIsolation = slices.Clone(sys.SupportedIsolation)
		sys.HandoffModes = slices.Clone(sys.HandoffModes)
		sys.Capabilities = slices.Clone(sys.Capabilities)
		sys.ToolchainCapabilities = slices.Clone(sys.ToolchainCapabilities)
		cp.Systems[i] = sys
	}
	return cp
}

func shadowExceedsPSILimits(psi ilb.PSI, limits ilb.PSILimits) bool {
	return (limits.CPUAvg10 > 0 && psi.CPUAvg10 > limits.CPUAvg10) ||
		(limits.MemoryAvg10 > 0 && psi.MemoryAvg10 > limits.MemoryAvg10) ||
		(limits.IOAvg10 > 0 && psi.IOAvg10 > limits.IOAvg10)
}

// evaluateShadow executes the staged shadow scheduler side by side with live
// placement. It is strictly fail-closed: panics, errors, or telemetry failures
// are captured in counters and never block or mutate live job placement.
func (s *ilbPolicyService) evaluateShadow(ctx context.Context, state *ilbSchedulerState, in ilb.ScheduleInput, liveDec ilb.Decision, liveErr error) {
	if state == nil || state.shadow == nil {
		return
	}
	shadowSched := *state.shadow
	shadowIn := cloneScheduleInputForShadow(in)
	s.ilbShadow.record(func(c *shadowCounters) { c.observations++ })

	var (
		shadowDec ilb.Decision
		shadowErr error
		panicked  bool
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
				s.ilbShadow.record(func(c *shadowCounters) { c.panics++ })
				slog.WarnContext(ctx, "control: shadow scheduler panicked (isolated from live placement)", "panic", rec)
			}
		}()
		shadowDec, shadowErr = shadowSched.Schedule(shadowIn)
	}()

	if panicked {
		return
	}

	diverged := (liveErr == nil) != (shadowErr == nil) || (liveErr == nil && shadowErr == nil && shadowDec.Chosen.SystemID != liveDec.Chosen.SystemID)
	offlineBreach, psiBreach := checkShadowSafety(shadowSched.Policy().PSILimits, shadowIn.Systems, shadowDec, shadowErr)
	s.ilbShadow.recordOutcome(shadowErr != nil, diverged, offlineBreach, psiBreach)

	// Best-effort shadow comparison telemetry; errors must never impact live dispatch.
	_ = s.svc.emitEvent(ctx, "ilb.shadow_evaluated", in.Job.ID, nil, nil, map[string]any{
		"job_id":           in.Job.ID,
		"pool_id":          in.Pool.ID,
		"live_system_id":   liveDec.Chosen.SystemID,
		"shadow_system_id": shadowDec.Chosen.SystemID,
		"shadow_digest":    state.shadowDigest,
		"diverged":         diverged,
		"shadow_error":     shadowErr != nil,
		"offline_breach":   offlineBreach,
		"psi_breach":       psiBreach,
	})
}

func checkShadowSafety(limits ilb.PSILimits, systems []ilb.SystemInput, dec ilb.Decision, schedErr error) (offline, psi bool) {
	if schedErr != nil || dec.Chosen.SystemID == "" {
		return false, false
	}
	for i := range systems {
		if systems[i].ID != dec.Chosen.SystemID {
			continue
		}
		if systems[i].Status != ilb.StatusOnline {
			offline = true
		}
		if shadowExceedsPSILimits(systems[i].PSI, limits) {
			psi = true
		}
		return offline, psi
	}
	return false, false
}

func (s *ilbPolicyService) snapshotILBStatus(policyRev int64, st *ilbSchedulerState) ILBPolicyStatus {
	out := ILBPolicyStatus{
		PolicyRevision: policyRev,
		ActiveRevision: st.activeRevision,
		ActiveDigest:   st.activeDigest,
		ActivePolicy:   st.active.Policy(),
		HasPrevious:    st.previous != nil,
		PreviousDigest: st.previousDigest,
		HasShadow:      st.shadow != nil,
		ShadowRevision: st.shadowRevision,
		ShadowDigest:   st.shadowDigest,
	}
	if st.shadow != nil {
		pol := st.shadow.Policy()
		out.ShadowPolicy = &pol
		snap := s.ilbShadow.snapshot()
		safety := snap.offlineAssigns + snap.psiAssigns
		elapsed := s.svc.nowUTC().Sub(st.shadowStagedAt)
		ready := safety == 0 && snap.errors == 0 && snap.panics == 0 && snap.observations >= st.shadowMinObs && elapsed >= st.shadowMinWin
		out.ShadowStats = &ILBShadowStats{
			Observations:          snap.observations,
			Divergences:           snap.divergences,
			Errors:                snap.errors,
			Panics:                snap.panics,
			OfflineAssigns:        snap.offlineAssigns,
			PSIAssigns:            snap.psiAssigns,
			SafetyViolations:      safety,
			StagedAt:              st.shadowStagedAt,
			MinObservations:       st.shadowMinObs,
			MinObservationWindowS: int64(st.shadowMinWin / time.Second),
			ReadyToPromote:        ready,
		}
	}
	return out
}

// GetILBPolicyStatus returns the active, previous, and shadow ILB policy state
// along with the current PlatformPolicy revision for If-Match preconditions.
func (s *ilbPolicyService) GetILBPolicyStatus(ctx context.Context) (ILBPolicyStatus, int64, error) {
	_, rev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(rev, s.ilbState.Load()), rev, nil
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

// StageShadowILBPolicy validates and stages a candidate ILB scheduler for
// live side-by-side shadow evaluation, guarded by PlatformPolicy If-Match CAS
// and supporting ?dry_run=true.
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

	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	cur := s.ilbState.Load()
	next := *cur
	next.shadow = &sched
	next.shadowRevision = newRev
	next.shadowDigest = ilbPolicyDigest(sched.Policy())
	next.shadowStagedAt = s.svc.nowUTC()
	next.shadowMinObs = req.MinObservations
	next.shadowMinWin = time.Duration(req.MinObservationWindowS) * time.Second

	if opts.DryRun {
		return s.snapshotILBStatus(newRev, &next), newRev, nil
	}
	s.ilbShadow.reset()
	s.ilbState.Store(&next)
	if err := s.svc.emitEvent(ctx, "ilb.shadow_staged", pol.ID, nil, nil, map[string]any{
		"policy_id":        pol.ID,
		"revision":         newRev,
		"shadow_digest":    next.shadowDigest,
		"min_observations": next.shadowMinObs,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(newRev, &next), newRev, nil
}

// PromoteShadowILBPolicy atomically promotes the staged shadow scheduler to
// active after verifying zero safety violations, zero errors/panics, and both
// minimum observation count and window gates.
func (s *ilbPolicyService) PromoteShadowILBPolicy(ctx context.Context, opts MutateOptions, req PromoteShadowILBPolicyRequest) (ILBPolicyStatus, int64, error) {
	if req.MinObservations < 0 || req.MinObservationWindowS < 0 {
		return ILBPolicyStatus{}, 0, badRequest("promotion thresholds must be >= 0", nil)
	}

	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()

	cur := s.ilbState.Load()
	if cur.shadow == nil {
		return ILBPolicyStatus{}, 0, conflict(ErrCodeStateConflict, "no shadow ILB policy is currently staged", nil)
	}
	if err := s.verifyShadowPromotionGates(cur, req); err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	prev := cur.active
	next := ilbSchedulerState{
		active:         *cur.shadow,
		activeRevision: newRev,
		activeDigest:   cur.shadowDigest,
		previous:       &prev,
		previousRev:    cur.activeRevision,
		previousDigest: cur.activeDigest,
	}
	if opts.DryRun {
		return s.snapshotILBStatus(newRev, &next), newRev, nil
	}
	s.ilbShadow.reset()
	s.ilbState.Store(&next)
	if err := s.svc.emitEvent(ctx, "ilb.policy_promoted", pol.ID, nil, nil, map[string]any{
		"policy_id":       pol.ID,
		"revision":        newRev,
		"active_digest":   next.activeDigest,
		"previous_digest": next.previousDigest,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(newRev, &next), newRev, nil
}

func (s *ilbPolicyService) verifyShadowPromotionGates(st *ilbSchedulerState, req PromoteShadowILBPolicyRequest) error {
	snap := s.ilbShadow.snapshot()
	if snap.offlineAssigns > 0 || snap.psiAssigns > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has safety violations (offline=%d psi=%d)", snap.offlineAssigns, snap.psiAssigns), nil)
	}
	if snap.errors > 0 || snap.panics > 0 {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy has runtime failures (errors=%d panics=%d)", snap.errors, snap.panics), nil)
	}
	minObs := max(st.shadowMinObs, req.MinObservations)
	if snap.observations < minObs {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow policy observations %d below required minimum %d", snap.observations, minObs), nil)
	}
	minWin := max(st.shadowMinWin, time.Duration(req.MinObservationWindowS)*time.Second)
	if elapsed := s.svc.nowUTC().Sub(st.shadowStagedAt); elapsed < minWin {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("shadow observation window %s below required %s", elapsed, minWin), nil)
	}
	return nil
}

// RollbackILBPolicy atomically restores the previous active ILB scheduler (or
// clears a staged shadow when no previous active policy exists), guarded by
// PlatformPolicy If-Match CAS and supporting ?dry_run=true.
func (s *ilbPolicyService) RollbackILBPolicy(ctx context.Context, opts MutateOptions) (ILBPolicyStatus, int64, error) {
	s.ilbMu.Lock()
	defer s.ilbMu.Unlock()

	cur := s.ilbState.Load()
	if cur.previous == nil && cur.shadow == nil {
		return ILBPolicyStatus{}, 0, conflict(ErrCodeStateConflict, "no previous or shadow ILB policy available for rollback", nil)
	}
	pol, newRev, err := s.bumpPlatformPolicyRevision(ctx, opts)
	if err != nil {
		return ILBPolicyStatus{}, 0, err
	}

	next := *cur
	if cur.previous != nil {
		next.active = *cur.previous
		next.activeRevision = newRev
		next.activeDigest = cur.previousDigest
		next.previous = nil
		next.previousRev = 0
		next.previousDigest = ""
	}
	next.shadow = nil
	next.shadowRevision = 0
	next.shadowDigest = ""
	next.shadowStagedAt = time.Time{}

	if opts.DryRun {
		return s.snapshotILBStatus(newRev, &next), newRev, nil
	}
	s.ilbShadow.reset()
	s.ilbState.Store(&next)
	if err := s.svc.emitEvent(ctx, "ilb.policy_rolled_back", pol.ID, nil, nil, map[string]any{
		"policy_id":     pol.ID,
		"revision":      newRev,
		"active_digest": next.activeDigest,
	}); err != nil {
		return ILBPolicyStatus{}, 0, err
	}
	return s.snapshotILBStatus(newRev, &next), newRev, nil
}
