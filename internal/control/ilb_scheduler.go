package control

import (
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const defaultShadowLatencySpikeNs = int64(25 * time.Millisecond)

type schedulerSnapshot struct {
	active         ilb.Scheduler
	activePolicy   ilb.PolicyConfig
	activeRevision int64
	shadow         *ilb.Scheduler
	shadowPolicy   *ilb.PolicyConfig
	shadowStagedAt time.Time
	previousPolicy *ilb.PolicyConfig
}

// ILBShadowMetrics reports live vs. shadow comparison and safety counters.
type ILBShadowMetrics struct {
	Evaluations         int64 `json:"evaluations"`
	Agreements          int64 `json:"agreements"`
	Divergences         int64 `json:"divergences"`
	OfflineViolations   int64 `json:"offline_violations"`
	PSIViolations       int64 `json:"psi_violations"`
	SafetyViolations    int64 `json:"safety_violations"`
	Errors              int64 `json:"errors"`
	Panics              int64 `json:"panics"`
	LatencySpikes       int64 `json:"latency_spikes"`
	MaxShadowDurationNs int64 `json:"max_shadow_duration_ns"`
}

type shadowCounters struct {
	evaluations         atomic.Int64
	agreements          atomic.Int64
	divergences         atomic.Int64
	offlineViolations   atomic.Int64
	psiViolations       atomic.Int64
	errors              atomic.Int64
	panics              atomic.Int64
	latencySpikes       atomic.Int64
	maxShadowDurationNs atomic.Int64
}

func (c *shadowCounters) reset() {
	c.evaluations.Store(0)
	c.agreements.Store(0)
	c.divergences.Store(0)
	c.offlineViolations.Store(0)
	c.psiViolations.Store(0)
	c.errors.Store(0)
	c.panics.Store(0)
	c.latencySpikes.Store(0)
	c.maxShadowDurationNs.Store(0)
}

func (c *shadowCounters) recordDuration(ns int64) {
	for {
		cur := c.maxShadowDurationNs.Load()
		if ns <= cur {
			return
		}
		if c.maxShadowDurationNs.CompareAndSwap(cur, ns) {
			return
		}
	}
}

func (c *shadowCounters) snapshot() ILBShadowMetrics {
	offline := c.offlineViolations.Load()
	psi := c.psiViolations.Load()
	return ILBShadowMetrics{
		Evaluations:         c.evaluations.Load(),
		Agreements:          c.agreements.Load(),
		Divergences:         c.divergences.Load(),
		OfflineViolations:   offline,
		PSIViolations:       psi,
		SafetyViolations:    offline + psi,
		Errors:              c.errors.Load(),
		Panics:              c.panics.Load(),
		LatencySpikes:       c.latencySpikes.Load(),
		MaxShadowDurationNs: c.maxShadowDurationNs.Load(),
	}
}

type ilbSchedulerHolder struct {
	current               atomic.Pointer[schedulerSnapshot]
	metrics               shadowCounters
	latencySpikeThreshold atomic.Int64
	shadowHook            atomic.Pointer[func(ilb.Scheduler, ilb.ScheduleInput) (ilb.Decision, error)]
}

func newILBSchedulerHolder(initial ilb.PolicyConfig) (*ilbSchedulerHolder, error) {
	sched, err := ilb.NewScheduler(initial)
	if err != nil {
		return nil, err
	}
	h := &ilbSchedulerHolder{}
	h.latencySpikeThreshold.Store(defaultShadowLatencySpikeNs)
	h.current.Store(&schedulerSnapshot{
		active:         sched,
		activePolicy:   cloneILBPolicy(initial),
		activeRevision: 1,
	})
	return h, nil
}

func (h *ilbSchedulerHolder) snapshot() *schedulerSnapshot {
	return h.current.Load()
}

func (h *ilbSchedulerHolder) Schedule(in ilb.ScheduleInput) (ilb.Decision, error) {
	return h.current.Load().active.Schedule(in)
}

func (h *ilbSchedulerHolder) activePolicy() ilb.PolicyConfig {
	return cloneILBPolicy(h.current.Load().activePolicy)
}

func (h *ilbSchedulerHolder) shadowMetrics() ILBShadowMetrics {
	return h.metrics.snapshot()
}

func (h *ilbSchedulerHolder) applyState(fallback ilb.PolicyConfig, st *domain.ILBPolicyState, resetMetrics bool) error {
	activePol := cloneILBPolicy(fallback)
	activeRev := int64(1)
	if st != nil {
		if st.Active != nil {
			activePol = domainToILBPolicy(*st.Active)
		}
		if st.ActiveRevision > 0 {
			activeRev = st.ActiveRevision
		}
	}
	activeSched, err := ilb.NewScheduler(activePol)
	if err != nil {
		return fmt.Errorf("control: build active ILB scheduler: %w", err)
	}
	snap := &schedulerSnapshot{
		active:         activeSched,
		activePolicy:   activePol,
		activeRevision: activeRev,
	}
	if st != nil && st.Shadow != nil {
		shadowPol := domainToILBPolicy(*st.Shadow)
		shadowSched, sErr := ilb.NewScheduler(shadowPol)
		if sErr != nil {
			return fmt.Errorf("control: build shadow ILB scheduler: %w", sErr)
		}
		snap.shadow = &shadowSched
		snap.shadowPolicy = &shadowPol
		if st.ShadowStagedAt != nil {
			snap.shadowStagedAt = st.ShadowStagedAt.UTC()
		}
	}
	if st != nil && st.Previous != nil {
		prevPol := domainToILBPolicy(*st.Previous)
		snap.previousPolicy = &prevPol
	}
	if resetMetrics {
		h.metrics.reset()
	}
	h.current.Store(snap)
	return nil
}

func cloneILBPolicy(p ilb.PolicyConfig) ilb.PolicyConfig {
	out := p
	if p.SourceClassCaps != nil {
		out.SourceClassCaps = maps.Clone(p.SourceClassCaps)
	}
	return out
}

func ilbPolicyToDomain(p ilb.PolicyConfig) domain.ILBPolicySpec {
	var caps map[string]int64
	if p.SourceClassCaps != nil {
		caps = maps.Clone(p.SourceClassCaps)
	}
	return domain.ILBPolicySpec{
		EWMADecay:     p.EWMADecay,
		PeakDecay:     p.PeakDecay,
		UCB1Mu:        p.UCB1Mu,
		DiscountGamma: p.DiscountGamma,
		Weights: domain.ILBWeightsSpec{
			Fit:      p.Weights.Fit,
			Load:     p.Weights.Load,
			Pressure: p.Weights.Pressure,
			Latency:  p.Weights.Latency,
			Health:   p.Weights.Health,
			Cost:     p.Weights.Cost,
		},
		PSILimits: domain.ILBPSILimitsSpec{
			CPUAvg10:    p.PSILimits.CPUAvg10,
			MemoryAvg10: p.PSILimits.MemoryAvg10,
			IOAvg10:     p.PSILimits.IOAvg10,
			MaxAgeMs:    p.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak:          p.MaxErrorStreak,
		ErrorStreakCooldownMs:   p.ErrorStreakCooldownMs,
		LatencySaturationMs:     p.LatencySaturationMs,
		CostSaturationUnits:     p.CostSaturationUnits,
		FitSaturation:           p.FitSaturation,
		TierHysteresis:          p.TierHysteresis,
		TopKPerBudget:           p.TopKPerBudget,
		MaxBurstStartsPerMinute: p.MaxBurstStartsPerMinute,
		SourceClassCaps:         caps,
		MinEstimatedUnits:       p.MinEstimatedUnits,
	}
}

func domainToILBPolicy(s domain.ILBPolicySpec) ilb.PolicyConfig {
	var caps map[string]int64
	if s.SourceClassCaps != nil {
		caps = maps.Clone(s.SourceClassCaps)
	}
	return ilb.PolicyConfig{
		EWMADecay:     s.EWMADecay,
		PeakDecay:     s.PeakDecay,
		UCB1Mu:        s.UCB1Mu,
		DiscountGamma: s.DiscountGamma,
		Weights: ilb.Weights{
			Fit:      s.Weights.Fit,
			Load:     s.Weights.Load,
			Pressure: s.Weights.Pressure,
			Latency:  s.Weights.Latency,
			Health:   s.Weights.Health,
			Cost:     s.Weights.Cost,
		},
		PSILimits: ilb.PSILimits{
			CPUAvg10:    s.PSILimits.CPUAvg10,
			MemoryAvg10: s.PSILimits.MemoryAvg10,
			IOAvg10:     s.PSILimits.IOAvg10,
			MaxAgeMs:    s.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak:          s.MaxErrorStreak,
		ErrorStreakCooldownMs:   s.ErrorStreakCooldownMs,
		LatencySaturationMs:     s.LatencySaturationMs,
		CostSaturationUnits:     s.CostSaturationUnits,
		FitSaturation:           s.FitSaturation,
		TierHysteresis:          s.TierHysteresis,
		TopKPerBudget:           s.TopKPerBudget,
		MaxBurstStartsPerMinute: s.MaxBurstStartsPerMinute,
		SourceClassCaps:         caps,
		MinEstimatedUnits:       s.MinEstimatedUnits,
	}
}
