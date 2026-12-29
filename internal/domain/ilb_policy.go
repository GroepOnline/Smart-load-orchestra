package domain

import (
	"fmt"
	"math"
	"time"
)

// ILBWeightsSpec carries persisted ILB scoring factor weights inside PlatformPolicy.
type ILBWeightsSpec struct {
	Fit      float64 `json:"fit"`
	Load     float64 `json:"load"`
	Pressure float64 `json:"pressure"`
	Latency  float64 `json:"latency"`
	Health   float64 `json:"health"`
	Cost     float64 `json:"cost"`
}

// ILBPSILimitsSpec carries persisted ILB PSI thresholds in micro-percent.
type ILBPSILimitsSpec struct {
	CPUAvg10    int64 `json:"cpu_avg10"`
	MemoryAvg10 int64 `json:"memory_avg10"`
	IOAvg10     int64 `json:"io_avg10"`
	MaxAgeMs    int64 `json:"max_age_ms"`
}

// ILBPolicySpec mirrors ilb.PolicyConfig in PlatformPolicy persistence.
type ILBPolicySpec struct {
	EWMADecay               float64          `json:"ewma_decay"`
	PeakDecay               float64          `json:"peak_decay"`
	UCB1Mu                  float64          `json:"ucb1_mu"`
	DiscountGamma           float64          `json:"discount_gamma"`
	Weights                 ILBWeightsSpec   `json:"weights"`
	PSILimits               ILBPSILimitsSpec `json:"psi_limits"`
	MaxErrorStreak          int64            `json:"max_error_streak"`
	ErrorStreakCooldownMs   int64            `json:"error_streak_cooldown_ms"`
	LatencySaturationMs     int64            `json:"latency_saturation_ms"`
	CostSaturationUnits     float64          `json:"cost_saturation_units"`
	FitSaturation           float64          `json:"fit_saturation"`
	TierHysteresis          float64          `json:"tier_hysteresis"`
	TopKPerBudget           int              `json:"top_k_per_budget"`
	MaxBurstStartsPerMinute int64            `json:"max_burst_starts_per_minute"`
	SourceClassCaps         map[string]int64 `json:"source_class_caps,omitempty"`
	MinEstimatedUnits       int64            `json:"min_estimated_units"`
}

// ILBPolicyState stores the active, optional shadow, and optional previous ILB
// scheduling policies backed by PlatformPolicy.
type ILBPolicyState struct {
	Active         *ILBPolicySpec `json:"active,omitempty"`
	Shadow         *ILBPolicySpec `json:"shadow,omitempty"`
	Previous       *ILBPolicySpec `json:"previous,omitempty"`
	ShadowStagedAt *time.Time     `json:"shadow_staged_at,omitempty"`
	ActiveRevision int64          `json:"active_revision,omitempty"`
}

func validateILBPolicyState(st *ILBPolicyState) error {
	if st == nil {
		return nil
	}
	const kind = KindPlatformPolicy
	if st.ActiveRevision < 0 {
		return invalid(kind, "ilb.active_revision", "must be >= 0")
	}
	if st.ShadowStagedAt != nil {
		if err := checkUTC(*st.ShadowStagedAt); err != nil {
			return invalid(kind, "ilb.shadow_staged_at", err.Error())
		}
	}
	for _, entry := range []struct {
		name string
		spec *ILBPolicySpec
	}{
		{"ilb.active", st.Active},
		{"ilb.shadow", st.Shadow},
		{"ilb.previous", st.Previous},
	} {
		if entry.spec != nil {
			if err := validateILBPolicySpec(entry.name, entry.spec); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateILBPolicySpec(prefix string, s *ILBPolicySpec) error {
	const kind = KindPlatformPolicy
	for _, f := range []struct {
		name string
		v    float64
	}{
		{"ewma_decay", s.EWMADecay},
		{"peak_decay", s.PeakDecay},
		{"discount_gamma", s.DiscountGamma},
	} {
		if math.IsNaN(f.v) || math.IsInf(f.v, 0) || f.v <= 0 || f.v >= 1 {
			return invalid(kind, prefix+"."+f.name, "must be in (0, 1)")
		}
	}
	if s.PeakDecay < s.EWMADecay {
		return invalid(kind, prefix+".peak_decay", "must be >= ewma_decay")
	}
	for _, f := range []struct {
		name string
		v    float64
	}{
		{"ucb1_mu", s.UCB1Mu},
		{"weights.fit", s.Weights.Fit},
		{"weights.load", s.Weights.Load},
		{"weights.pressure", s.Weights.Pressure},
		{"weights.latency", s.Weights.Latency},
		{"weights.health", s.Weights.Health},
		{"weights.cost", s.Weights.Cost},
		{"cost_saturation_units", s.CostSaturationUnits},
		{"fit_saturation", s.FitSaturation},
		{"tier_hysteresis", s.TierHysteresis},
	} {
		if err := checkNonNegFloat(kind, prefix+"."+f.name, f.v); err != nil {
			return err
		}
	}
	for k, capVal := range s.SourceClassCaps {
		if k == "" || capVal < 0 {
			return invalid(kind, fmt.Sprintf("%s.source_class_caps[%q]", prefix, k), "invalid source class cap")
		}
	}
	return nil
}
