// Package ilbreplayopt implements a pure, production-safe ILB policy optimizer
// that evaluates bounded parameter mutations against anonymized telemetry
// replay bundles using the production ilb.Scheduler without importing the
// offline simulator (internal/ilbsim).
package ilbreplayopt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/configs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// FloatBound defines inclusive [Min, Max] bounds for a tunable float parameter.
type FloatBound struct {
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Int64Bound defines inclusive [Min, Max] bounds for a tunable int64 parameter.
type Int64Bound struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

// Bounds constrains tunable ILB policy parameters during replay optimization.
// Safety envelopes (PSILimits, MaxErrorStreak, SourceClassCaps) are excluded.
type Bounds struct {
	EWMADecay           FloatBound `json:"ewma_decay"`
	PeakDecay           FloatBound `json:"peak_decay"`
	UCB1Mu              FloatBound `json:"ucb1_mu"`
	DiscountGamma       FloatBound `json:"discount_gamma"`
	Weight              FloatBound `json:"weight"`
	TierHysteresis      FloatBound `json:"tier_hysteresis"`
	LatencySaturationMs Int64Bound `json:"latency_saturation_ms"`
	CostSaturationUnits FloatBound `json:"cost_saturation_units"`
	FitSaturation       FloatBound `json:"fit_saturation"`
}

// ObjectiveWeights weights each scheduling quality dimension (lower is better).
type ObjectiveWeights struct {
	MeanLatency   float64 `json:"mean_latency"`
	P95Latency    float64 `json:"p95_latency"`
	FailureRate   float64 `json:"failure_rate"`
	DegradedRatio float64 `json:"degraded_ratio"`
	Cost          float64 `json:"cost"`
}

// ObjectiveScaling holds normalization constants for objective scoring.
type ObjectiveScaling struct {
	RefMeanLatencyMs   float64 `json:"ref_mean_latency_ms"`
	RefP95LatencyMs    float64 `json:"ref_p95_latency_ms"`
	RefCostPerDecision float64 `json:"ref_cost_per_decision"`
	FailureRateScale   float64 `json:"failure_rate_scale"`
	DegradedRatioScale float64 `json:"degraded_ratio_scale"`
}

// Objective pairs objective weights and reference scaling constants.
type Objective struct {
	Weights ObjectiveWeights `json:"weights"`
	Scaling ObjectiveScaling `json:"scaling"`
}

// Settings holds Class-C replay optimizer defaults loaded from configs/ilb-optimizer.json.
type Settings struct {
	SchemaVersion  int       `json:"schema_version"`
	Iterations     int       `json:"iterations"`
	Seed           uint64    `json:"seed"`
	StepScale      float64   `json:"step_scale"`
	MinImprovement float64   `json:"min_improvement"`
	Objective      Objective `json:"objective"`
	Bounds         Bounds    `json:"bounds"`
}

var (
	defaultsOnce sync.Once
	defaultsVal  Settings
	defaultsErr  error
)

// DefaultSettings returns the validated Class-C settings from configs/ilb-optimizer.json.
func DefaultSettings() Settings {
	defaultsOnce.Do(func() {
		defaultsVal, defaultsErr = ParseSettings(configs.ILBOptimizerJSON)
	})
	if defaultsErr != nil {
		panic(fmt.Sprintf("ilbreplayopt: invalid embedded configs/ilb-optimizer.json: %v", defaultsErr))
	}
	return defaultsVal
}

// ParseSettings decodes and validates a JSON optimizer configuration document.
func ParseSettings(raw []byte) (Settings, error) {
	var s Settings
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return Settings{}, fmt.Errorf("ilbreplayopt: decode settings: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Settings{}, errors.New("ilbreplayopt: unexpected trailing JSON data")
	}
	if err := s.Validate(); err != nil {
		return Settings{}, err
	}
	return s, nil
}

// Validate checks settings integrity before running a search.
func (s Settings) Validate() error {
	if s.SchemaVersion != 1 {
		return fmt.Errorf("ilbreplayopt: unsupported schema_version %d (want 1)", s.SchemaVersion)
	}
	if s.Iterations < 0 {
		return fmt.Errorf("ilbreplayopt: iterations must be >= 0, got %d", s.Iterations)
	}
	if !isFinite(s.StepScale) || s.StepScale <= 0 || s.StepScale > 1 {
		return fmt.Errorf("ilbreplayopt: step_scale must be finite and in (0, 1], got %v", s.StepScale)
	}
	if !isFinite(s.MinImprovement) || s.MinImprovement < 0 {
		return fmt.Errorf("ilbreplayopt: min_improvement must be finite and >= 0, got %v", s.MinImprovement)
	}
	if err := s.Objective.Validate(); err != nil {
		return err
	}
	return s.Bounds.Validate()
}

// Validate checks that weights are non-negative with positive sum and scaling is positive.
func (o Objective) Validate() error {
	weightVals := []float64{
		o.Weights.MeanLatency, o.Weights.P95Latency,
		o.Weights.FailureRate, o.Weights.DegradedRatio, o.Weights.Cost,
	}
	var total float64
	for _, v := range weightVals {
		if !isFinite(v) || v < 0 {
			return fmt.Errorf("ilbreplayopt: objective weight must be finite and >= 0, got %v", v)
		}
		total += v
	}
	if total <= 0 {
		return errors.New("ilbreplayopt: objective weights must sum to > 0")
	}
	scaleVals := []float64{
		o.Scaling.RefMeanLatencyMs, o.Scaling.RefP95LatencyMs,
		o.Scaling.RefCostPerDecision, o.Scaling.FailureRateScale, o.Scaling.DegradedRatioScale,
	}
	for _, v := range scaleVals {
		if !isFinite(v) || v <= 0 {
			return fmt.Errorf("ilbreplayopt: objective scaling must be finite and > 0, got %v", v)
		}
	}
	return nil
}

// Validate checks that all search bounds are finite, ordered, and within ilb.PolicyConfig domain.
func (b Bounds) Validate() error {
	openRanges := []FloatBound{b.EWMADecay, b.PeakDecay, b.DiscountGamma}
	for _, r := range openRanges {
		if !isFinite(r.Min) || !isFinite(r.Max) || r.Min > r.Max || r.Min <= 0 || r.Max >= 1 {
			return fmt.Errorf("ilbreplayopt: decay bound must lie strictly in (0, 1), got [%v, %v]", r.Min, r.Max)
		}
	}
	nonNegRanges := []FloatBound{b.UCB1Mu, b.Weight, b.TierHysteresis, b.CostSaturationUnits, b.FitSaturation}
	for _, r := range nonNegRanges {
		if !isFinite(r.Min) || !isFinite(r.Max) || r.Min > r.Max || r.Min < 0 {
			return fmt.Errorf("ilbreplayopt: non-negative bound invalid: [%v, %v]", r.Min, r.Max)
		}
	}
	if b.PeakDecay.Max < b.EWMADecay.Min {
		return errors.New("ilbreplayopt: peak_decay.max must be >= ewma_decay.min")
	}
	if b.LatencySaturationMs.Min < 0 || b.LatencySaturationMs.Min > b.LatencySaturationMs.Max {
		return fmt.Errorf("ilbreplayopt: invalid latency_saturation_ms bound [%d, %d]", b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
}

// ValidatePolicy verifies that every tunable field of pol lies inside b.
func (b Bounds) ValidatePolicy(pol ilb.PolicyConfig) error {
	checks := []struct {
		name string
		val  float64
		r    FloatBound
	}{
		{"ewma_decay", pol.EWMADecay, b.EWMADecay},
		{"peak_decay", pol.PeakDecay, b.PeakDecay},
		{"ucb1_mu", pol.UCB1Mu, b.UCB1Mu},
		{"discount_gamma", pol.DiscountGamma, b.DiscountGamma},
		{"weights.fit", pol.Weights.Fit, b.Weight},
		{"weights.load", pol.Weights.Load, b.Weight},
		{"weights.pressure", pol.Weights.Pressure, b.Weight},
		{"weights.latency", pol.Weights.Latency, b.Weight},
		{"weights.health", pol.Weights.Health, b.Weight},
		{"weights.cost", pol.Weights.Cost, b.Weight},
		{"tier_hysteresis", pol.TierHysteresis, b.TierHysteresis},
		{"cost_saturation_units", pol.CostSaturationUnits, b.CostSaturationUnits},
		{"fit_saturation", pol.FitSaturation, b.FitSaturation},
	}
	for _, c := range checks {
		if c.val < c.r.Min || c.val > c.r.Max {
			return fmt.Errorf("ilbreplayopt: policy %s=%v outside [%v, %v]", c.name, c.val, c.r.Min, c.r.Max)
		}
	}
	if pol.LatencySaturationMs < b.LatencySaturationMs.Min || pol.LatencySaturationMs > b.LatencySaturationMs.Max {
		return fmt.Errorf("ilbreplayopt: policy latency_saturation_ms=%d outside [%d, %d]",
			pol.LatencySaturationMs, b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}
