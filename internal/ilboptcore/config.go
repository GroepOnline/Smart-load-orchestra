// Package ilboptcore implements simulator-free ILB policy optimization
// primitives: Class-C config parsing, search bounds validation, deterministic
// ChaCha8 policy mutation, FMA-safe scoring, and generic hill-climbing.
package ilboptcore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/configs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// FloatRange defines inclusive [Min, Max] bounds for a tunable float parameter.
type FloatRange struct {
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Int64Range defines inclusive [Min, Max] bounds for a tunable int64 parameter.
type Int64Range struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

// SearchBounds constrains tunable policy parameters while excluding safety limits.
type SearchBounds struct {
	EWMADecay           FloatRange `json:"ewma_decay"`
	PeakDecay           FloatRange `json:"peak_decay"`
	UCB1Mu              FloatRange `json:"ucb1_mu"`
	DiscountGamma       FloatRange `json:"discount_gamma"`
	Weight              FloatRange `json:"weight"`
	TierHysteresis      FloatRange `json:"tier_hysteresis"`
	LatencySaturationMs Int64Range `json:"latency_saturation_ms"`
	CostSaturationUnits FloatRange `json:"cost_saturation_units"`
	FitSaturation       FloatRange `json:"fit_saturation"`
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

// ObjectiveConfig pairs weights and reference scaling constants.
type ObjectiveConfig struct {
	Weights ObjectiveWeights `json:"weights"`
	Scaling ObjectiveScaling `json:"scaling"`
}

// Settings holds Class-C optimizer defaults loaded from configs/ilb-optimizer.json.
type Settings struct {
	SchemaVersion  int             `json:"schema_version"`
	Iterations     int             `json:"iterations"`
	Seed           uint64          `json:"seed"`
	StepScale      float64         `json:"step_scale"`
	MinImprovement float64         `json:"min_improvement"`
	Objective      ObjectiveConfig `json:"objective"`
	Bounds         SearchBounds    `json:"bounds"`
}

var (
	defaultsOnce sync.Once
	defaultsVal  Settings
	defaultsErr  error
)

// DefaultSettings returns the validated Class-C settings from configs/ilb-optimizer.json.
func DefaultSettings() Settings {
	defaultsOnce.Do(func() { defaultsVal, defaultsErr = ParseSettings(configs.ILBOptimizerJSON) })
	if defaultsErr != nil {
		panic(fmt.Sprintf("ilboptcore: invalid embedded configs/ilb-optimizer.json: %v", defaultsErr))
	}
	return defaultsVal
}

// DefaultSearchBounds returns the validated Class-C search bounds.
func DefaultSearchBounds() SearchBounds { return DefaultSettings().Bounds }

// DefaultObjectiveWeights returns the validated Class-C objective weights.
func DefaultObjectiveWeights() ObjectiveWeights { return DefaultSettings().Objective.Weights }

// DefaultObjectiveScaling returns the validated Class-C objective scaling constants.
func DefaultObjectiveScaling() ObjectiveScaling { return DefaultSettings().Objective.Scaling }

// DefaultObjectiveConfig returns the validated Class-C objective configuration.
func DefaultObjectiveConfig() ObjectiveConfig { return DefaultSettings().Objective }

// ParseSettings decodes and validates a JSON optimizer configuration document.
func ParseSettings(raw []byte) (Settings, error) {
	var s Settings
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return Settings{}, fmt.Errorf("ilboptcore: decode optimizer config: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Settings{}, errors.New("ilboptcore: decode optimizer config: unexpected trailing data")
	}
	if err := s.Validate(); err != nil {
		return Settings{}, err
	}
	return s, nil
}

// LoadSettings reads, decodes, and validates an optimizer configuration JSON file.
func LoadSettings(path string) (Settings, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return Settings{}, fmt.Errorf("read optimizer config %s: %w", path, err)
	}
	s, err := ParseSettings(raw)
	if err != nil {
		return Settings{}, fmt.Errorf("parse optimizer config %s: %w", path, err)
	}
	return s, nil
}

// Validate checks settings integrity before running a search.
func (s Settings) Validate() error {
	if s.SchemaVersion != 1 {
		return fmt.Errorf("unsupported optimizer config schema_version %d (want 1)", s.SchemaVersion)
	}
	if err := ValidateSearchParams(s.Iterations, s.StepScale, s.MinImprovement); err != nil {
		return err
	}
	if err := s.Objective.Validate(); err != nil {
		return err
	}
	return s.Bounds.Validate()
}

// ValidateSearchParams validates shared search loop scalar parameters.
func ValidateSearchParams(iterations int, stepScale, minImprovement float64) error {
	if iterations < 0 {
		return fmt.Errorf("iterations must be >= 0, got %d", iterations)
	}
	if !isFinite(stepScale) || stepScale <= 0 || stepScale > 1 {
		return fmt.Errorf("step_scale must be finite and in (0, 1], got %v", stepScale)
	}
	if !isFinite(minImprovement) || minImprovement < 0 {
		return fmt.Errorf("min_improvement must be finite and >= 0, got %v", minImprovement)
	}
	return nil
}

// Validate checks that weights are finite, non-negative, and sum to > 0.
func (w ObjectiveWeights) Validate() error {
	var sum float64
	for _, v := range []float64{w.MeanLatency, w.P95Latency, w.FailureRate, w.DegradedRatio, w.Cost} {
		if !isFinite(v) || v < 0 {
			return fmt.Errorf("objective weight must be finite and >= 0, got %v", v)
		}
		sum += v
	}
	if sum <= 0 {
		return errors.New("objective weights must sum to > 0")
	}
	return nil
}

// Validate checks that all reference scaling constants are finite and > 0.
func (s ObjectiveScaling) Validate() error {
	for _, v := range []float64{s.RefMeanLatencyMs, s.RefP95LatencyMs, s.RefCostPerDecision, s.FailureRateScale, s.DegradedRatioScale} {
		if !isFinite(v) || v <= 0 {
			return fmt.Errorf("objective scaling must be finite and > 0, got %v", v)
		}
	}
	return nil
}

// Validate checks both weights and reference scaling constants.
func (o ObjectiveConfig) Validate() error {
	if err := o.Weights.Validate(); err != nil {
		return err
	}
	return o.Scaling.Validate()
}

// Validate checks that all bounds are finite, ordered, and within ilb.PolicyConfig domain.
func (b SearchBounds) Validate() error {
	for _, r := range []FloatRange{b.EWMADecay, b.PeakDecay, b.DiscountGamma} {
		if !isFinite(r.Min) || !isFinite(r.Max) || r.Min > r.Max || r.Min <= 0 || r.Max >= 1 {
			return fmt.Errorf("decay bound must lie strictly inside (0,1), got [%v, %v]", r.Min, r.Max)
		}
	}
	for _, r := range []FloatRange{b.UCB1Mu, b.Weight, b.TierHysteresis, b.CostSaturationUnits, b.FitSaturation} {
		if !isFinite(r.Min) || !isFinite(r.Max) || r.Min > r.Max || r.Min < 0 {
			return fmt.Errorf("non-negative bound invalid: [%v, %v]", r.Min, r.Max)
		}
	}
	if b.PeakDecay.Max < b.EWMADecay.Min {
		return fmt.Errorf("bound peak_decay max (%v) must be >= ewma_decay min (%v)", b.PeakDecay.Max, b.EWMADecay.Min)
	}
	if b.LatencySaturationMs.Min < 0 || b.LatencySaturationMs.Min > b.LatencySaturationMs.Max {
		return fmt.Errorf("bound latency_saturation_ms invalid: [%d, %d]", b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
}

// ValidatePolicy verifies that every tunable field of pol lies within b.
func (b SearchBounds) ValidatePolicy(pol ilb.PolicyConfig) error {
	for _, c := range []struct {
		name string
		val  float64
		r    FloatRange
	}{
		{"ewma_decay", pol.EWMADecay, b.EWMADecay}, {"peak_decay", pol.PeakDecay, b.PeakDecay},
		{"ucb1_mu", pol.UCB1Mu, b.UCB1Mu}, {"discount_gamma", pol.DiscountGamma, b.DiscountGamma},
		{"weights.fit", pol.Weights.Fit, b.Weight}, {"weights.load", pol.Weights.Load, b.Weight},
		{"weights.pressure", pol.Weights.Pressure, b.Weight}, {"weights.latency", pol.Weights.Latency, b.Weight},
		{"weights.health", pol.Weights.Health, b.Weight}, {"weights.cost", pol.Weights.Cost, b.Weight},
		{"tier_hysteresis", pol.TierHysteresis, b.TierHysteresis},
		{"cost_saturation_units", pol.CostSaturationUnits, b.CostSaturationUnits},
		{"fit_saturation", pol.FitSaturation, b.FitSaturation},
	} {
		if c.val < c.r.Min || c.val > c.r.Max {
			return fmt.Errorf("policy %s=%v outside search bounds [%v, %v]", c.name, c.val, c.r.Min, c.r.Max)
		}
	}
	if pol.LatencySaturationMs < b.LatencySaturationMs.Min || pol.LatencySaturationMs > b.LatencySaturationMs.Max {
		return fmt.Errorf("policy latency_saturation_ms=%d outside search bounds [%d, %d]",
			pol.LatencySaturationMs, b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
}

func isFinite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
