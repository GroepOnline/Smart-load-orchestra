package ilbopt

import (
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// FloatRange defines inclusive [Min, Max] bounds for a tunable float parameter.
type FloatRange struct {
	Min float64
	Max float64
}

// Int64Range defines inclusive [Min, Max] bounds for a tunable int64 parameter.
type Int64Range struct {
	Min int64
	Max int64
}

// SearchBounds constrains all tunable policy parameters during mutation.
// Safety-critical limits (PSILimits, MaxErrorStreak, SourceClassCaps, etc.)
// are intentionally excluded so optimization never weakens safety envelopes.
type SearchBounds struct {
	EWMADecay           FloatRange
	PeakDecay           FloatRange
	UCB1Mu              FloatRange
	DiscountGamma       FloatRange
	Weight              FloatRange
	TierHysteresis      FloatRange
	LatencySaturationMs Int64Range
	CostSaturationUnits FloatRange
	FitSaturation       FloatRange
}

// DefaultSearchBounds returns safe, validated search bounds for ILB policy
// optimization.
func DefaultSearchBounds() SearchBounds {
	return SearchBounds{
		EWMADecay:           FloatRange{Min: 0.05, Max: 0.95},
		PeakDecay:           FloatRange{Min: 0.05, Max: 0.98},
		UCB1Mu:              FloatRange{Min: 0.05, Max: 2.50},
		DiscountGamma:       FloatRange{Min: 0.80, Max: 0.995},
		Weight:              FloatRange{Min: 0.05, Max: 5.00},
		TierHysteresis:      FloatRange{Min: 0.00, Max: 0.50},
		LatencySaturationMs: Int64Range{Min: 100, Max: 2000},
		CostSaturationUnits: FloatRange{Min: 100, Max: 5000},
		FitSaturation:       FloatRange{Min: 1.00, Max: 5.00},
	}
}

// ClonePolicy returns a deep copy of pol so mutations never alias maps.
func ClonePolicy(pol ilb.PolicyConfig) ilb.PolicyConfig {
	cp := pol
	if pol.SourceClassCaps != nil {
		cp.SourceClassCaps = maps.Clone(pol.SourceClassCaps)
	}
	return cp
}

type paramMutator struct {
	name  string
	apply func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string
}

func tunableParams() []paramMutator {
	return []paramMutator{
		{
			name: "ewma_decay",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.EWMADecay = perturbFloat(p.EWMADecay, b.EWMADecay, rng, scale)
				return fmt.Sprintf("ewma_decay=%.4f", p.EWMADecay)
			},
		},
		{
			name: "peak_decay",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.PeakDecay = perturbFloat(p.PeakDecay, b.PeakDecay, rng, scale)
				return fmt.Sprintf("peak_decay=%.4f", p.PeakDecay)
			},
		},
		{
			name: "ucb1_mu",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.UCB1Mu = perturbFloat(p.UCB1Mu, b.UCB1Mu, rng, scale)
				return fmt.Sprintf("ucb1_mu=%.4f", p.UCB1Mu)
			},
		},
		{
			name: "discount_gamma",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.DiscountGamma = perturbFloat(p.DiscountGamma, b.DiscountGamma, rng, scale)
				return fmt.Sprintf("discount_gamma=%.4f", p.DiscountGamma)
			},
		},
		{
			name: "weights.fit",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Fit = perturbFloat(p.Weights.Fit, b.Weight, rng, scale)
				return fmt.Sprintf("weights.fit=%.4f", p.Weights.Fit)
			},
		},
		{
			name: "weights.load",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Load = perturbFloat(p.Weights.Load, b.Weight, rng, scale)
				return fmt.Sprintf("weights.load=%.4f", p.Weights.Load)
			},
		},
		{
			name: "weights.pressure",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Pressure = perturbFloat(p.Weights.Pressure, b.Weight, rng, scale)
				return fmt.Sprintf("weights.pressure=%.4f", p.Weights.Pressure)
			},
		},
		{
			name: "weights.latency",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Latency = perturbFloat(p.Weights.Latency, b.Weight, rng, scale)
				return fmt.Sprintf("weights.latency=%.4f", p.Weights.Latency)
			},
		},
		{
			name: "weights.health",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Health = perturbFloat(p.Weights.Health, b.Weight, rng, scale)
				return fmt.Sprintf("weights.health=%.4f", p.Weights.Health)
			},
		},
		{
			name: "weights.cost",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.Weights.Cost = perturbFloat(p.Weights.Cost, b.Weight, rng, scale)
				return fmt.Sprintf("weights.cost=%.4f", p.Weights.Cost)
			},
		},
		{
			name: "tier_hysteresis",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.TierHysteresis = perturbFloat(p.TierHysteresis, b.TierHysteresis, rng, scale)
				return fmt.Sprintf("tier_hysteresis=%.4f", p.TierHysteresis)
			},
		},
		{
			name: "latency_saturation_ms",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.LatencySaturationMs = perturbInt64(p.LatencySaturationMs, b.LatencySaturationMs, rng, scale)
				return fmt.Sprintf("latency_saturation_ms=%d", p.LatencySaturationMs)
			},
		},
		{
			name: "cost_saturation_units",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.CostSaturationUnits = perturbFloat(p.CostSaturationUnits, b.CostSaturationUnits, rng, scale)
				return fmt.Sprintf("cost_saturation_units=%.4f", p.CostSaturationUnits)
			},
		},
		{
			name: "fit_saturation",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				p.FitSaturation = perturbFloat(p.FitSaturation, b.FitSaturation, rng, scale)
				return fmt.Sprintf("fit_saturation=%.4f", p.FitSaturation)
			},
		},
	}
}

// Mutate perturbs 1 to 3 tunable policy parameters deterministically within
// bounds using rng and returns the mutated policy and a summary of changes.
func Mutate(base ilb.PolicyConfig, rng *rand.Rand, bounds SearchBounds, stepScale float64) (ilb.PolicyConfig, string, error) {
	if stepScale <= 0 || math.IsNaN(stepScale) || math.IsInf(stepScale, 0) {
		stepScale = 0.25
	}
	cand := ClonePolicy(base)
	params := tunableParams()
	count := 1 + rng.IntN(3)
	perm := rng.Perm(len(params))
	changes := make([]string, 0, count)
	for i := range count {
		changes = append(changes, params[perm[i]].apply(&cand, rng, bounds, stepScale))
	}
	if err := cand.Validate(); err != nil {
		return ilb.PolicyConfig{}, "", fmt.Errorf("mutated policy invalid: %w", err)
	}
	return cand, strings.Join(changes, ","), nil
}

func perturbFloat(current float64, r FloatRange, rng *rand.Rand, scale float64) float64 {
	span := r.Max - r.Min
	if span <= 0 {
		return r.Min
	}
	delta := (rng.Float64()*2.0 - 1.0) * span * scale
	next := current + delta
	if next < r.Min {
		next = r.Min
	}
	if next > r.Max {
		next = r.Max
	}
	return math.Round(next*10_000) / 10_000
}

func perturbInt64(current int64, r Int64Range, rng *rand.Rand, scale float64) int64 {
	span := float64(r.Max - r.Min)
	if span <= 0 {
		return r.Min
	}
	delta := int64(math.Round((rng.Float64()*2.0 - 1.0) * span * scale))
	next := current + delta
	if next < r.Min {
		next = r.Min
	}
	if next > r.Max {
		next = r.Max
	}
	return next
}
