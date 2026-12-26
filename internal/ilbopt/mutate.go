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
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Int64Range defines inclusive [Min, Max] bounds for a tunable int64 parameter.
type Int64Range struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

// SearchBounds constrains all tunable policy parameters during mutation.
// Safety-critical limits (PSILimits, MaxErrorStreak, SourceClassCaps, etc.)
// are intentionally excluded so optimization never weakens safety envelopes.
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

// DefaultSearchBounds returns safe, validated search bounds loaded from
// configs/ilb-optimizer.json.
func DefaultSearchBounds() SearchBounds {
	return mustDefaultConfig().Bounds
}

func validateFloatRange(name string, r FloatRange, openUnitInterval bool) error {
	if math.IsNaN(r.Min) || math.IsInf(r.Min, 0) || math.IsNaN(r.Max) || math.IsInf(r.Max, 0) {
		return fmt.Errorf("bound %s must be finite, got [%v, %v]", name, r.Min, r.Max)
	}
	if r.Min > r.Max {
		return fmt.Errorf("bound %s min (%v) must be <= max (%v)", name, r.Min, r.Max)
	}
	if openUnitInterval {
		if !(r.Min > 0 && r.Max < 1) {
			return fmt.Errorf("bound %s must lie strictly inside (0,1), got [%v, %v]", name, r.Min, r.Max)
		}
		return nil
	}
	if r.Min < 0 {
		return fmt.Errorf("bound %s min must be >= 0, got %v", name, r.Min)
	}
	return nil
}

// Validate checks that every bound is finite, ordered (Min <= Max), and inside
// the valid domain of ilb.PolicyConfig.
func (b SearchBounds) Validate() error {
	checks := []struct {
		name     string
		r        FloatRange
		openUnit bool
	}{
		{"ewma_decay", b.EWMADecay, true},
		{"peak_decay", b.PeakDecay, true},
		{"discount_gamma", b.DiscountGamma, true},
		{"ucb1_mu", b.UCB1Mu, false},
		{"weight", b.Weight, false},
		{"tier_hysteresis", b.TierHysteresis, false},
		{"cost_saturation_units", b.CostSaturationUnits, false},
		{"fit_saturation", b.FitSaturation, false},
	}
	for _, c := range checks {
		if err := validateFloatRange(c.name, c.r, c.openUnit); err != nil {
			return err
		}
	}
	if b.PeakDecay.Max < b.EWMADecay.Min {
		return fmt.Errorf("bound peak_decay max (%v) must be >= ewma_decay min (%v)",
			b.PeakDecay.Max, b.EWMADecay.Min)
	}
	if b.LatencySaturationMs.Min < 0 || b.LatencySaturationMs.Min > b.LatencySaturationMs.Max {
		return fmt.Errorf("bound latency_saturation_ms must satisfy 0 <= min <= max, got [%d, %d]",
			b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
}

// ValidatePolicy verifies that every tunable parameter of pol lies within b so
// unchanged fields cannot leak out-of-bounds values across a sweep.
func (b SearchBounds) ValidatePolicy(pol ilb.PolicyConfig) error {
	floats := []struct {
		name string
		val  float64
		r    FloatRange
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
	for _, item := range floats {
		if item.val < item.r.Min || item.val > item.r.Max {
			return fmt.Errorf("policy %s=%v outside search bounds [%v, %v]", item.name, item.val, item.r.Min, item.r.Max)
		}
	}
	if pol.LatencySaturationMs < b.LatencySaturationMs.Min || pol.LatencySaturationMs > b.LatencySaturationMs.Max {
		return fmt.Errorf("policy latency_saturation_ms=%d outside search bounds [%d, %d]",
			pol.LatencySaturationMs, b.LatencySaturationMs.Min, b.LatencySaturationMs.Max)
	}
	return nil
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
				r := b.EWMADecay
				if p.PeakDecay < r.Max {
					r.Max = p.PeakDecay
				}
				next := perturbFloat(p.EWMADecay, r, rng, scale)
				if next > p.PeakDecay {
					next = p.PeakDecay
				}
				if next < b.EWMADecay.Min {
					next = b.EWMADecay.Min
				}
				p.EWMADecay = next
				return fmt.Sprintf("ewma_decay=%.4f", p.EWMADecay)
			},
		},
		{
			name: "peak_decay",
			apply: func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
				r := b.PeakDecay
				if p.EWMADecay > r.Min {
					r.Min = p.EWMADecay
				}
				next := perturbFloat(p.PeakDecay, r, rng, scale)
				if next < p.EWMADecay {
					next = p.EWMADecay
				}
				if next > b.PeakDecay.Max {
					next = b.PeakDecay.Max
				}
				p.PeakDecay = next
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
	if stepScale <= 0 || stepScale > 1 || math.IsNaN(stepScale) || math.IsInf(stepScale, 0) {
		return ilb.PolicyConfig{}, "", fmt.Errorf("step_scale must be finite and in (0, 1], got %v", stepScale)
	}
	if err := bounds.Validate(); err != nil {
		return ilb.PolicyConfig{}, "", fmt.Errorf("invalid search bounds: %w", err)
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
	if err := bounds.ValidatePolicy(cand); err != nil {
		return ilb.PolicyConfig{}, "", fmt.Errorf("mutated policy outside search bounds: %w", err)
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
	next = math.Round(next*10_000) / 10_000
	if next < r.Min {
		next = r.Min
	}
	if next > r.Max {
		next = r.Max
	}
	return next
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
