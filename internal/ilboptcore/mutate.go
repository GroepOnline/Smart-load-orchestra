package ilboptcore

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// ClonePolicy returns a deep copy of pol so mutations never alias maps.
func ClonePolicy(pol ilb.PolicyConfig) ilb.PolicyConfig {
	cp := pol
	if pol.SourceClassCaps != nil {
		cp.SourceClassCaps = maps.Clone(pol.SourceClassCaps)
	}
	return cp
}

// NewSearchRNG returns a deterministic ChaCha8 PRNG seeded for ILB policy search.
func NewSearchRNG(seed uint64) *rand.Rand {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[0:8], seed)
	key[31] = 0x5d
	return rand.New(rand.NewChaCha8(key)) //nolint:gosec // deterministic non-cryptographic search PRNG
}

type paramMutator func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string

func floatMutator(name string, field func(*ilb.PolicyConfig) *float64, bounds func(SearchBounds) FloatRange) paramMutator {
	return func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, scale float64) string {
		target := field(p)
		*target = perturbFloat(*target, bounds(b), rng, scale)
		return fmt.Sprintf("%s=%.4f", name, *target)
	}
}

func tunableParams() []paramMutator {
	weightBounds := func(b SearchBounds) FloatRange { return b.Weight }
	return []paramMutator{
		func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, s float64) string {
			r := b.EWMADecay
			r.Max = min(r.Max, p.PeakDecay)
			p.EWMADecay = clampFloat(perturbFloat(p.EWMADecay, r, rng, s), b.EWMADecay.Min, p.PeakDecay)
			return fmt.Sprintf("ewma_decay=%.4f", p.EWMADecay)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, s float64) string {
			r := b.PeakDecay
			r.Min = max(r.Min, p.EWMADecay)
			p.PeakDecay = clampFloat(perturbFloat(p.PeakDecay, r, rng, s), p.EWMADecay, b.PeakDecay.Max)
			return fmt.Sprintf("peak_decay=%.4f", p.PeakDecay)
		},
		floatMutator("ucb1_mu", func(p *ilb.PolicyConfig) *float64 { return &p.UCB1Mu }, func(b SearchBounds) FloatRange { return b.UCB1Mu }),
		floatMutator("discount_gamma", func(p *ilb.PolicyConfig) *float64 { return &p.DiscountGamma }, func(b SearchBounds) FloatRange { return b.DiscountGamma }),
		floatMutator("weights.fit", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Fit }, weightBounds),
		floatMutator("weights.load", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Load }, weightBounds),
		floatMutator("weights.pressure", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Pressure }, weightBounds),
		floatMutator("weights.latency", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Latency }, weightBounds),
		floatMutator("weights.health", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Health }, weightBounds),
		floatMutator("weights.cost", func(p *ilb.PolicyConfig) *float64 { return &p.Weights.Cost }, weightBounds),
		floatMutator("tier_hysteresis", func(p *ilb.PolicyConfig) *float64 { return &p.TierHysteresis }, func(b SearchBounds) FloatRange { return b.TierHysteresis }),
		func(p *ilb.PolicyConfig, rng *rand.Rand, b SearchBounds, s float64) string {
			p.LatencySaturationMs = perturbInt64(p.LatencySaturationMs, b.LatencySaturationMs, rng, s)
			return fmt.Sprintf("latency_saturation_ms=%d", p.LatencySaturationMs)
		},
		floatMutator("cost_saturation_units", func(p *ilb.PolicyConfig) *float64 { return &p.CostSaturationUnits }, func(b SearchBounds) FloatRange { return b.CostSaturationUnits }),
		floatMutator("fit_saturation", func(p *ilb.PolicyConfig) *float64 { return &p.FitSaturation }, func(b SearchBounds) FloatRange { return b.FitSaturation }),
	}
}

// Mutate perturbs 1 to 3 tunable policy parameters deterministically within
// bounds using rng and returns the mutated policy and a summary of changes.
func Mutate(base ilb.PolicyConfig, rng *rand.Rand, bounds SearchBounds, stepScale float64) (ilb.PolicyConfig, string, error) {
	if !isFinite(stepScale) || stepScale <= 0 || stepScale > 1 {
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
		changes = append(changes, params[perm[i]](&cand, rng, bounds, stepScale))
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
	next := clampFloat(current+(rng.Float64()*2.0-1.0)*span*scale, r.Min, r.Max)
	return clampFloat(math.Round(next*10_000)/10_000, r.Min, r.Max)
}

func perturbInt64(current int64, r Int64Range, rng *rand.Rand, scale float64) int64 {
	span := float64(r.Max - r.Min)
	if span <= 0 {
		return r.Min
	}
	delta := int64(math.Round((rng.Float64()*2.0 - 1.0) * span * scale))
	return min(max(current+delta, r.Min), r.Max)
}

func clampFloat(v, lo, hi float64) float64 {
	return min(max(v, lo), hi)
}
