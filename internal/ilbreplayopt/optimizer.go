package ilbreplayopt

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// OptimizeRequest configures one bounded replay-only policy optimization pass.
type OptimizeRequest struct {
	BasePolicy    ilb.PolicyConfig
	ReplayJSONL   []byte
	MaxIterations int
	Seed          uint64
	Settings      *Settings
}

// OptimizeResult summarizes the outcome of one bounded replay optimization pass.
type OptimizeResult struct {
	IterationsRun    int
	KeptCount        int
	BaselineScore    float64
	BestScore        float64
	BestPolicy       ilb.PolicyConfig
	SafetyViolations []string
}

// NewControlOptimizer returns a production control.ILBPolicyOptimizer backed by
// the pure replay-only optimizer (with zero dependency on internal/ilbsim).
// Because there is no synthetic simulator suite to blend against in production,
// req.ReplayWeight is not used for blending (100% replay objective).
func NewControlOptimizer() control.ILBPolicyOptimizer {
	return control.ILBPolicyOptimizerFunc(func(ctx context.Context, req control.ILBOptimizeRequest) (control.ILBOptimizeResult, error) {
		res, err := OptimizeContext(ctx, OptimizeRequest{
			BasePolicy:    req.BasePolicy,
			ReplayJSONL:   req.ReplayJSONL,
			MaxIterations: req.MaxIterations,
			Seed:          req.Seed,
		})
		return control.ILBOptimizeResult{
			IterationsRun:    res.IterationsRun,
			KeptCount:        res.KeptCount,
			BaselineScore:    res.BaselineScore,
			BestScore:        res.BestScore,
			BestPolicy:       res.BestPolicy,
			SafetyViolations: res.SafetyViolations,
		}, err
	})
}

func prepareOptimizeContext(ctx context.Context, req OptimizeRequest) (Settings, ReplayBundle, ReplayEvaluation, error) {
	if err := ctx.Err(); err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, err
	}
	settings := DefaultSettings()
	if req.Settings != nil {
		settings = *req.Settings
	}
	if err := settings.Validate(); err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, err
	}
	if err := req.BasePolicy.Validate(); err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, fmt.Errorf("ilbreplayopt: invalid base policy: %w", err)
	}
	if err := settings.Bounds.ValidatePolicy(req.BasePolicy); err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, err
	}
	bundle, err := LoadReplayBundle(bytes.NewReader(req.ReplayJSONL))
	if err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, err
	}
	baseEval, err := EvaluateReplay(req.BasePolicy, bundle, settings.Objective)
	if err != nil {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, err
	}
	if len(baseEval.Violations) > 0 {
		return Settings{}, ReplayBundle{}, ReplayEvaluation{}, fmt.Errorf("ilbreplayopt: baseline policy failed safety gate: %s", baseEval.Violations[0])
	}
	return settings, bundle, baseEval, nil
}

// OptimizeContext executes a deterministic, context-bounded hill-climbing pass
// over tunable ILB policy parameters using anonymized telemetry replay.
func OptimizeContext(ctx context.Context, req OptimizeRequest) (OptimizeResult, error) {
	settings, bundle, baseEval, err := prepareOptimizeContext(ctx, req)
	if err != nil {
		return OptimizeResult{}, err
	}

	iterations := req.MaxIterations
	if iterations <= 0 {
		iterations = settings.Iterations
	}
	seed := req.Seed
	if seed == 0 {
		seed = settings.Seed
	}
	rng := newSearchRNG(seed)
	out := OptimizeResult{
		BaselineScore: baseEval.ObjectiveScore,
		BestScore:     baseEval.ObjectiveScore,
		BestPolicy:    clonePolicy(req.BasePolicy),
	}

	for iter := 1; iter <= iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		cand, err := mutatePolicy(out.BestPolicy, rng, settings.Bounds, settings.StepScale)
		if err != nil {
			return OptimizeResult{}, fmt.Errorf("ilbreplayopt: iteration %d mutate: %w", iter, err)
		}
		eval, err := EvaluateReplay(cand, bundle, settings.Objective)
		if err != nil {
			return OptimizeResult{}, fmt.Errorf("ilbreplayopt: iteration %d evaluate: %w", iter, err)
		}
		out.IterationsRun = iter
		if len(eval.Violations) == 0 && eval.ObjectiveScore < out.BestScore-settings.MinImprovement {
			out.BestScore = eval.ObjectiveScore
			out.BestPolicy = cand
			out.KeptCount++
		}
	}
	return out, nil
}

func newSearchRNG(seed uint64) *rand.Rand {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[0:8], seed)
	key[31] = 0x73
	return rand.New(rand.NewChaCha8(key)) //nolint:gosec // deterministic non-cryptographic search PRNG
}

func clonePolicy(pol ilb.PolicyConfig) ilb.PolicyConfig {
	cp := pol
	if pol.SourceClassCaps != nil {
		cp.SourceClassCaps = maps.Clone(pol.SourceClassCaps)
	}
	return cp
}

type fieldMutation func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, scale float64)

func policyMutations() []fieldMutation {
	return []fieldMutation{
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			r := b.EWMADecay
			r.Max = min(r.Max, p.PeakDecay)
			p.EWMADecay = clampFloat(stepFloat(p.EWMADecay, r, rng, s), b.EWMADecay.Min, p.PeakDecay)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			r := b.PeakDecay
			r.Min = max(r.Min, p.EWMADecay)
			p.PeakDecay = clampFloat(stepFloat(p.PeakDecay, r, rng, s), p.EWMADecay, b.PeakDecay.Max)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.UCB1Mu = stepFloat(p.UCB1Mu, b.UCB1Mu, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.DiscountGamma = stepFloat(p.DiscountGamma, b.DiscountGamma, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Fit = stepFloat(p.Weights.Fit, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Load = stepFloat(p.Weights.Load, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Pressure = stepFloat(p.Weights.Pressure, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Latency = stepFloat(p.Weights.Latency, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Health = stepFloat(p.Weights.Health, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.Weights.Cost = stepFloat(p.Weights.Cost, b.Weight, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.TierHysteresis = stepFloat(p.TierHysteresis, b.TierHysteresis, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			span := float64(b.LatencySaturationMs.Max - b.LatencySaturationMs.Min)
			if span <= 0 {
				p.LatencySaturationMs = b.LatencySaturationMs.Min
				return
			}
			delta := int64(math.Round((rng.Float64()*2.0 - 1.0) * span * s))
			p.LatencySaturationMs = min(max(p.LatencySaturationMs+delta, b.LatencySaturationMs.Min), b.LatencySaturationMs.Max)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.CostSaturationUnits = stepFloat(p.CostSaturationUnits, b.CostSaturationUnits, rng, s)
		},
		func(p *ilb.PolicyConfig, rng *rand.Rand, b Bounds, s float64) {
			p.FitSaturation = stepFloat(p.FitSaturation, b.FitSaturation, rng, s)
		},
	}
}

func mutatePolicy(base ilb.PolicyConfig, rng *rand.Rand, bounds Bounds, scale float64) (ilb.PolicyConfig, error) {
	cand := clonePolicy(base)
	muts := policyMutations()
	count := 1 + rng.IntN(3)
	perm := rng.Perm(len(muts))
	for i := range count {
		muts[perm[i]](&cand, rng, bounds, scale)
	}
	if err := cand.Validate(); err != nil {
		return ilb.PolicyConfig{}, err
	}
	if err := bounds.ValidatePolicy(cand); err != nil {
		return ilb.PolicyConfig{}, err
	}
	return cand, nil
}

func stepFloat(cur float64, r FloatBound, rng *rand.Rand, scale float64) float64 {
	span := r.Max - r.Min
	if span <= 0 {
		return r.Min
	}
	next := clampFloat(cur+(rng.Float64()*2.0-1.0)*span*scale, r.Min, r.Max)
	return clampFloat(math.Round(next*10_000)/10_000, r.Min, r.Max)
}

func clampFloat(v, lo, hi float64) float64 {
	return min(max(v, lo), hi)
}
