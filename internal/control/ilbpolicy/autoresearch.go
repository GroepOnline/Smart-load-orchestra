package ilbpolicy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	defaultAutoresearchInterval       = 15 * time.Minute
	defaultAutoresearchReplayWindow   = time.Hour
	defaultAutoresearchMaxEvents      = 5000
	hardCapAutoresearchMaxEvents      = 10000
	defaultAutoresearchMaxBytes       = 4 << 20 // 4 MiB
	hardCapAutoresearchMaxBytes       = 8 << 20 // 8 MiB
	defaultAutoresearchMaxIterations  = 8
	hardCapAutoresearchMaxIterations  = 20
	defaultAutoresearchTimeBudget     = 10 * time.Second
	hardCapAutoresearchTimeBudget     = 30 * time.Second
	defaultAutoresearchReplayWeight   = 0.5
	defaultAutoresearchMinObs         = int64(100)
	defaultAutoresearchMinWindowSec   = int64(300)
	autoresearchExportTimeoutFraction = 4
)

var (
	// ErrReplayBundleTooLarge is returned when an exported anonymized replay bundle exceeds the configured memory cap.
	ErrReplayBundleTooLarge = errors.New("control: anonymized replay bundle exceeded memory cap")
	// ErrPolicyOptimizerNotConfigured is returned when ILB autoresearch is enabled or invoked without an ILBPolicyOptimizer adapter.
	ErrPolicyOptimizerNotConfigured = errors.New("control: ILB policy optimizer not configured")
	// ErrReplayExporterNotConfigured is returned when ILB autoresearch is enabled without an ILBReplayExporter adapter.
	ErrReplayExporterNotConfigured = errors.New("control: ILB replay exporter not configured")
)

// ReplayExportParams constrains the live telemetry window exported into an
// anonymized JSONL replay bundle for in-process autoresearch.
type ReplayExportParams struct {
	SinceMs   int64
	UntilMs   int64
	MaxEvents int
}

// ReplayExporter writes an anonymized JSONL replay bundle to w and returns
// the total number of exported records.
type ReplayExporter interface {
	ExportReplayBundle(ctx context.Context, w io.Writer, params ReplayExportParams) (int, error)
}

// ReplayExporterFunc adapts a plain function to ReplayExporter.
type ReplayExporterFunc func(ctx context.Context, w io.Writer, params ReplayExportParams) (int, error)

// ExportReplayBundle calls f(ctx, w, params).
func (f ReplayExporterFunc) ExportReplayBundle(ctx context.Context, w io.Writer, params ReplayExportParams) (int, error) {
	return f(ctx, w, params)
}

// OptimizeRequest carries the anonymized JSONL replay bundle and bounded
// optimization budget passed to a PolicyOptimizer implementation.
type OptimizeRequest struct {
	BasePolicy    ilb.PolicyConfig
	ReplayJSONL   []byte
	MaxIterations int
	ReplayWeight  float64
	Seed          uint64
}

// OptimizeResult captures the bounded optimization outcome returned by a
// PolicyOptimizer implementation.
type OptimizeResult struct {
	IterationsRun    int
	KeptCount        int
	BaselineScore    float64
	BestScore        float64
	BestPolicy       ilb.PolicyConfig
	SafetyViolations []string
}

// PolicyOptimizer executes bounded candidate policy optimization against an
// exported replay bundle without coupling the control plane to the simulator.
type PolicyOptimizer interface {
	OptimizeILBPolicy(ctx context.Context, req OptimizeRequest) (OptimizeResult, error)
}

// PolicyOptimizerFunc adapts a plain function to PolicyOptimizer.
type PolicyOptimizerFunc func(ctx context.Context, req OptimizeRequest) (OptimizeResult, error)

// OptimizeILBPolicy calls f(ctx, req).
func (f PolicyOptimizerFunc) OptimizeILBPolicy(ctx context.Context, req OptimizeRequest) (OptimizeResult, error) {
	return f(ctx, req)
}

// WeightsFileConfig is the Class-C JSON weights block in control-plane.json.
type WeightsFileConfig struct {
	Fit      float64 `json:"fit"`
	Load     float64 `json:"load"`
	Pressure float64 `json:"pressure"`
	Latency  float64 `json:"latency"`
	Health   float64 `json:"health"`
	Cost     float64 `json:"cost"`
}

// PSILimitsFileConfig is the Class-C JSON PSI limits block in control-plane.json.
type PSILimitsFileConfig struct {
	CPUAvg10MicroPct    int64 `json:"cpu_avg10_micro_pct"`
	MemoryAvg10MicroPct int64 `json:"memory_avg10_micro_pct"`
	IOAvg10MicroPct     int64 `json:"io_avg10_micro_pct"`
	MaxAgeMs            int64 `json:"max_age_ms"`
}

// PolicyFileConfig is the Class-C JSON ILB policy block in control-plane.json.
type PolicyFileConfig struct {
	EWMADecay               float64             `json:"ewma_decay"`
	PeakDecay               float64             `json:"peak_decay"`
	UCB1Mu                  float64             `json:"ucb1_mu"`
	DiscountGamma           float64             `json:"discount_gamma"`
	Weights                 WeightsFileConfig   `json:"weights"`
	PSILimits               PSILimitsFileConfig `json:"psi_limits"`
	MaxErrorStreak          int64               `json:"max_error_streak"`
	ErrorStreakCooldownMS   int64               `json:"error_streak_cooldown_ms"`
	LatencySaturationMS     int64               `json:"latency_saturation_ms"`
	CostSaturationUnits     float64             `json:"cost_saturation_units"`
	FitSaturation           float64             `json:"fit_saturation"`
	TierHysteresis          float64             `json:"tier_hysteresis"`
	TopKPerBudget           int                 `json:"top_k_per_budget"`
	MaxBurstStartsPerMinute int64               `json:"max_burst_starts_per_minute"`
	SourceClassCaps         map[string]int64    `json:"source_class_caps"`
	MinEstimatedUnits       int64               `json:"min_estimated_units"`
}

// ToPolicy converts the JSON file representation into ilb.PolicyConfig.
func (f PolicyFileConfig) ToPolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay: f.EWMADecay, PeakDecay: f.PeakDecay, UCB1Mu: f.UCB1Mu,
		DiscountGamma: f.DiscountGamma,
		Weights: ilb.Weights{
			Fit: f.Weights.Fit, Load: f.Weights.Load, Pressure: f.Weights.Pressure,
			Latency: f.Weights.Latency, Health: f.Weights.Health, Cost: f.Weights.Cost,
		},
		PSILimits: ilb.PSILimits{
			CPUAvg10: f.PSILimits.CPUAvg10MicroPct, MemoryAvg10: f.PSILimits.MemoryAvg10MicroPct,
			IOAvg10: f.PSILimits.IOAvg10MicroPct, MaxAgeMs: f.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak: f.MaxErrorStreak, ErrorStreakCooldownMs: f.ErrorStreakCooldownMS,
		LatencySaturationMs: f.LatencySaturationMS, CostSaturationUnits: f.CostSaturationUnits,
		FitSaturation: f.FitSaturation, TierHysteresis: f.TierHysteresis,
		TopKPerBudget: f.TopKPerBudget, MaxBurstStartsPerMinute: f.MaxBurstStartsPerMinute,
		SourceClassCaps: f.SourceClassCaps, MinEstimatedUnits: f.MinEstimatedUnits,
	}
}

// AutoresearchFileConfig is the optional Class-C JSON configuration block
// in configs/control-plane.json for the leased in-process ILB autoresearch worker.
type AutoresearchFileConfig struct {
	Enabled               bool    `json:"enabled"`
	IntervalMS            int64   `json:"interval_ms,omitempty"`
	ReplayWindowMS        int64   `json:"replay_window_ms,omitempty"`
	MaxReplayEvents       int     `json:"max_replay_events,omitempty"`
	MaxReplayBytes        int64   `json:"max_replay_bytes,omitempty"`
	MaxIterations         int     `json:"max_iterations,omitempty"`
	TimeBudgetMS          int64   `json:"time_budget_ms,omitempty"`
	ReplayWeight          float64 `json:"replay_weight,omitempty"`
	MinObservations       int64   `json:"min_observations,omitempty"`
	MinObservationWindowS int64   `json:"min_observation_window_s,omitempty"`
	Seed                  uint64  `json:"seed,omitempty"`
}

// ToConfig converts the JSON file representation into AutoresearchConfig.
func (f AutoresearchFileConfig) ToConfig() AutoresearchConfig {
	return AutoresearchConfig{
		Enabled:               f.Enabled,
		Interval:              time.Duration(f.IntervalMS) * time.Millisecond,
		ReplayWindow:          time.Duration(f.ReplayWindowMS) * time.Millisecond,
		MaxReplayEvents:       f.MaxReplayEvents,
		MaxReplayBytes:        f.MaxReplayBytes,
		MaxIterations:         f.MaxIterations,
		TimeBudget:            time.Duration(f.TimeBudgetMS) * time.Millisecond,
		ReplayWeight:          f.ReplayWeight,
		MinObservations:       f.MinObservations,
		MinObservationWindowS: f.MinObservationWindowS,
		Seed:                  f.Seed,
	}
}

// Validate checks that the JSON file configuration values are valid.
func (f AutoresearchFileConfig) Validate() error {
	return f.ToConfig().Validate()
}

// AutoresearchConfig bounds the leased in-process Go ILB autoresearch worker.
type AutoresearchConfig struct {
	Enabled               bool
	Interval              time.Duration
	ReplayWindow          time.Duration
	MaxReplayEvents       int
	MaxReplayBytes        int64
	MaxIterations         int
	TimeBudget            time.Duration
	ReplayWeight          float64
	MinObservations       int64
	MinObservationWindowS int64
	Seed                  uint64
}

// Validate checks that all configured bounds and durations are non-negative and finite.
func (c AutoresearchConfig) Validate() error {
	if c.Interval < 0 || c.ReplayWindow < 0 || c.TimeBudget < 0 {
		return errors.New("control: ILBAutoresearch durations must be >= 0")
	}
	if c.MaxReplayEvents < 0 || c.MaxReplayBytes < 0 || c.MaxIterations < 0 {
		return errors.New("control: ILBAutoresearch numeric limits must be >= 0")
	}
	if c.MinObservations < 0 || c.MinObservationWindowS < 0 {
		return errors.New("control: ILBAutoresearch shadow promotion gates must be >= 0")
	}
	if math.IsNaN(c.ReplayWeight) || math.IsInf(c.ReplayWeight, 0) || c.ReplayWeight < 0 || c.ReplayWeight > 1 {
		return errors.New("control: ILBAutoresearch ReplayWeight must be finite and in [0, 1]")
	}
	return nil
}

// Effective returns the config with defaults and hard safety caps applied.
func (c AutoresearchConfig) Effective() AutoresearchConfig {
	out := c
	if out.Interval <= 0 {
		out.Interval = defaultAutoresearchInterval
	}
	if out.ReplayWindow <= 0 {
		out.ReplayWindow = defaultAutoresearchReplayWindow
	}
	if out.MaxReplayEvents <= 0 {
		out.MaxReplayEvents = defaultAutoresearchMaxEvents
	}
	out.MaxReplayEvents = min(out.MaxReplayEvents, hardCapAutoresearchMaxEvents)
	if out.MaxReplayBytes <= 0 {
		out.MaxReplayBytes = defaultAutoresearchMaxBytes
	}
	out.MaxReplayBytes = min(out.MaxReplayBytes, hardCapAutoresearchMaxBytes)
	if out.MaxIterations <= 0 {
		out.MaxIterations = defaultAutoresearchMaxIterations
	}
	out.MaxIterations = min(out.MaxIterations, hardCapAutoresearchMaxIterations)
	if out.TimeBudget <= 0 {
		out.TimeBudget = defaultAutoresearchTimeBudget
	}
	out.TimeBudget = min(out.TimeBudget, hardCapAutoresearchTimeBudget)
	if out.ReplayWeight <= 0 {
		out.ReplayWeight = defaultAutoresearchReplayWeight
	}
	if out.MinObservations <= 0 {
		out.MinObservations = defaultAutoresearchMinObs
	}
	if out.MinObservationWindowS <= 0 {
		out.MinObservationWindowS = defaultAutoresearchMinWindowSec
	}
	return out
}

// AutoresearchPassResult summarizes one bounded in-process autoresearch pass.
type AutoresearchPassResult struct {
	ExportedRecords int
	IterationsRun   int
	KeptCount       int
	BaselineScore   float64
	BestScore       float64
	Staged          bool
	ShadowDigest    string
	CandidateDigest string
	SkippedReason   string
}

type boundedReplayBuffer struct {
	buf bytes.Buffer
	max int64
}

func (b *boundedReplayBuffer) Write(p []byte) (int, error) {
	if int64(b.buf.Len())+int64(len(p)) > b.max {
		return 0, ErrReplayBundleTooLarge
	}
	return b.buf.Write(p)
}

// AutoresearchPassInput carries the runtime dependencies for RunAutoresearchPass.
type AutoresearchPassInput struct {
	Config       AutoresearchConfig
	Exporter     ReplayExporter
	Optimizer    PolicyOptimizer
	Now          time.Time
	ActivePolicy ilb.PolicyConfig
	ActiveDigest string
	BaseRev      int64
	DryRun       bool
	StageShadow  func(ctx context.Context, baseRev int64, candidate ilb.PolicyConfig, cfg AutoresearchConfig) (string, error)
}

// RunAutoresearchPass exports recent anonymized telemetry, runs bounded
// optimization, verifies zero safety violations, and stages any winning
// candidate into shadow mode via the provided CAS callback.
func RunAutoresearchPass(ctx context.Context, in AutoresearchPassInput) (AutoresearchPassResult, error) {
	cfg := in.Config.Effective()
	passCtx, cancelPass := context.WithTimeout(ctx, cfg.TimeBudget)
	defer cancelPass()

	exportBudget := max(cfg.TimeBudget/autoresearchExportTimeoutFraction, time.Second)
	exportCtx, cancelExport := context.WithTimeout(passCtx, exportBudget)
	var buf boundedReplayBuffer
	buf.max = cfg.MaxReplayBytes
	exported, err := in.Exporter.ExportReplayBundle(exportCtx, &buf, ReplayExportParams{
		SinceMs:   in.Now.Add(-cfg.ReplayWindow).UnixMilli(),
		UntilMs:   in.Now.UnixMilli(),
		MaxEvents: cfg.MaxReplayEvents,
	})
	cancelExport()
	if err != nil {
		return AutoresearchPassResult{}, fmt.Errorf("control: export ILB replay bundle: %w", err)
	}
	if exported == 0 || buf.buf.Len() == 0 {
		return AutoresearchPassResult{SkippedReason: "no telemetry records in replay window"}, nil
	}

	seed := cfg.Seed
	if seed == 0 {
		seed = uint64(max(in.Now.Unix()/60, 1))
	}

	optRes, err := in.Optimizer.OptimizeILBPolicy(passCtx, OptimizeRequest{
		BasePolicy:    in.ActivePolicy,
		ReplayJSONL:   buf.buf.Bytes(),
		MaxIterations: cfg.MaxIterations,
		ReplayWeight:  cfg.ReplayWeight,
		Seed:          seed,
	})
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return AutoresearchPassResult{}, fmt.Errorf("control: in-process ILB optimize: %w", err)
	}
	out := AutoresearchPassResult{
		ExportedRecords: exported,
		IterationsRun:   optRes.IterationsRun,
		KeptCount:       optRes.KeptCount,
		BaselineScore:   optRes.BaselineScore,
		BestScore:       optRes.BestScore,
	}
	return StageCandidate(ctx, in, cfg, optRes, out)
}

// StageCandidate validates optimization results and stages a winning,
// safety-violation-free candidate into shadow mode via in.StageShadow.
func StageCandidate(ctx context.Context, in AutoresearchPassInput, cfg AutoresearchConfig, optRes OptimizeResult, out AutoresearchPassResult) (AutoresearchPassResult, error) {
	if optRes.KeptCount == 0 {
		out.SkippedReason = "no candidate improved objective"
		return out, nil
	}
	if len(optRes.SafetyViolations) > 0 {
		out.SkippedReason = "candidate rejected due to safety violations"
		return out, nil
	}
	bestDigest := Digest(optRes.BestPolicy)
	if bestDigest == "" || bestDigest == in.ActiveDigest {
		out.SkippedReason = "winning candidate matches active policy"
		return out, nil
	}
	out.CandidateDigest = bestDigest
	if in.DryRun {
		return out, nil
	}
	digest, err := in.StageShadow(ctx, in.BaseRev, optRes.BestPolicy, cfg)
	if err != nil {
		return out, err
	}
	out.Staged = true
	out.ShadowDigest = digest
	return out, nil
}
