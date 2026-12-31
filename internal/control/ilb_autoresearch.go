package control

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
	defaultILBAutoresearchInterval       = 15 * time.Minute
	defaultILBAutoresearchReplayWindow   = time.Hour
	defaultILBAutoresearchMaxEvents      = 5000
	hardCapILBAutoresearchMaxEvents      = 10000
	defaultILBAutoresearchMaxBytes       = 4 << 20 // 4 MiB
	hardCapILBAutoresearchMaxBytes       = 8 << 20 // 8 MiB
	defaultILBAutoresearchMaxIterations  = 8
	hardCapILBAutoresearchMaxIterations  = 20
	defaultILBAutoresearchTimeBudget     = 10 * time.Second
	hardCapILBAutoresearchTimeBudget     = 30 * time.Second
	defaultILBAutoresearchReplayWeight   = 0.5
	defaultILBAutoresearchMinObs         = int64(100)
	defaultILBAutoresearchMinWindowSec   = int64(300)
	ilbAutoresearchExportTimeoutFraction = 4
)

var (
	errReplayBundleTooLarge = errors.New("control: anonymized replay bundle exceeded memory cap")
	// ErrILBPolicyOptimizerNotConfigured is returned when ILB autoresearch is enabled or invoked without an ILBPolicyOptimizer adapter.
	ErrILBPolicyOptimizerNotConfigured = errors.New("control: ILB policy optimizer not configured")
	// ErrILBReplayExporterNotConfigured is returned when ILB autoresearch is enabled without an ILBReplayExporter adapter.
	ErrILBReplayExporterNotConfigured = errors.New("control: ILB replay exporter not configured")
)

// ILBReplayExportParams constrains the live telemetry window exported into an
// anonymized JSONL replay bundle for in-process autoresearch.
type ILBReplayExportParams struct {
	SinceMs   int64
	UntilMs   int64
	MaxEvents int
}

// ILBReplayExporter writes an anonymized JSONL replay bundle to w and returns
// the total number of exported records.
type ILBReplayExporter interface {
	ExportReplayBundle(ctx context.Context, w io.Writer, params ILBReplayExportParams) (int, error)
}

// ILBReplayExporterFunc adapts a plain function to ILBReplayExporter.
type ILBReplayExporterFunc func(ctx context.Context, w io.Writer, params ILBReplayExportParams) (int, error)

// ExportReplayBundle calls f(ctx, w, params).
func (f ILBReplayExporterFunc) ExportReplayBundle(ctx context.Context, w io.Writer, params ILBReplayExportParams) (int, error) {
	return f(ctx, w, params)
}

// ILBOptimizeRequest carries the anonymized JSONL replay bundle and bounded
// optimization budget passed to an ILBPolicyOptimizer implementation.
type ILBOptimizeRequest struct {
	BasePolicy    ilb.PolicyConfig
	ReplayJSONL   []byte
	MaxIterations int
	ReplayWeight  float64
	Seed          uint64
}

// ILBOptimizeResult captures the bounded optimization outcome returned by an
// ILBPolicyOptimizer implementation.
type ILBOptimizeResult struct {
	IterationsRun    int
	KeptCount        int
	BaselineScore    float64
	BestScore        float64
	BestPolicy       ilb.PolicyConfig
	SafetyViolations []string
}

// ILBPolicyOptimizer executes bounded candidate policy optimization against an
// exported replay bundle without coupling the control plane or server binary
// to the offline simulator package.
type ILBPolicyOptimizer interface {
	OptimizeILBPolicy(ctx context.Context, req ILBOptimizeRequest) (ILBOptimizeResult, error)
}

// ILBPolicyOptimizerFunc adapts a plain function to ILBPolicyOptimizer.
type ILBPolicyOptimizerFunc func(ctx context.Context, req ILBOptimizeRequest) (ILBOptimizeResult, error)

// OptimizeILBPolicy calls f(ctx, req).
func (f ILBPolicyOptimizerFunc) OptimizeILBPolicy(ctx context.Context, req ILBOptimizeRequest) (ILBOptimizeResult, error) {
	return f(ctx, req)
}

// ILBAutoresearchFileConfig is the optional Class-C JSON configuration block
// in configs/control-plane.json for the leased in-process ILB autoresearch worker.
type ILBAutoresearchFileConfig struct {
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

// ToConfig converts the JSON file representation into ILBAutoresearchConfig.
func (f ILBAutoresearchFileConfig) ToConfig() ILBAutoresearchConfig {
	return ILBAutoresearchConfig{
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
func (f ILBAutoresearchFileConfig) Validate() error {
	return f.ToConfig().validate()
}

// ILBAutoresearchConfig bounds the leased in-process Go ILB autoresearch worker
// so optimization cannot contend with live dispatch latency or memory.
type ILBAutoresearchConfig struct {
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

func (c ILBAutoresearchConfig) validate() error {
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

func (c ILBAutoresearchConfig) effective() ILBAutoresearchConfig {
	out := c
	if out.Interval <= 0 {
		out.Interval = defaultILBAutoresearchInterval
	}
	if out.ReplayWindow <= 0 {
		out.ReplayWindow = defaultILBAutoresearchReplayWindow
	}
	if out.MaxReplayEvents <= 0 {
		out.MaxReplayEvents = defaultILBAutoresearchMaxEvents
	}
	out.MaxReplayEvents = min(out.MaxReplayEvents, hardCapILBAutoresearchMaxEvents)
	if out.MaxReplayBytes <= 0 {
		out.MaxReplayBytes = defaultILBAutoresearchMaxBytes
	}
	out.MaxReplayBytes = min(out.MaxReplayBytes, hardCapILBAutoresearchMaxBytes)
	if out.MaxIterations <= 0 {
		out.MaxIterations = defaultILBAutoresearchMaxIterations
	}
	out.MaxIterations = min(out.MaxIterations, hardCapILBAutoresearchMaxIterations)
	if out.TimeBudget <= 0 {
		out.TimeBudget = defaultILBAutoresearchTimeBudget
	}
	out.TimeBudget = min(out.TimeBudget, hardCapILBAutoresearchTimeBudget)
	if out.ReplayWeight <= 0 {
		out.ReplayWeight = defaultILBAutoresearchReplayWeight
	}
	if out.MinObservations <= 0 {
		out.MinObservations = defaultILBAutoresearchMinObs
	}
	if out.MinObservationWindowS <= 0 {
		out.MinObservationWindowS = defaultILBAutoresearchMinWindowSec
	}
	return out
}

// ILBAutoresearchPassResult summarizes one bounded in-process autoresearch pass.
type ILBAutoresearchPassResult struct {
	ExportedRecords int
	IterationsRun   int
	KeptCount       int
	BaselineScore   float64
	BestScore       float64
	Staged          bool
	ShadowDigest    string
	SkippedReason   string
}

type boundedReplayBuffer struct {
	buf bytes.Buffer
	max int64
}

func (b *boundedReplayBuffer) Write(p []byte) (int, error) {
	if int64(b.buf.Len())+int64(len(p)) > b.max {
		return 0, errReplayBundleTooLarge
	}
	return b.buf.Write(p)
}

// ILBAutoresearchEnabled reports whether the leased autoresearch worker is enabled.
func (s *ilbPolicyService) ILBAutoresearchEnabled() bool {
	return s.svc.cfg.ILBAutoresearch.Enabled
}

// ILBAutoresearchInterval returns the configured or default autoresearch cadence.
func (s *ilbPolicyService) ILBAutoresearchInterval() time.Duration {
	return s.svc.cfg.ILBAutoresearch.effective().Interval
}

// RunILBAutoresearchPass exports recent anonymized telemetry into a memory-capped
// replay bundle, invokes the configured ILBPolicyOptimizer within the pass time
// budget, verifies zero safety violations, and stages any winning candidate via
// CAS into shadow mode (never auto-promoting directly to active).
func (s *ilbPolicyService) RunILBAutoresearchPass(ctx context.Context, exporter ILBReplayExporter) (ILBAutoresearchPassResult, error) {
	if exporter == nil {
		exporter = s.svc.deps.ILBReplayExporter
	}
	if exporter == nil {
		res := ILBAutoresearchPassResult{SkippedReason: "replay exporter not configured"}
		if s.svc.cfg.ILBAutoresearch.Enabled {
			return res, ErrILBReplayExporterNotConfigured
		}
		return res, nil
	}
	optimizer := s.svc.deps.ILBPolicyOptimizer
	if optimizer == nil {
		return ILBAutoresearchPassResult{SkippedReason: "policy optimizer not configured"}, ErrILBPolicyOptimizerNotConfigured
	}
	if err := s.ReconcileILBPolicy(ctx); err != nil {
		return ILBAutoresearchPassResult{}, err
	}
	st := s.ilbState.Load()
	if st == nil {
		return ILBAutoresearchPassResult{SkippedReason: "ilb state unavailable"}, nil
	}
	if st.shadow != nil {
		return ILBAutoresearchPassResult{SkippedReason: "shadow policy already staged"}, nil
	}
	_, baseRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return ILBAutoresearchPassResult{}, err
	}

	cfg := s.svc.cfg.ILBAutoresearch.effective()
	passCtx, cancelPass := context.WithTimeout(ctx, cfg.TimeBudget)
	defer cancelPass()

	now := s.svc.nowUTC()
	exportBudget := max(cfg.TimeBudget/ilbAutoresearchExportTimeoutFraction, time.Second)
	exportCtx, cancelExport := context.WithTimeout(passCtx, exportBudget)
	var buf boundedReplayBuffer
	buf.max = cfg.MaxReplayBytes
	exported, err := exporter.ExportReplayBundle(exportCtx, &buf, ILBReplayExportParams{
		SinceMs:   now.Add(-cfg.ReplayWindow).UnixMilli(),
		UntilMs:   now.UnixMilli(),
		MaxEvents: cfg.MaxReplayEvents,
	})
	cancelExport()
	if err != nil {
		return ILBAutoresearchPassResult{}, fmt.Errorf("control: export ILB replay bundle: %w", err)
	}
	if exported == 0 || buf.buf.Len() == 0 {
		return ILBAutoresearchPassResult{SkippedReason: "no telemetry records in replay window"}, nil
	}

	seed := cfg.Seed
	if seed == 0 {
		seed = uint64(max(now.Unix()/60, 1))
	}

	activePolicy := st.active.Policy()
	optRes, err := optimizer.OptimizeILBPolicy(passCtx, ILBOptimizeRequest{
		BasePolicy:    activePolicy,
		ReplayJSONL:   buf.buf.Bytes(),
		MaxIterations: cfg.MaxIterations,
		ReplayWeight:  cfg.ReplayWeight,
		Seed:          seed,
	})
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return ILBAutoresearchPassResult{}, fmt.Errorf("control: in-process ILB optimize: %w", err)
	}
	out := ILBAutoresearchPassResult{
		ExportedRecords: exported,
		IterationsRun:   optRes.IterationsRun,
		KeptCount:       optRes.KeptCount,
		BaselineScore:   optRes.BaselineScore,
		BestScore:       optRes.BestScore,
	}
	return stageAutoresearchCandidate(ctx, s, st, baseRev, cfg, optRes, out)
}

func stageAutoresearchCandidate(
	ctx context.Context,
	s *ilbPolicyService,
	st *ilbSchedulerState,
	baseRev int64,
	cfg ILBAutoresearchConfig,
	optRes ILBOptimizeResult,
	out ILBAutoresearchPassResult,
) (ILBAutoresearchPassResult, error) {
	if optRes.KeptCount == 0 {
		out.SkippedReason = "no candidate improved objective"
		return out, nil
	}
	if len(optRes.SafetyViolations) > 0 {
		out.SkippedReason = "candidate rejected due to safety violations"
		return out, nil
	}
	bestDigest := ilbPolicyDigest(optRes.BestPolicy)
	if bestDigest == "" || bestDigest == st.activeDigest {
		out.SkippedReason = "winning candidate matches active policy"
		return out, nil
	}
	return stageVerifiedShadowPolicyCAS(ctx, s, baseRev, optRes.BestPolicy, cfg, out)
}

func stageVerifiedShadowPolicyCAS(
	ctx context.Context,
	s *ilbPolicyService,
	baseRev int64,
	candidate ilb.PolicyConfig,
	cfg ILBAutoresearchConfig,
	out ILBAutoresearchPassResult,
) (ILBAutoresearchPassResult, error) {
	etag := fmt.Sprintf(`"rev-%d"`, baseRev)
	staged, _, err := s.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: &etag},
	}, StageShadowILBPolicyRequest{
		Policy:                candidate,
		MinObservations:       cfg.MinObservations,
		MinObservationWindowS: cfg.MinObservationWindowS,
	})
	if err != nil {
		return out, err
	}
	out.Staged = true
	out.ShadowDigest = staged.ShadowDigest
	return out, nil
}
