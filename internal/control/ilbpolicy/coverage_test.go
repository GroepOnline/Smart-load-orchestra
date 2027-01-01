package ilbpolicy

import (
	"context"
	"errors"
	"io"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func testPolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.7, DiscountGamma: 0.97,
		Weights:        ilb.Weights{Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5},
		PSILimits:      ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak: 3, LatencySaturationMs: 500, CostSaturationUnits: 1000,
		FitSaturation: 2, TierHysteresis: 0.05, TopKPerBudget: 2,
		MaxBurstStartsPerMinute: 60, SourceClassCaps: map[string]int64{"cron": 4}, MinEstimatedUnits: 1,
	}
}

func testScheduleInput() ilb.ScheduleInput {
	return ilb.ScheduleInput{
		Job: ilb.JobInput{ID: "job", PoolID: "pool", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
			RequiredIsolation: "container", EstimatedUnits: 100, BudgetRef: "budget",
			Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}},
		Pool: ilb.PoolInput{ID: "pool", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
		Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
		Systems: []ilb.SystemInput{{ID: "sys", PoolID: "pool", Tier: 1, Status: ilb.StatusOnline,
			Resources:      ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
			MaxConcurrency: 4, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
			Capabilities: []string{"docker"}, BudgetRef: "budget",
			PSI: ilb.PSI{CPUAvg10: 30_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000, AsOfMs: 1000}}},
		NowMs: 1000,
	}
}

func TestDigestAndCloneScheduleInput(t *testing.T) {
	policy := testPolicy()
	digest := Digest(policy)
	if len(digest) != 64 || Digest(policy) != digest {
		t.Fatalf("unexpected deterministic digest %q", digest)
	}
	policy.EWMADecay = math.NaN()
	if got := Digest(policy); got != "" {
		t.Fatalf("nonserializable policy digest = %q", got)
	}
	in := testScheduleInput()
	in.Job.RequiredToolchains = []ilb.ToolchainRequirementInput{{Toolchain: "go", VersionSpec: "1"}}
	in.Systems[0].ToolchainCapabilities = []ilb.ToolchainCapabilityInput{{Toolchain: "go", Version: "1.27.5"}}
	cloned := CloneScheduleInput(in)
	cloned.Job.RequiredToolchains[0].Toolchain = "changed"
	cloned.Rule.AllowedIsolation[0] = "changed"
	cloned.Pool.Tiers[0].Tier = 9
	cloned.Systems[0].SupportedIsolation[0] = "changed"
	cloned.Systems[0].HandoffModes[0] = "changed"
	cloned.Systems[0].Capabilities[0] = "changed"
	cloned.Systems[0].ToolchainCapabilities[0].Toolchain = "changed"
	if in.Job.RequiredToolchains[0].Toolchain != "go" || in.Rule.AllowedIsolation[0] != "container" ||
		in.Pool.Tiers[0].Tier != 1 || in.Systems[0].SupportedIsolation[0] != "container" ||
		in.Systems[0].HandoffModes[0] != ilb.HandoffJITEphemeral || in.Systems[0].Capabilities[0] != "docker" ||
		in.Systems[0].ToolchainCapabilities[0].Toolchain != "go" {
		t.Fatal("shadow clone mutated source scheduling input")
	}
}

func TestShadowSafetyAndActiveDeltas(t *testing.T) {
	limits := ilb.PSILimits{CPUAvg10: 10, MemoryAvg10: 10, IOAvg10: 10}
	decision := ilb.Decision{Chosen: ilb.ScoredCandidate{SystemID: "sys"}}
	offline := []ilb.SystemInput{{ID: "other"}, {ID: "sys", Status: "offline", PSI: ilb.PSI{CPUAvg10: 11}}}
	if a, b := CheckShadowSafety(limits, offline, decision, nil); !a || !b {
		t.Fatalf("offline,psi = %t,%t", a, b)
	}
	if got := BuildActiveDeltas(limits, offline, decision, nil); !maps.Equal(got, map[string]int64{"active_observations": 1, "active_offline_assigns": 1, "active_psi_assigns": 1}) {
		t.Fatalf("active safety deltas = %v", got)
	}
	if got := BuildActiveDeltas(limits, offline, ilb.Decision{}, errors.New("scheduler")); !maps.Equal(got, map[string]int64{"active_observations": 1, "active_errors": 1}) {
		t.Fatalf("active error deltas = %v", got)
	}
	if a, b := CheckShadowSafety(limits, offline[:1], decision, nil); a || b {
		t.Fatalf("unknown chosen system marked unsafe: %t,%t", a, b)
	}
	for _, psi := range []ilb.PSI{{MemoryAvg10: 11}, {IOAvg10: 11}} {
		if !exceedsPSILimits(psi, limits) {
			t.Fatalf("PSI breach not detected: %+v", psi)
		}
	}
}

func TestShadowAndCanaryEvaluateRealScheduler(t *testing.T) {
	sched, err := ilb.NewScheduler(testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	in := testScheduleInput()
	live := ilb.Decision{Chosen: ilb.ScoredCandidate{SystemID: "different"}}
	shadow := EvalShadow(ctx, sched, in, live, nil)
	if shadow.ShadowSystemID != "sys" || !shadow.Diverged || shadow.Deltas["divergences"] != 1 {
		t.Fatalf("shadow result = %+v", shadow)
	}
	decision, counts, ok := EvalCanary(ctx, sched, in)
	if !ok || decision.Chosen.SystemID != "sys" || counts["canary_observations"] != 1 {
		t.Fatalf("canary result = %+v, %v, %t", decision, counts, ok)
	}
	in.Job.EstimatedUnits = 0
	shadow = EvalShadow(ctx, sched, in, live, nil)
	if !shadow.ShadowError || !shadow.Diverged || shadow.Deltas["errors"] != 1 {
		t.Fatalf("shadow failure result = %+v", shadow)
	}
	_, counts, ok = EvalCanary(ctx, sched, in)
	if ok || counts["canary_errors"] != 1 {
		t.Fatalf("canary failure = %v, %t", counts, ok)
	}
	bucket := CanaryBucketForJob("job-fixture")
	if bucket < 0 || bucket >= 100 || CanaryBucketForJob("job-fixture") != bucket {
		t.Fatalf("canary bucket = %d", bucket)
	}
}

func TestSLOGuardrailValidationAndStats(t *testing.T) {
	for _, g := range []SLOGuardrails{
		{MaxErrorRatePct: math.NaN()}, {MaxFailoverRatePct: 101},
		{MaxExecFailureRatePct: -1}, {MaxExecTimeoutRatePct: math.Inf(1)},
		{MaxExecInfraErrorRatePct: 101}, {MaxExecLatencyBreachRatePct: -1},
		{MaxErrors: -1}, {MaxPSIBreaches: -1}, {MinSamples: -1},
		{SoakWindowSec: -1}, {MaxExecLatencyMS: -1},
	} {
		if ValidateSLOGuardrails(g) == "" {
			t.Fatalf("invalid guardrail accepted: %+v", g)
		}
	}
	if msg := ValidateSLOGuardrails(SLOGuardrails{MaxErrorRatePct: 100}); msg != "" {
		t.Fatal(msg)
	}
	if stats := BuildCanaryStats(nil, "active_", time.Time{}); stats.StartedAt != nil || stats.ErrorRatePct != 0 {
		t.Fatalf("empty canary stats = %+v", stats)
	}
	started := time.Unix(10, 0)
	stats := BuildCanaryStats(map[string]int64{"active_observations": 10, "active_errors": 1, "active_panics": 1,
		"active_failovers": 3, "active_offline_assigns": 2, "active_psi_assigns": 1}, "active_", started)
	if stats.StartedAt == nil || !stats.StartedAt.Equal(started) || stats.ErrorRatePct != 20 ||
		stats.FailoverRatePct != 30 || stats.SafetyViolations != 3 {
		t.Fatalf("canary stats = %+v", stats)
	}
}

func TestSLOBreachThresholds(t *testing.T) {
	for _, tc := range []struct {
		counts map[string]int64
		guard  SLOGuardrails
		want   string
	}{
		{map[string]int64{"active_panics": 1}, SLOGuardrails{}, "scheduler panics"},
		{map[string]int64{"active_offline_assigns": 1}, SLOGuardrails{}, "offline system"},
		{map[string]int64{"active_psi_assigns": 2}, SLOGuardrails{MaxPSIBreaches: 2}, "PSI breaches"},
		{map[string]int64{"active_errors": 2}, SLOGuardrails{MaxErrors: 2}, "errors="},
		{map[string]int64{"active_observations": 10, "active_errors": 2}, SLOGuardrails{MaxErrorRatePct: 10}, "error rate"},
		{map[string]int64{"active_observations": 10, "active_failovers": 2}, SLOGuardrails{MaxFailoverRatePct: 10}, "failover rate"},
		{map[string]int64{"active_exec_completed": 10, "active_exec_failed": 2}, SLOGuardrails{MaxExecFailureRatePct: 10}, "execution failure"},
		{map[string]int64{"active_exec_completed": 10, "active_exec_timed_out": 2}, SLOGuardrails{MaxExecTimeoutRatePct: 10}, "execution timeout"},
		{map[string]int64{"active_exec_completed": 10, "active_exec_infra_error": 2}, SLOGuardrails{MaxExecInfraErrorRatePct: 10}, "execution infra-error"},
		{map[string]int64{"active_exec_completed": 10, "active_exec_latency_breaches": 2}, SLOGuardrails{MaxExecLatencyBreachRatePct: 10}, "execution latency breach"},
		{map[string]int64{"active_exec_completed": 10, "active_exec_latency_ms_sum": 1000}, SLOGuardrails{MaxExecLatencyMS: 50}, "mean latency"},
		{map[string]int64{"active_exec_completed": 1, "active_exec_failed": 1}, SLOGuardrails{MinSamples: 2, MaxExecFailureRatePct: 1}, ""},
		{map[string]int64{"active_exec_completed": 10, "active_exec_failed": 1}, SLOGuardrails{MaxExecFailureRatePct: 10, MaxExecLatencyMS: 100}, ""},
	} {
		got := EvaluateSLOBreach("active", tc.counts, tc.guard)
		if tc.want == "" && got != "" || tc.want != "" && !strings.Contains(got, tc.want) {
			t.Fatalf("breach = %q, want %q; counts=%v guard=%+v", got, tc.want, tc.counts, tc.guard)
		}
	}
}

func TestAutoresearchConfigBoundsAndConversions(t *testing.T) {
	for _, cfg := range []AutoresearchConfig{
		{Interval: -1}, {ReplayWindow: -1}, {TimeBudget: -1}, {MaxReplayEvents: -1}, {MaxReplayBytes: -1},
		{MaxIterations: -1}, {MinObservations: -1}, {MinObservationWindowS: -1},
		{ReplayWeight: math.NaN()}, {ReplayWeight: math.Inf(1)}, {ReplayWeight: -1}, {ReplayWeight: 2},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("invalid config accepted %+v", cfg)
		}
	}
	effective := (AutoresearchConfig{}).Effective()
	if effective.Interval != defaultAutoresearchInterval || effective.ReplayWindow != defaultAutoresearchReplayWindow ||
		effective.MaxReplayEvents != defaultAutoresearchMaxEvents || effective.MaxReplayBytes != defaultAutoresearchMaxBytes ||
		effective.MaxIterations != defaultAutoresearchMaxIterations || effective.TimeBudget != defaultAutoresearchTimeBudget ||
		effective.ReplayWeight != defaultAutoresearchReplayWeight || effective.MinObservations != defaultAutoresearchMinObs ||
		effective.MinObservationWindowS != defaultAutoresearchMinWindowSec {
		t.Fatalf("unexpected defaults %+v", effective)
	}
	capped := (AutoresearchConfig{MaxReplayEvents: 1 << 30, MaxReplayBytes: 1 << 40, MaxIterations: 100, TimeBudget: time.Hour}).Effective()
	if capped.MaxReplayEvents != hardCapAutoresearchMaxEvents || capped.MaxReplayBytes != hardCapAutoresearchMaxBytes ||
		capped.MaxIterations != hardCapAutoresearchMaxIterations || capped.TimeBudget != hardCapAutoresearchTimeBudget {
		t.Fatalf("unexpected caps %+v", capped)
	}
	file := AutoresearchFileConfig{Enabled: true, IntervalMS: 5, ReplayWindowMS: 7, MaxReplayEvents: 9, MaxReplayBytes: 11,
		MaxIterations: 2, TimeBudgetMS: 13, ReplayWeight: 0.2, MinObservations: 3, MinObservationWindowS: 4, Seed: 42}
	if err := file.Validate(); err != nil {
		t.Fatal(err)
	}
	got := file.ToConfig()
	if got.Interval != 5*time.Millisecond || got.ReplayWindow != 7*time.Millisecond || got.TimeBudget != 13*time.Millisecond || got.Seed != 42 || !got.Enabled {
		t.Fatalf("file conversion = %+v", got)
	}
	policy := (PolicyFileConfig{EWMADecay: 0.7, Weights: WeightsFileConfig{Fit: 1},
		PSILimits: PSILimitsFileConfig{CPUAvg10MicroPct: 123}}).ToPolicy()
	if policy.EWMADecay != 0.7 || policy.Weights.Fit != 1 || policy.PSILimits.CPUAvg10 != 123 {
		t.Fatalf("policy conversion = %+v", policy)
	}
}

func TestAutoresearchPassExportOptimizationAndStage(t *testing.T) {
	ctx := context.Background()
	active := testPolicy()
	candidate := active
	candidate.EWMADecay = 0.8
	now := time.Unix(180, 0)
	errTransport := errors.New("fixture error")
	base := AutoresearchPassInput{Config: AutoresearchConfig{Seed: 42}, Now: now, ActivePolicy: active, ActiveDigest: Digest(active), BaseRev: 7}
	exporter := ReplayExporterFunc(func(_ context.Context, w io.Writer, params ReplayExportParams) (int, error) {
		if params.SinceMs != now.Add(-defaultAutoresearchReplayWindow).UnixMilli() || params.UntilMs != now.UnixMilli() || params.MaxEvents != defaultAutoresearchMaxEvents {
			t.Fatalf("export parameters %+v", params)
		}
		_, err := io.WriteString(w, "fixture\n")
		return 1, err
	})
	optimizer := PolicyOptimizerFunc(func(_ context.Context, req OptimizeRequest) (OptimizeResult, error) {
		if string(req.ReplayJSONL) != "fixture\n" || req.Seed != 42 || req.MaxIterations != defaultAutoresearchMaxIterations {
			t.Fatalf("optimizer arguments %+v", req)
		}
		return OptimizeResult{KeptCount: 1, IterationsRun: 2, BaselineScore: 1, BestScore: 2, BestPolicy: candidate}, nil
	})
	base.Exporter, base.Optimizer = exporter, optimizer
	base.StageShadow = func(_ context.Context, rev int64, pol ilb.PolicyConfig, _ AutoresearchConfig) (string, error) {
		if rev != 7 || Digest(pol) != Digest(candidate) {
			t.Fatalf("stage arguments rev=%d policy=%+v", rev, pol)
		}
		return Digest(pol), nil
	}
	out, err := RunAutoresearchPass(ctx, base)
	if err != nil || !out.Staged || out.ExportedRecords != 1 || out.ShadowDigest != Digest(candidate) {
		t.Fatalf("stage result %+v, %v", out, err)
	}
	empty := base
	empty.Exporter = ReplayExporterFunc(func(context.Context, io.Writer, ReplayExportParams) (int, error) { return 0, nil })
	if out, err := RunAutoresearchPass(ctx, empty); err != nil || !strings.Contains(out.SkippedReason, "no telemetry") {
		t.Fatalf("empty replay %+v, %v", out, err)
	}
	empty.Config.MaxReplayBytes = 1
	empty.Exporter = exporter
	if _, err := RunAutoresearchPass(ctx, empty); !errors.Is(err, ErrReplayBundleTooLarge) {
		t.Fatalf("oversized replay = %v", err)
	}
	empty = base
	empty.Optimizer = PolicyOptimizerFunc(func(context.Context, OptimizeRequest) (OptimizeResult, error) { return OptimizeResult{}, errTransport })
	if _, err := RunAutoresearchPass(ctx, empty); !errors.Is(err, errTransport) {
		t.Fatalf("optimizer failure = %v", err)
	}
	empty.Config.Seed = 0
	empty.Optimizer = PolicyOptimizerFunc(func(_ context.Context, req OptimizeRequest) (OptimizeResult, error) {
		if req.Seed != 3 {
			t.Fatalf("derived seed = %d", req.Seed)
		}
		return OptimizeResult{}, context.DeadlineExceeded
	})
	if out, err := RunAutoresearchPass(ctx, empty); err != nil || out.Staged || !strings.Contains(out.SkippedReason, "no candidate") {
		t.Fatalf("deadline result %+v, %v", out, err)
	}
}

func TestStageCandidateRejectsUnsafeOrUnchangedPolicy(t *testing.T) {
	active := testPolicy()
	candidate := active
	candidate.EWMADecay = 0.8
	in := AutoresearchPassInput{ActiveDigest: Digest(active),
		StageShadow: func(context.Context, int64, ilb.PolicyConfig, AutoresearchConfig) (string, error) {
			return "", errors.New("stage fixture error")
		}}
	for _, tc := range []struct {
		res  OptimizeResult
		want string
	}{
		{OptimizeResult{}, "no candidate"},
		{OptimizeResult{KeptCount: 1, SafetyViolations: []string{"unsafe"}}, "safety violations"},
		{OptimizeResult{KeptCount: 1, BestPolicy: active}, "matches active"},
	} {
		out, err := StageCandidate(context.Background(), in, AutoresearchConfig{}, tc.res, AutoresearchPassResult{})
		if err != nil || out.Staged || !strings.Contains(out.SkippedReason, tc.want) {
			t.Fatalf("skip result %+v, %v", out, err)
		}
	}
	if out, err := StageCandidate(context.Background(), in, AutoresearchConfig{}, OptimizeResult{KeptCount: 1, BestPolicy: candidate}, AutoresearchPassResult{}); err == nil || out.Staged {
		t.Fatalf("stage error result %+v, %v", out, err)
	}
}
