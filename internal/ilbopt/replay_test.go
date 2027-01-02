package ilbopt

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplayopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func makeOptimizerReplayBundle(t *testing.T) ilbsim.ReplayBundle {
	t.Helper()
	recs := []ilbsim.ReplayRecord{
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &ilbsim.ReplaySnapshot{
				Pools: []ilbsim.ReplayPool{{ID: "pool_opt", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []ilbsim.ReplaySystem{
					{
						ID:                 "sys_1",
						PoolID:             "pool_opt",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						PSI:                ilb.PSI{CPUAvg10: 15_000_000, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
					},
					{
						ID:                 "sys_2",
						PoolID:             "pool_opt",
						Tier:               1,
						Status:             ilb.StatusOnline,
						Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30},
						MaxConcurrency:     4,
						SupportedIsolation: []string{"container"},
						HandoffModes:       []string{ilb.HandoffJITEphemeral},
						PSI:                ilb.PSI{CPUAvg10: 35_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindJobArrival,
			Sequence:      2,
			TimestampMs:   1_100,
			JobArrival: &ilbsim.ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                "job_r1",
					PoolID:            "pool_opt",
					SourceClass:       "webhook",
					HandoffMode:       ilb.HandoffJITEphemeral,
					RequiredIsolation: "container",
					Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
					EstimatedUnits:    100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindOutcome,
			Sequence:      3,
			TimestampMs:   1_200,
			Outcome: &ilbsim.ReplayOutcome{
				JobID:     "job_r1",
				SystemID:  "sys_1",
				LatencyMs: 42,
				Cost:      420_000,
				Failed:    false,
			},
		},
	}
	var buf bytes.Buffer
	for _, r := range recs {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	bundle, err := ilbsim.LoadReplayBundle(strings.NewReader(buf.String()))
	if err != nil {
		t.Fatalf("LoadReplayBundle: %v", err)
	}
	return bundle
}

func TestOptimizeWithReplayBundleDeterministic(t *testing.T) {
	bundle := makeOptimizerReplayBundle(t)
	cfg := DefaultConfig()
	cfg.Iterations = 3
	cfg.Seed = 77
	cfg.ReplayBundle = &bundle
	cfg.ReplayWeight = 0.5

	pol := ilbsim.DefaultPolicy()
	res1, err := Optimize(pol, cfg)
	if err != nil {
		t.Fatalf("Optimize 1: %v", err)
	}
	res2, err := Optimize(pol, cfg)
	if err != nil {
		t.Fatalf("Optimize 2: %v", err)
	}
	if res1.Baseline.Replay == nil || res1.Best.Replay == nil {
		t.Fatal("expected Replay results to be populated")
	}
	if res1.Best.Replay.Digest != res2.Best.Replay.Digest {
		t.Fatalf("replay digest not deterministic: %s vs %s", res1.Best.Replay.Digest, res2.Best.Replay.Digest)
	}
	if res1.Best.ObjectiveScore != res2.Best.ObjectiveScore {
		t.Fatalf("objective score not deterministic: %v vs %v", res1.Best.ObjectiveScore, res2.Best.ObjectiveScore)
	}
}

func TestEvaluateWithReplayInvalidWeightRejected(t *testing.T) {
	bundle := makeOptimizerReplayBundle(t)
	if _, err := EvaluateWithReplay(ilbsim.DefaultPolicy(), DefaultObjectiveConfig(), &bundle, 1.5); err == nil {
		t.Fatal("expected error for replay_weight > 1")
	}
	if _, err := EvaluateWithReplay(ilbsim.DefaultPolicy(), DefaultObjectiveConfig(), &bundle, -0.1); err == nil {
		t.Fatal("expected error for replay_weight < 0")
	}
}

func TestCrossStackReplayParity(t *testing.T) {
	// Build a bundle exercising causal counterfactual outcomes, snapshot
	// replacement, missing-pool dead selector, and non-zero DegradedRatio.
	recs := []ilbsim.ReplayRecord{
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Kind:          ilbsim.ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &ilbsim.ReplaySnapshot{
				Pools: []ilbsim.ReplayPool{{ID: "pool_opt", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []ilbsim.ReplaySystem{
					{
						ID: "sys_1", PoolID: "pool_opt", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 15_000_000, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
					},
					{
						ID: "sys_2", PoolID: "pool_opt", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 35_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion, Kind: ilbsim.ReplayKindOutcome, Sequence: 2, TimestampMs: 1_050,
			Outcome: &ilbsim.ReplayOutcome{SystemID: "sys_1", LatencyMs: 40, Cost: 400_000, Failed: false},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion, Kind: ilbsim.ReplayKindJobArrival, Sequence: 3, TimestampMs: 1_100,
			JobArrival: &ilbsim.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_ok", PoolID: "pool_opt", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion, Kind: ilbsim.ReplayKindOutcome, Sequence: 4, TimestampMs: 1_150,
			Outcome: &ilbsim.ReplayOutcome{JobID: "job_ok", SystemID: "sys_2", LatencyMs: 250, Cost: 900_000, Failed: true},
		},
		{
			SchemaVersion: ilbsim.ReplaySchemaVersion, Kind: ilbsim.ReplayKindJobArrival, Sequence: 5, TimestampMs: 1_200,
			JobArrival: &ilbsim.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_dead_pool", PoolID: "pool_missing", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
	}
	var buf bytes.Buffer
	for _, r := range recs {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	rawJSONL := buf.Bytes()

	pol := ilbsim.DefaultPolicy()
	obj := DefaultObjectiveConfig()

	optBundle, err := LoadReplayBundle(bytes.NewReader(rawJSONL))
	if err != nil {
		t.Fatalf("ilbopt.LoadReplayBundle: %v", err)
	}
	optEval, err := EvaluateWithReplay(pol, obj, optBundle, 1.0)
	if err != nil {
		t.Fatalf("ilbopt.EvaluateWithReplay(weight=1.0): %v", err)
	}
	if optEval.Replay == nil {
		t.Fatal("expected Replay result to be populated")
	}

	ctrlBundle, err := ilbreplayopt.LoadReplayBundle(bytes.NewReader(rawJSONL))
	if err != nil {
		t.Fatalf("ilbreplayopt.LoadReplayBundle: %v", err)
	}
	ctrlEval, err := ilbreplayopt.EvaluateReplay(pol, ctrlBundle, obj)
	if err != nil {
		t.Fatalf("ilbreplayopt.EvaluateReplay: %v", err)
	}

	optMetrics := MetricsFromReplay(*optEval.Replay)
	if optEval.ObjectiveScore != ctrlEval.ObjectiveScore {
		t.Fatalf("ObjectiveScore diverged: ilbopt=%.12f vs ilbreplayopt=%.12f", optEval.ObjectiveScore, ctrlEval.ObjectiveScore)
	}
	if optMetrics.DegradedRatio != ctrlEval.DegradedRatio || optMetrics.DegradedRatio <= 0 {
		t.Fatalf("DegradedRatio diverged or zero: ilbopt=%v vs ilbreplayopt=%v", optMetrics.DegradedRatio, ctrlEval.DegradedRatio)
	}
	if len(optEval.Replay.Violations) != len(ctrlEval.Violations) {
		t.Fatalf("safety violations diverged: ilbopt=%v vs ilbreplayopt=%v", optEval.Replay.Violations, ctrlEval.Violations)
	}

	// Verify production control adapter baseline score matches ilbopt at replayWeight=1.0.
	adapter := ilbreplayopt.NewControlOptimizer()
	ctrlRes, err := adapter.OptimizeILBPolicy(context.Background(), control.ILBOptimizeRequest{
		BasePolicy:    pol,
		ReplayJSONL:   rawJSONL,
		MaxIterations: 1,
		Seed:          42,
		ReplayWeight:  1.0,
	})
	if err != nil {
		t.Fatalf("ControlOptimizer.OptimizeILBPolicy: %v", err)
	}
	if ctrlRes.BaselineScore != optEval.ObjectiveScore {
		t.Fatalf("control adapter baseline score %.12f != ilbopt replayWeight=1.0 score %.12f",
			ctrlRes.BaselineScore, optEval.ObjectiveScore)
	}

	// Cover HasSafetyViolations, DefaultObjectiveWeights/Scaling, and MetricsFromStats.
	if HasSafetyViolations(IterationResult{Replay: optEval.Replay}) {
		t.Fatal("expected clean iteration to have no safety violations")
	}
	if !HasSafetyViolations(IterationResult{Replay: &ilbsim.ReplayResult{Violations: []string{"psi breach"}}}) {
		t.Fatal("expected replay violation to be detected")
	}
	if DefaultObjectiveWeights() != obj.Weights || DefaultObjectiveScaling() != obj.Scaling {
		t.Fatal("default objective accessors mismatch")
	}
	if m := MetricsFromStats(optEval.Suite.Seeds[0].Stats); m.Decisions <= 0 {
		t.Fatalf("expected positive Decisions from MetricsFromStats, got %+v", m)
	}
}
