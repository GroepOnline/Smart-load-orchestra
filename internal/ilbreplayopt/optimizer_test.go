package ilbreplayopt_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplayopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

func baseTestPolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay:               0.85,
		PeakDecay:               0.95,
		UCB1Mu:                  0.7,
		DiscountGamma:           0.97,
		Weights:                 ilb.Weights{Fit: 0.5, Load: 0.5, Pressure: 1.2, Latency: 0.5, Health: 0.5, Cost: 1.2},
		PSILimits:               ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   3_000,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.05,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 4},
		MinEstimatedUnits:       1,
	}
}

func sampleReplayJSONL(t *testing.T) []byte {
	t.Helper()
	// sys_fast is healthy and low-latency with moderate CPU PSI; sys_slow is cheap
	// on cost but has much higher latency and failure rate. Starting with high cost
	// weight and low latency/health weight allows bounded search to discover a
	// strictly better policy via counterfactual replay evaluation.
	recs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools: []replayschema.ReplayPool{{ID: "pool_opt", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []replayschema.ReplaySystem{
					{
						ID: "sys_fast", PoolID: "pool_opt", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 8,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 30_000_000, MemoryAvg10: 20_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
					{
						ID: "sys_slow", PoolID: "pool_opt", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 8,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 15_000_000, MemoryAvg10: 15_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		// Seed empirical learning state and outcome profiles for both systems.
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 2, TimestampMs: 1_050,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_fast", LatencyMs: 35, Cost: 900, Failed: false},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 3, TimestampMs: 1_060,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_slow", LatencyMs: 900, Cost: 100, Failed: true},
		},
	}
	seq := int64(4)
	for i := range 6 {
		ts := int64(1_200 + i*200)
		jobID := "job_" + string(rune('a'+i))
		recs = append(recs,
			replayschema.ReplayRecord{
				SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: seq, TimestampMs: ts,
				JobArrival: &replayschema.ReplayJobArrival{
					Job: ilb.JobInput{
						ID: jobID, PoolID: "pool_opt", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
						RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
					},
					Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
				},
			},
			replayschema.ReplayRecord{
				SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: seq + 1, TimestampMs: ts + 50,
				Outcome: &replayschema.ReplayOutcome{JobID: jobID, SystemID: "sys_slow", LatencyMs: 900, Cost: 100, Failed: true},
			},
		)
		seq += 2
	}
	var buf bytes.Buffer
	for _, rec := range recs {
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func TestOptimizeContextDeterministicAndImprovesCounterfactualReplay(t *testing.T) {
	raw := sampleReplayJSONL(t)
	pol := baseTestPolicy()

	req := ilbreplayopt.OptimizeRequest{
		BasePolicy:    pol,
		ReplayJSONL:   raw,
		MaxIterations: 12,
		Seed:          42,
	}
	r1, err := ilbreplayopt.OptimizeContext(context.Background(), req)
	if err != nil {
		t.Fatalf("OptimizeContext 1: %v", err)
	}
	r2, err := ilbreplayopt.OptimizeContext(context.Background(), req)
	if err != nil {
		t.Fatalf("OptimizeContext 2: %v", err)
	}
	if r1.IterationsRun != 12 || r1.BestScore != r2.BestScore || r1.KeptCount != r2.KeptCount {
		t.Fatalf("non-deterministic result: r1=%+v r2=%+v", r1, r2)
	}
	if r1.KeptCount == 0 || r1.BestScore >= r1.BaselineScore {
		t.Fatalf("expected counterfactual replay improvement, got baseline=%.6f best=%.6f kept=%d", r1.BaselineScore, r1.BestScore, r1.KeptCount)
	}
	if len(r1.SafetyViolations) != 0 {
		t.Fatalf("unexpected safety violations: %v", r1.SafetyViolations)
	}

	// Verify Control adapter mirrors OptimizeContext.
	adapter := ilbreplayopt.NewControlOptimizer()
	ctrlRes, err := adapter.OptimizeILBPolicy(context.Background(), control.ILBOptimizeRequest{
		BasePolicy:    pol,
		ReplayJSONL:   raw,
		MaxIterations: 12,
		Seed:          42,
	})
	if err != nil {
		t.Fatalf("ControlOptimizer.OptimizeILBPolicy: %v", err)
	}
	if ctrlRes.BestScore != r1.BestScore || ctrlRes.KeptCount != r1.KeptCount || ctrlRes.IterationsRun != r1.IterationsRun {
		t.Fatalf("control adapter diverged: got=%+v want=%+v", ctrlRes, r1)
	}
}

func TestOptimizeContextValidationAndCancellation(t *testing.T) {
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version": 2}`)); err == nil {
		t.Fatal("expected error for unsupported schema_version")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version": 1, "unknown": true}`)); err == nil {
		t.Fatal("expected error for unknown settings field")
	}
	if _, err := ilbreplayopt.LoadReplayBundle(strings.NewReader("")); err == nil {
		t.Fatal("expected error for empty replay bundle")
	}
	if _, err := ilbreplayopt.LoadReplayBundle(strings.NewReader(`{"schema_version":"9.9","kind":"snapshot"}`)); err == nil {
		t.Fatal("expected error for unsupported replay schema_version")
	}
	if _, err := ilbreplayopt.LoadReplayBundle(strings.NewReader(`{"schema_version":"1.0","kind":"unknown"}`)); err == nil {
		t.Fatal("expected error for unknown replay record kind")
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ilbreplayopt.OptimizeContext(canceled, ilbreplayopt.OptimizeRequest{
		BasePolicy:  baseTestPolicy(),
		ReplayJSONL: sampleReplayJSONL(t),
	}); err == nil {
		t.Fatal("expected error on canceled context")
	}

	badPol := baseTestPolicy()
	badPol.EWMADecay = 0.999 // outside search bounds
	if _, err := ilbreplayopt.OptimizeContext(context.Background(), ilbreplayopt.OptimizeRequest{
		BasePolicy:  badPol,
		ReplayJSONL: sampleReplayJSONL(t),
	}); err == nil {
		t.Fatal("expected error for out-of-bounds base policy")
	}

	// Cover ParseSettings trailing data & validation error branches.
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version":1}{}`)); err == nil {
		t.Fatal("expected error for trailing JSON data")
	}
	for _, mutate := range []func(*ilbreplayopt.Settings){
		func(s *ilbreplayopt.Settings) { s.Iterations = -1 },
		func(s *ilbreplayopt.Settings) { s.StepScale = 0 },
		func(s *ilbreplayopt.Settings) { s.MinImprovement = -1 },
		func(s *ilbreplayopt.Settings) { s.Objective.Weights = ilbreplayopt.ObjectiveWeights{} },
		func(s *ilbreplayopt.Settings) { s.Objective.Weights.MeanLatency = -1 },
		func(s *ilbreplayopt.Settings) { s.Objective.Scaling.RefMeanLatencyMs = 0 },
		func(s *ilbreplayopt.Settings) { s.Bounds.EWMADecay = ilbreplayopt.FloatBound{Min: 0, Max: 0.9} },
		func(s *ilbreplayopt.Settings) { s.Bounds.Weight = ilbreplayopt.FloatBound{Min: -1, Max: 1} },
		func(s *ilbreplayopt.Settings) {
			s.Bounds.EWMADecay = ilbreplayopt.FloatBound{Min: 0.8, Max: 0.9}
			s.Bounds.PeakDecay = ilbreplayopt.FloatBound{Min: 0.5, Max: 0.7}
		},
		func(s *ilbreplayopt.Settings) {
			s.Bounds.LatencySaturationMs = ilbreplayopt.Int64Bound{Min: 500, Max: 100}
		},
	} {
		s := ilbreplayopt.DefaultSettings()
		mutate(&s)
		if err := s.Validate(); err == nil {
			t.Fatalf("expected invalid settings to fail validation: %+v", s)
		}
	}

	// Cover missing-payload record validation and PSI/admission replay paths.
	for _, badLine := range []string{
		`{"schema_version":"1.0","kind":"snapshot"}`,
		`{"schema_version":"1.0","kind":"psi"}`,
		`{"schema_version":"1.0","kind":"job_arrival"}`,
		`{"schema_version":"1.0","kind":"outcome"}`,
	} {
		if _, err := ilbreplayopt.LoadReplayBundle(strings.NewReader(badLine)); err == nil {
			t.Fatalf("expected LoadReplayBundle error for %s", badLine)
		}
	}

	// Replay with PSI spike + unschedulable isolation (admission/degraded ratio).
	psiRecs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 1, TimestampMs: 1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Systems: []replayschema.ReplaySystem{{
					ID: "sys_1", PoolID: "pool_x", Tier: 1, Status: ilb.StatusOnline,
					Resources: ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}, MaxConcurrency: 2,
					SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
					PSI: ilb.PSI{CPUAvg10: 10_000_000, AsOfMs: 1_000},
				}},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindPSI, Sequence: 2, TimestampMs: 1_100,
			PSI: &replayschema.ReplayPSIObservation{SystemID: "sys_1", Status: ilb.StatusOnline, CPUAvg10: 95_000_000, AsOfMs: 1_100},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 3, TimestampMs: 1_200,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_unsched", PoolID: "pool_x", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
	}
	var psiBuf bytes.Buffer
	for _, r := range psiRecs {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		psiBuf.Write(raw)
		psiBuf.WriteByte('\n')
	}
	bundle, err := ilbreplayopt.LoadReplayBundle(&psiBuf)
	if err != nil {
		t.Fatalf("LoadReplayBundle(psi): %v", err)
	}
	eval, err := ilbreplayopt.EvaluateReplay(baseTestPolicy(), bundle, ilbreplayopt.DefaultSettings().Objective)
	if err != nil {
		t.Fatalf("EvaluateReplay(psi): %v", err)
	}
	if eval.Decisions != 0 || eval.DegradedRatio <= 0 || len(eval.Violations) != 0 {
		t.Fatalf("expected PSI-blocked admission without safety violations, got %+v", eval)
	}
}

func marshalReplayRecords(t *testing.T, recs []replayschema.ReplayRecord) []byte {
	t.Helper()
	var buf bytes.Buffer
	for _, r := range recs {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func TestEvaluateReplayCausalProfilesSnapshotReplacementAndPoolValidation(t *testing.T) {
	pol := baseTestPolicy()
	obj := ilbreplayopt.DefaultSettings().Objective

	// 1. Causal outcome profiles: a counterfactual job at t=1100 assigned to sys_a
	// (when the recorded outcome was on sys_b) must NOT see a future sys_a outcome
	// recorded at t=2000; it must only see prior sys_a outcomes (none -> fallback to
	// observed outcome latency 100ms, not future 900ms).
	causalRecs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 1, TimestampMs: 1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools: []replayschema.ReplayPool{{ID: "pool_c", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []replayschema.ReplaySystem{
					{
						ID: "sys_a", PoolID: "pool_c", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 5_000_000, AsOfMs: 1_000},
					},
					{
						ID: "sys_b", PoolID: "pool_c", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 60_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 2, TimestampMs: 1_100,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_early", PoolID: "pool_c", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 3, TimestampMs: 1_150,
			Outcome: &replayschema.ReplayOutcome{JobID: "job_early", SystemID: "sys_b", LatencyMs: 100, Cost: 50, Failed: false},
		},
		// Future outcome for sys_a arrives later; must not leak back to t=1150.
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 4, TimestampMs: 2_000,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_a", LatencyMs: 900, Cost: 50, Failed: false},
		},
	}
	causalBundle, err := ilbreplayopt.LoadReplayBundle(bytes.NewReader(marshalReplayRecords(t, causalRecs)))
	if err != nil {
		t.Fatalf("LoadReplayBundle(causal): %v", err)
	}
	causalEval, err := ilbreplayopt.EvaluateReplay(pol, causalBundle, obj)
	if err != nil {
		t.Fatalf("EvaluateReplay(causal): %v", err)
	}
	// Two outcomes: 100ms (job_early without future leak) + 900ms (t=2000) => mean 500ms.
	// If future leaked into t=1150, both would be 900ms => mean 900ms.
	if causalEval.MeanLatencyMs != 500 {
		t.Fatalf("causal replay mean latency = %.1f; want 500 (future outcome leaked)", causalEval.MeanLatencyMs)
	}

	// 2. Point-in-time snapshot replacement & unknown pool rejection:
	// First snapshot has sys_a in pool_a; second snapshot drops sys_a (empty systems)
	// and defines pool_a. Both a job in pool_a (no remaining systems) and a job in
	// unlisted pool_missing must count as DeadSelectors rather than scheduling.
	snapRecs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 1, TimestampMs: 1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools: []replayschema.ReplayPool{{ID: "pool_a", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []replayschema.ReplaySystem{{
					ID: "sys_a", PoolID: "pool_a", Tier: 1, Status: ilb.StatusOnline,
					Resources: ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}, MaxConcurrency: 4,
					SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
				}},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindSnapshot, Sequence: 2, TimestampMs: 1_100,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools:   []replayschema.ReplayPool{{ID: "pool_a", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: nil,
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 3, TimestampMs: 1_200,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_removed_sys", PoolID: "pool_a", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: 4, TimestampMs: 1_300,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID: "job_unknown_pool", PoolID: "pool_missing", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
					RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			},
		},
	}
	snapBundle, err := ilbreplayopt.LoadReplayBundle(bytes.NewReader(marshalReplayRecords(t, snapRecs)))
	if err != nil {
		t.Fatalf("LoadReplayBundle(snap): %v", err)
	}
	snapEval, err := ilbreplayopt.EvaluateReplay(pol, snapBundle, obj)
	if err != nil {
		t.Fatalf("EvaluateReplay(snap): %v", err)
	}
	if snapEval.Decisions != 0 || snapEval.DeadSelectors != 2 {
		t.Fatalf("expected 0 decisions and 2 dead selectors, got %+v", snapEval)
	}
}

func TestLoadReplayBundleHandlesSnapshotAbove4MiB(t *testing.T) {
	// Pad a single snapshot line past 4 MiB (but below the 8 MiB bundle cap).
	padCap := strings.Repeat("c", 5<<20)
	rec := replayschema.ReplayRecord{
		SchemaVersion: replayschema.ReplaySchemaVersion,
		Kind:          replayschema.ReplayKindSnapshot,
		Sequence:      1,
		TimestampMs:   1_000,
		Snapshot: &replayschema.ReplaySnapshot{
			Systems: []replayschema.ReplaySystem{{
				ID: "sys_large", PoolID: "pool_large", Tier: 1, Status: ilb.StatusOnline,
				Capabilities: []string{padCap},
			}},
		},
	}
	raw := marshalReplayRecords(t, []replayschema.ReplayRecord{rec})
	if len(raw) <= 4<<20 {
		t.Fatalf("expected test record > 4 MiB, got %d bytes", len(raw))
	}
	bundle, err := ilbreplayopt.LoadReplayBundle(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("LoadReplayBundle(>4MiB): %v", err)
	}
	if len(bundle.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(bundle.Records))
	}
}
