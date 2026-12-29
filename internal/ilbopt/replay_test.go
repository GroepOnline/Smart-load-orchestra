package ilbopt

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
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
