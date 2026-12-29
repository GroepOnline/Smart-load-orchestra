package ilbopt

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func testReplayBundle() ilbsim.ReplayBundle {
	return ilbsim.ReplayBundle{
		Name: "prod-trace-fixture",
		Records: []ilbsim.ReplayRecord{
			{
				SchemaVersion: ilbsim.ReplaySchemaVersion,
				Type:          ilbsim.ReplayTypeFleetSnapshot,
				Step:          0,
				TimestampMs:   1_000,
				Fleet: &ilbsim.ReplayFleetSnapshot{
					Pools: []ilb.PoolInput{
						{ID: "polp_01", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
					},
					Systems: []ilb.SystemInput{
						{
							ID:                 "sys_01",
							PoolID:             "polp_01",
							Tier:               1,
							Status:             ilb.StatusOnline,
							Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
							MaxConcurrency:     4,
							SupportedIsolation: []string{"container"},
							HandoffModes:       []string{ilb.HandoffJITEphemeral},
							Capabilities:       []string{"docker"},
							PSI:                ilb.PSI{CPUAvg10: 20_000_000, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
						},
						{
							ID:                 "sys_02",
							PoolID:             "polp_01",
							Tier:               1,
							Status:             ilb.StatusOnline,
							Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
							MaxConcurrency:     4,
							SupportedIsolation: []string{"container"},
							HandoffModes:       []string{ilb.HandoffJITEphemeral},
							Capabilities:       []string{"docker"},
							PSI:                ilb.PSI{CPUAvg10: 25_000_000, MemoryAvg10: 25_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
						},
					},
				},
			},
			{
				SchemaVersion: ilbsim.ReplaySchemaVersion,
				Type:          ilbsim.ReplayTypeOutcome,
				Step:          1,
				TimestampMs:   1_100,
				Outcome:       &ilbsim.ReplayOutcome{JobID: "job_01", SystemID: "sys_01", LatencyMs: 40, CostMicro: 400_000, Failed: false},
			},
			{
				SchemaVersion: ilbsim.ReplaySchemaVersion,
				Type:          ilbsim.ReplayTypeOutcome,
				Step:          2,
				TimestampMs:   1_200,
				Outcome:       &ilbsim.ReplayOutcome{JobID: "job_02", SystemID: "sys_02", LatencyMs: 120, CostMicro: 1_200_000, Failed: false},
			},
			{
				SchemaVersion: ilbsim.ReplaySchemaVersion,
				Type:          ilbsim.ReplayTypeJobArrival,
				Step:          1,
				TimestampMs:   1_100,
				Job: &ilbsim.ReplayJobArrival{
					Job: ilb.JobInput{
						ID:                "job_01",
						PoolID:            "polp_01",
						SourceClass:       "workload",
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
				Type:          ilbsim.ReplayTypeJobArrival,
				Step:          2,
				TimestampMs:   1_200,
				Job: &ilbsim.ReplayJobArrival{
					Job: ilb.JobInput{
						ID:                "job_02",
						PoolID:            "polp_01",
						SourceClass:       "workload",
						HandoffMode:       ilb.HandoffJITEphemeral,
						RequiredIsolation: "container",
						Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
						EstimatedUnits:    100,
					},
					Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
				},
			},
		},
	}
}

func TestOptimizeWithReplayIsDeterministic(t *testing.T) {
	t.Parallel()
	bundle := testReplayBundle()
	cfg := DefaultConfig()
	cfg.Iterations = 3
	cfg.Seed = 42
	cfg.ReplayBundle = &bundle
	cfg.ReplayWeight = 0.5

	res1, err := Optimize(ilbsim.DefaultPolicy(), cfg)
	if err != nil {
		t.Fatalf("Optimize 1: %v", err)
	}
	res2, err := Optimize(ilbsim.DefaultPolicy(), cfg)
	if err != nil {
		t.Fatalf("Optimize 2: %v", err)
	}
	if res1.Best.Replay == nil || res2.Best.Replay == nil {
		t.Fatal("expected non-nil replay result")
	}
	if res1.Best.ObjectiveScore != res2.Best.ObjectiveScore {
		t.Fatalf("non-deterministic score: %v vs %v", res1.Best.ObjectiveScore, res2.Best.ObjectiveScore)
	}
	if res1.Best.Replay.Digest != res2.Best.Replay.Digest {
		t.Fatalf("non-deterministic replay digest: %s vs %s", res1.Best.Replay.Digest, res2.Best.Replay.Digest)
	}
}
