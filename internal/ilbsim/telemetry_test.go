package ilbsim_test

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestOutcomeTelemetryPreservesGoldenDigests(t *testing.T) {
	suite, err := ilbsim.RunAll(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll failed: %v", err)
	}
	for i, res := range suite.Seeds {
		if res.Digest != ilbsim.GoldenDigests[i] {
			t.Fatalf("seed %d digest = %s, want %s", i, res.Digest, ilbsim.GoldenDigests[i])
		}
		if res.Stats.OutcomeCount != res.Stats.Decisions {
			t.Errorf("seed %d OutcomeCount=%d, want Decisions=%d", i, res.Stats.OutcomeCount, res.Stats.Decisions)
		}
		if res.Stats.MeanLatencyMs <= 0 {
			t.Errorf("seed %d MeanLatencyMs=%v, want > 0", i, res.Stats.MeanLatencyMs)
		}
		if res.Stats.P95LatencyMs < res.Stats.MeanLatencyMs {
			t.Errorf("seed %d P95LatencyMs=%v < MeanLatencyMs=%v", i, res.Stats.P95LatencyMs, res.Stats.MeanLatencyMs)
		}
		if res.Stats.FailureRate <= 0 || res.Stats.FailureRate >= 1 {
			t.Errorf("seed %d FailureRate=%v, want in (0, 1)", i, res.Stats.FailureRate)
		}
		if res.Stats.TotalCost <= 0 {
			t.Errorf("seed %d TotalCost=%d, want > 0", i, res.Stats.TotalCost)
		}
	}

	tel := suite.Telemetry()
	if tel.TotalOutcomes == 0 {
		t.Fatal("expected non-zero TotalOutcomes")
	}
	if tel.MeanLatencyMs <= 0 || tel.P95LatencyMs <= 0 || tel.FailureRate <= 0 || tel.TotalCost <= 0 {
		t.Fatalf("expected non-zero suite telemetry, got %+v", tel)
	}
	if tel.P95LatencyMs < tel.MeanLatencyMs {
		t.Fatalf("suite P95LatencyMs=%v < MeanLatencyMs=%v", tel.P95LatencyMs, tel.MeanLatencyMs)
	}
	if tel.MeanDegradedRatio <= 0 || tel.MinRecoveryReentries <= 0 {
		t.Fatalf("unexpected degraded/recovery telemetry: %+v", tel)
	}
}

func TestSuiteTelemetryEdgeCases(t *testing.T) {
	empty := ilbsim.SuiteResult{}
	if got := empty.Telemetry(); got != (ilbsim.SuiteTelemetry{}) {
		t.Fatalf("empty suite telemetry = %+v, want zero", got)
	}

	synthetic := ilbsim.SuiteResult{
		Seeds: []ilbsim.SeedResult{
			{
				Seed: 0,
				Stats: ilbsim.Stats{
					OutcomeStats: ilbsim.OutcomeStats{
						MeanLatencyMs: 50,
						P95LatencyMs:  90,
						FailureRate:   0.02,
						TotalCost:     1000,
					},
				},
			},
			{
				Seed: 1,
				Stats: ilbsim.Stats{
					OutcomeStats: ilbsim.OutcomeStats{
						MeanLatencyMs: 70,
						P95LatencyMs:  110,
						FailureRate:   0.04,
						TotalCost:     2000,
					},
				},
			},
		},
	}
	tel := synthetic.Telemetry()
	if tel.MeanLatencyMs != 60 || tel.P95LatencyMs != 100 || tel.TotalCost != 3000 {
		t.Fatalf("unexpected synthetic telemetry: %+v", tel)
	}
}
