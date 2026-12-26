package ilbsim_test

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestSuiteTelemetryAggregatesSuiteResults(t *testing.T) {
	suite, err := ilbsim.RunAll(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll failed: %v", err)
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
	if tel.P95LatencyMs != float64(int64(tel.P95LatencyMs)) {
		t.Fatalf("expected pooled nearest-rank integer P95LatencyMs, got %.4f", tel.P95LatencyMs)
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
					Outcomes: ilbsim.OutcomeTelemetry{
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
					Outcomes: ilbsim.OutcomeTelemetry{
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
