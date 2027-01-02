package ilbsim

import (
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestOutcomeTelemetryPopulatedWithoutDigestDrift(t *testing.T) {
	suite, err := RunAll(DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll failed: %v", err)
	}
	for i, res := range suite.Seeds {
		if res.Digest != GoldenDigests[i] {
			t.Fatalf("seed %d digest = %s, want %s", i, res.Digest, GoldenDigests[i])
		}
		out := res.Stats.Outcomes
		if out.Count != res.Stats.Decisions {
			t.Errorf("seed %d outcome count = %d, want decisions %d", i, out.Count, res.Stats.Decisions)
		}
		if out.MeanLatencyMs <= 0 {
			t.Errorf("seed %d mean latency = %.2f, want > 0", i, out.MeanLatencyMs)
		}
		if out.P95LatencyMs <= 0 || float64(out.P95LatencyMs) < out.MeanLatencyMs {
			t.Errorf("seed %d p95 latency = %d (mean=%.2f), want >= mean", i, out.P95LatencyMs, out.MeanLatencyMs)
		}
		if out.FailureRate <= 0 || out.FailureRate >= 1 {
			t.Errorf("seed %d failure rate = %.4f, want in (0, 1)", i, out.FailureRate)
		}
		if out.TotalCost <= 0 {
			t.Errorf("seed %d total cost = %d, want > 0", i, out.TotalCost)
		}
		if out.latencies != nil {
			t.Errorf("seed %d latencies slice was not cleared after finalize", i)
		}
	}
}

func TestOutcomeTelemetryEdgeCases(t *testing.T) {
	var empty OutcomeTelemetry
	_ = empty.finalizeWithSamples()
	if empty.MeanLatencyMs != 0 || empty.P95LatencyMs != 0 || empty.FailureRate != 0 {
		t.Fatalf("unexpected non-zero empty telemetry: %+v", empty)
	}
	if got := percentileNearestRank(nil, 95); got != 0 {
		t.Fatalf("percentileNearestRank(nil) = %d, want 0", got)
	}

	var tel OutcomeTelemetry
	for i := int64(1); i <= 20; i++ {
		tel.record(i*10, i*100, i%5 == 0)
	}
	_ = tel.finalizeWithSamples()
	if tel.Count != 20 || tel.Failures != 4 {
		t.Fatalf("got count=%d failures=%d, want 20/4", tel.Count, tel.Failures)
	}
	if tel.MeanLatencyMs != 105 {
		t.Fatalf("mean latency = %.2f, want 105", tel.MeanLatencyMs)
	}
	if tel.P95LatencyMs != 190 {
		t.Fatalf("p95 latency = %d, want 190", tel.P95LatencyMs)
	}
	if tel.FailureRate != 0.2 {
		t.Fatalf("failure rate = %.4f, want 0.2", tel.FailureRate)
	}
	if tel.TotalCost != 21000 {
		t.Fatalf("total cost = %d, want 21000", tel.TotalCost)
	}
}

func TestRunScenariosDeterministicAndValid(t *testing.T) {
	prodPol := DefaultPolicy()
	prodPol.PSILimits = ilb.PSILimits{
		CPUAvg10:    50_000_000,
		MemoryAvg10: 50_000_000,
		IOAvg10:     50_000_000,
		MaxAgeMs:    30_000,
	}

	for _, tc := range []struct {
		name string
		pol  ilb.PolicyConfig
	}{
		{name: "default_policy", pol: DefaultPolicy()},
		{name: "production_psi_policy", pol: prodPol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run1, err := RunScenarios(tc.pol)
			if err != nil {
				t.Fatalf("RunScenarios run 1 failed: %v", err)
			}
			run2, err := RunScenarios(tc.pol)
			if err != nil {
				t.Fatalf("RunScenarios run 2 failed: %v", err)
			}
			if len(run1) != 2 || len(run2) != 2 {
				t.Fatalf("got %d/%d scenarios, want 2", len(run1), len(run2))
			}
			for i := range run1 {
				if run1[i].Name != run2[i].Name ||
					run1[i].Steps != run2[i].Steps ||
					run1[i].Decisions != run2[i].Decisions ||
					run1[i].Rejected != run2[i].Rejected {
					t.Fatalf("scenario %s nondeterministic: %+v vs %+v", run1[i].Name, run1[i], run2[i])
				}
				if len(run1[i].Violations) != 0 {
					t.Fatalf("scenario %s had violations: %v", run1[i].Name, run1[i].Violations)
				}
				if run1[i].Decisions == 0 || run1[i].Rejected == 0 {
					t.Fatalf("scenario %s must exercise both decisions and rejections: %+v", run1[i].Name, run1[i])
				}
			}
		})
	}
}

func TestRunScenariosInvalidPolicy(t *testing.T) {
	bad := DefaultPolicy()
	bad.EWMADecay = 1.5
	if _, err := RunScenarios(bad); err == nil {
		t.Fatal("expected error from RunScenarios for invalid policy")
	}
	if _, err := RunPSIStalenessScenario(bad); err == nil {
		t.Fatal("expected error from RunPSIStalenessScenario for invalid policy")
	}
	if _, err := RunToolchainScenario(bad); err == nil {
		t.Fatal("expected error from RunToolchainScenario for invalid policy")
	}
}

func TestScenarioCheckersDetectViolations(t *testing.T) {
	t.Run("psi_stale_assignment_detected", func(t *testing.T) {
		nowMs := int64(100_000)
		maxAge := int64(5_000)
		systems := buildPSIStalenessSystems(0, nowMs, maxAge)
		var res ScenarioResult
		checkPSIStalenessStep(&res, 0, nowMs, maxAge, systems, ilb.Decision{
			Chosen: ilb.ScoredCandidate{SystemID: "sys_stale"},
		}, nil)
		if len(res.Violations) != 1 || !strings.Contains(res.Violations[0], "stale-PSI") {
			t.Fatalf("expected stale-PSI violation, got %v", res.Violations)
		}
		checkPSIStalenessStep(&res, 20, nowMs, maxAge, systems, ilb.Decision{
			Chosen: ilb.ScoredCandidate{SystemID: "sys_fresh_1"},
		}, nil)
		if len(res.Violations) != 2 || !strings.Contains(res.Violations[1], "all-stale") {
			t.Fatalf("expected all-stale violation, got %v", res.Violations)
		}
		checkPSIStalenessStep(&res, 0, nowMs, maxAge, systems, ilb.Decision{}, ilb.ErrDeadSelector)
		if len(res.Violations) != 3 || !strings.Contains(res.Violations[2], "unexpected rejection") {
			t.Fatalf("expected unexpected rejection violation, got %v", res.Violations)
		}
	})

	t.Run("toolchain_mismatch_detected", func(t *testing.T) {
		systems := buildToolchainSystems()
		tc := toolchainScenarioCases()[0]
		var res ScenarioResult
		checkToolchainStep(&res, tc, systems, ilb.Decision{
			Chosen: ilb.ScoredCandidate{SystemID: "sys_bare"},
		}, nil)
		if len(res.Violations) != 1 || !strings.Contains(res.Violations[0], "mismatched toolchain") {
			t.Fatalf("expected mismatched toolchain violation, got %v", res.Violations)
		}
		rejectCase := toolchainScenarioCases()[2]
		checkToolchainStep(&res, rejectCase, systems, ilb.Decision{
			Chosen: ilb.ScoredCandidate{SystemID: "sys_go_126"},
		}, nil)
		if len(res.Violations) != 2 || !strings.Contains(res.Violations[1], "expected rejection") {
			t.Fatalf("expected rejection violation, got %v", res.Violations)
		}
		checkToolchainStep(&res, tc, systems, ilb.Decision{}, ilb.ErrDeadSelector)
		if len(res.Violations) != 3 || !strings.Contains(res.Violations[2], "unexpected rejection") {
			t.Fatalf("expected unexpected rejection violation, got %v", res.Violations)
		}
	})
}

func TestBuildSchedule128ToolchainPSIInput(t *testing.T) {
	in := BuildSchedule128ToolchainPSIInput()
	if len(in.Systems) != 128 {
		t.Fatalf("got %d systems, want 128", len(in.Systems))
	}
	if len(in.Job.RequiredToolchains) != 2 {
		t.Fatalf("got %d required toolchains, want 2", len(in.Job.RequiredToolchains))
	}

	pol := DefaultPolicy()
	pol.PSILimits = ilb.PSILimits{
		CPUAvg10:    50_000_000,
		MemoryAvg10: 50_000_000,
		IOAvg10:     50_000_000,
		MaxAgeMs:    30_000,
	}
	sched, err := ilb.NewScheduler(pol)
	if err != nil {
		t.Fatalf("NewScheduler failed: %v", err)
	}
	dec, err := sched.Schedule(in)
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	idx := slices.IndexFunc(in.Systems, func(s ilb.SystemInput) bool {
		return s.ID == dec.Chosen.SystemID
	})
	if idx < 0 {
		t.Fatalf("chosen system %q not found in input", dec.Chosen.SystemID)
	}
	chosen := in.Systems[idx]
	if in.NowMs-chosen.PSI.AsOfMs > pol.PSILimits.MaxAgeMs {
		t.Fatalf("chosen system %s has stale PSI (as_of=%d, now=%d)", chosen.ID, chosen.PSI.AsOfMs, in.NowMs)
	}
	if !systemMatchesAllToolchains(&chosen, in.Job.RequiredToolchains) {
		t.Fatalf("chosen system %s does not satisfy required toolchains", chosen.ID)
	}
}
