package ilbsim_test

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestRunExtendedScenariosDefaultAndExplicitMaxAge(t *testing.T) {
	cases := []struct {
		name   string
		policy ilb.PolicyConfig
	}{
		{
			name:   "default_policy",
			policy: ilbsim.DefaultPolicy(),
		},
		{
			name: "explicit_max_age",
			policy: func() ilb.PolicyConfig {
				p := ilbsim.DefaultPolicy()
				p.PSILimits.MaxAgeMs = 30_000
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := ilbsim.RunExtendedScenarios(tc.policy)
			if err != nil {
				t.Fatalf("RunExtendedScenarios failed: %v", err)
			}
			if res.SafetyViolations() != 0 {
				t.Fatalf("unexpected safety violations: %+v", res)
			}
			if res.PSIStaleDecisions == 0 || res.PSIStaleDeadSelectors == 0 {
				t.Fatalf("PSI staleness scenario did not exercise both paths: %+v", res)
			}
			if res.ToolchainDecisions == 0 || res.ToolchainDeadSelectors == 0 {
				t.Fatalf("toolchain scenario did not exercise both paths: %+v", res)
			}
			if violations := ilbsim.CheckExtendedScenarios(res); len(violations) != 0 {
				t.Fatalf("unexpected extended scenario violations: %v", violations)
			}
		})
	}
}

func TestRunExtendedScenariosInvalidPolicy(t *testing.T) {
	bad := ilbsim.DefaultPolicy()
	bad.EWMADecay = 2.0
	if _, err := ilbsim.RunExtendedScenarios(bad); err == nil {
		t.Fatal("expected error for invalid policy")
	}
}

func TestCheckExtendedScenariosDetectsViolations(t *testing.T) {
	bad := ilbsim.ExtendedScenarioResult{
		PSIStaleAssigns:          2,
		ToolchainMismatchAssigns: 1,
	}
	if bad.SafetyViolations() != 3 {
		t.Fatalf("SafetyViolations() = %d, want 3", bad.SafetyViolations())
	}
	violations := ilbsim.CheckExtendedScenarios(bad)
	joined := strings.Join(violations, "; ")
	for _, want := range []string{
		"stale PSI assigned",
		"toolchain mismatch assigned",
		"psi staleness scenario produced zero valid assignments",
		"psi staleness all-stale window never rejected",
		"toolchain scenario produced zero valid assignments",
		"toolchain unsatisfiable window never rejected",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected violation %q in %v", want, violations)
		}
	}
}

func TestBuildSchedule128ExtendedBenchmarkInputs(t *testing.T) {
	sched, err := ilb.NewScheduler(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("NewScheduler failed: %v", err)
	}

	t.Run("psi_stale", func(t *testing.T) {
		in := ilbsim.BuildSchedule128PSIStaleInput()
		if len(in.Systems) != 128 {
			t.Fatalf("got %d systems, want 128", len(in.Systems))
		}
		dec, err := sched.Schedule(in)
		if err != nil {
			t.Fatalf("Schedule failed: %v", err)
		}
		if dec.Chosen.SystemID == "" {
			t.Fatal("expected non-empty chosen system")
		}
		for _, sys := range in.Systems {
			if sys.ID == dec.Chosen.SystemID {
				if in.NowMs-sys.PSI.AsOfMs > in.Rule.PSIOverrides.MaxAgeMs {
					t.Fatalf("scheduler chose stale system %s", sys.ID)
				}
			}
		}
	})

	t.Run("toolchain", func(t *testing.T) {
		in := ilbsim.BuildSchedule128ToolchainInput()
		if len(in.Systems) != 128 {
			t.Fatalf("got %d systems, want 128", len(in.Systems))
		}
		dec, err := sched.Schedule(in)
		if err != nil {
			t.Fatalf("Schedule failed: %v", err)
		}
		if dec.Chosen.SystemID == "" {
			t.Fatal("expected non-empty chosen system")
		}
	})
}
