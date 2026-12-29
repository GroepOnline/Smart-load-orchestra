package ilbsim_test

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestRunAllMatchesGoldenDigestsAndInvariants(t *testing.T) {
	suite, err := ilbsim.RunAll(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll failed: %v", err)
	}
	if len(suite.Seeds) != ilbsim.SeedCount {
		t.Fatalf("got %d seeds, want %d", len(suite.Seeds), ilbsim.SeedCount)
	}
	for i, res := range suite.Seeds {
		if res.Seed != byte(i) {
			t.Errorf("seed index %d has Seed=%d", i, res.Seed)
		}
		if res.Digest != ilbsim.GoldenDigests[i] {
			t.Errorf("seed %d digest = %s, want %s", i, res.Digest, ilbsim.GoldenDigests[i])
		}
		if res.Stats.SafetyViolations() != 0 {
			t.Errorf("seed %d safety violations = %d", i, res.Stats.SafetyViolations())
		}
		if ratio := res.Stats.DegradedRatio(); ratio <= 0 || ratio >= 0.5 {
			t.Errorf("seed %d degraded ratio = %.4f, want in (0, 0.5)", i, ratio)
		}
		if reentries := res.Stats.RecoveryReentries(); reentries <= 0 {
			t.Errorf("seed %d recovery re-entries = %d, want > 0", i, reentries)
		}
	}
	if violations := ilbsim.CheckSuite(suite); len(violations) != 0 {
		t.Fatalf("unexpected invariant violations: %v", violations)
	}
}

func TestRunAllWithPSIMaxAgeMatchesGoldenDigests(t *testing.T) {
	defSuite, err := ilbsim.RunAll(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll(DefaultPolicy) failed: %v", err)
	}

	pol := ilbsim.DefaultPolicy()
	pol.PSILimits.MaxAgeMs = 30_000
	suite, err := ilbsim.RunAll(pol)
	if err != nil {
		t.Fatalf("RunAll(MaxAgeMs=30000) failed: %v", err)
	}
	if len(suite.Seeds) != ilbsim.SeedCount {
		t.Fatalf("got %d seeds, want %d", len(suite.Seeds), ilbsim.SeedCount)
	}
	for i, res := range suite.Seeds {
		if res.Digest != ilbsim.GoldenDigests[i] {
			t.Errorf("seed %d digest = %s, want %s", i, res.Digest, ilbsim.GoldenDigests[i])
		}
		if res.Stats.DeadSelectors != defSuite.Seeds[i].Stats.DeadSelectors {
			t.Errorf("seed %d dead selectors = %d, want %d (unexpected step-0 psi_stale rejection)",
				i, res.Stats.DeadSelectors, defSuite.Seeds[i].Stats.DeadSelectors)
		}
		if res.Stats.Decisions != defSuite.Seeds[i].Stats.Decisions {
			t.Errorf("seed %d decisions = %d, want %d", i, res.Stats.Decisions, defSuite.Seeds[i].Stats.Decisions)
		}
	}
	if violations := ilbsim.CheckSuite(suite); len(violations) != 0 {
		t.Fatalf("unexpected invariant violations with MaxAgeMs=30000: %v", violations)
	}
}

func TestRunSeedInvalidPolicy(t *testing.T) {
	bad := ilbsim.DefaultPolicy()
	bad.EWMADecay = 1.5
	if _, err := ilbsim.RunSeed(0, bad); err == nil {
		t.Fatal("expected error for invalid policy")
	}
	if _, err := ilbsim.RunAll(bad); err == nil {
		t.Fatal("expected RunAll error for invalid policy")
	}
}

func TestCheckSeedDetectsSafetyAndLearningViolations(t *testing.T) {
	t.Run("psi_safety_violation", func(t *testing.T) {
		bad := ilbsim.DefaultPolicy()
		bad.PSILimits = ilb.PSILimits{}
		res, err := ilbsim.RunSeed(0, bad)
		if err != nil {
			t.Fatalf("RunSeed failed: %v", err)
		}
		if res.Stats.PSIAssigns == 0 {
			t.Fatal("expected PSIAssigns > 0 when PSILimits are zero")
		}
		violations := ilbsim.CheckSeed(res)
		joined := strings.Join(violations, "; ")
		if !strings.Contains(joined, "safety violated") {
			t.Fatalf("expected safety violation, got %v", violations)
		}
	})

	t.Run("disabled_unused_psi_dimension_no_false_positive", func(t *testing.T) {
		pol := ilbsim.DefaultPolicy()
		pol.PSILimits.IOAvg10 = 0 // 0 = disabled; IO PSI stays well below safety envelope
		res, err := ilbsim.RunSeed(0, pol)
		if err != nil {
			t.Fatalf("RunSeed failed: %v", err)
		}
		if res.Stats.PSIAssigns != 0 {
			t.Fatalf("expected PSIAssigns == 0 when only unused IOAvg10 is disabled, got %d", res.Stats.PSIAssigns)
		}
	})

	t.Run("raised_psi_limits_above_injected_spikes_violates_safety_envelope", func(t *testing.T) {
		pol := ilbsim.DefaultPolicy()
		pol.PSILimits = ilb.PSILimits{
			CPUAvg10:    99_000_000,
			MemoryAvg10: 99_000_000,
			IOAvg10:     99_000_000,
		}
		res, err := ilbsim.RunSeed(0, pol)
		if err != nil {
			t.Fatalf("RunSeed failed: %v", err)
		}
		if res.Stats.PSIAssigns == 0 {
			t.Fatal("expected PSIAssigns > 0 when policy raises PSI limits above 95% injected spikes")
		}
		violations := ilbsim.CheckSeed(res)
		joined := strings.Join(violations, "; ")
		if !strings.Contains(joined, "safety violated") {
			t.Fatalf("expected safety violation, got %v", violations)
		}
	})

	t.Run("synthetic_violations", func(t *testing.T) {
		empty := ilbsim.SeedResult{
			Seed: 1,
			Stats: ilbsim.Stats{
				OfflineAssigns: 2,
				PSIAssigns:     3,
				Assigns:        map[string]map[string]int{},
			},
		}
		if empty.Stats.SafetyViolations() != 5 {
			t.Fatalf("SafetyViolations() = %d, want 5", empty.Stats.SafetyViolations())
		}
		if empty.Stats.DegradedRatio() != 0 {
			t.Fatalf("DegradedRatio() = %v, want 0", empty.Stats.DegradedRatio())
		}
		if empty.Stats.RecoveryReentries() != 0 {
			t.Fatalf("RecoveryReentries() = %d, want 0", empty.Stats.RecoveryReentries())
		}
		violations := ilbsim.CheckSuite(ilbsim.SuiteResult{Seeds: []ilbsim.SeedResult{empty}})
		if len(violations) < 8 {
			t.Fatalf("expected comprehensive violations for empty stats, got %d: %v", len(violations), violations)
		}
	})
}

func TestBuildSchedule128Input(t *testing.T) {
	in := ilbsim.BuildSchedule128Input()
	if len(in.Systems) != 128 {
		t.Fatalf("got %d systems, want 128", len(in.Systems))
	}
	sched, err := ilb.NewScheduler(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("NewScheduler failed: %v", err)
	}
	dec, err := sched.Schedule(in)
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	if dec.Chosen.SystemID == "" {
		t.Fatal("expected non-empty chosen system")
	}
}

func BenchmarkRunSeed(b *testing.B) {
	pol := ilbsim.DefaultPolicy()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := ilbsim.RunSeed(0, pol)
		if err != nil {
			b.Fatalf("RunSeed failed: %v", err)
		}
		if res.Digest != ilbsim.GoldenDigests[0] {
			b.Fatalf("unexpected digest: %s", res.Digest)
		}
	}
}

func BenchmarkRunAll(b *testing.B) {
	pol := ilbsim.DefaultPolicy()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		suite, err := ilbsim.RunAll(pol)
		if err != nil {
			b.Fatalf("RunAll failed: %v", err)
		}
		if len(suite.Seeds) != ilbsim.SeedCount {
			b.Fatalf("got %d seeds, want %d", len(suite.Seeds), ilbsim.SeedCount)
		}
	}
}
