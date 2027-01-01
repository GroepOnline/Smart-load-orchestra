package ilb

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

func mustScheduler(t *testing.T) Scheduler {
	t.Helper()
	s, err := NewScheduler(testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func baseInput(sys ...SystemInput) ScheduleInput {
	return ScheduleInput{
		Job:     testJob(),
		Rule:    RuleInput{AllowedIsolation: []string{"container", "vm"}},
		Pool:    PoolInput{ID: "polp_a", Tiers: []PoolTier{{Tier: 1, Placement: "spread"}, {Tier: 2, Placement: "binpack"}}},
		Systems: sys,
		NowMs:   10_000,
	}
}

func TestNewSchedulerValidates(t *testing.T) {
	bad := testPolicy()
	bad.EWMADecay = 1.5
	if _, err := NewScheduler(bad); err == nil {
		t.Fatal("accepted invalid policy")
	}
	if s := mustScheduler(t); s.Policy().EWMADecay != 0.85 {
		t.Fatal("policy not stored")
	}
}

func TestPolicyValidateBranches(t *testing.T) {
	cases := []func(*PolicyConfig){
		func(p *PolicyConfig) { p.PeakDecay = 0 },
		func(p *PolicyConfig) { p.EWMADecay = 0.85; p.PeakDecay = 0.80 },
		func(p *PolicyConfig) { p.UCB1Mu = -1 },
		func(p *PolicyConfig) { p.DiscountGamma = 1 },
		func(p *PolicyConfig) { p.Weights.Latency = -0.1 },
		func(p *PolicyConfig) { p.PSILimits.IOAvg10 = -1 },
		func(p *PolicyConfig) { p.LatencySaturationMs = -1 },
		func(p *PolicyConfig) { p.CostSaturationUnits = -1 },
		func(p *PolicyConfig) { p.FitSaturation = -1 },
		func(p *PolicyConfig) { p.TierHysteresis = -1 },
		func(p *PolicyConfig) { p.TopKPerBudget = -1 },
		func(p *PolicyConfig) { p.MaxBurstStartsPerMinute = -1 },
		func(p *PolicyConfig) { p.MinEstimatedUnits = -1 },
		func(p *PolicyConfig) { p.SourceClassCaps = map[string]int64{"": 1} },
		func(p *PolicyConfig) { p.SourceClassCaps = map[string]int64{"cron": -1} },
	}
	for i, mutate := range cases {
		policy := testPolicy()
		mutate(&policy)
		if err := policy.Validate(); err == nil {
			t.Errorf("case %d: accepted invalid policy", i)
		}
	}
	equal := testPolicy()
	equal.PeakDecay = equal.EWMADecay
	if err := equal.Validate(); err != nil {
		t.Fatalf("equal peak_decay and ewma_decay rejected: %v", err)
	}
}

func TestScheduleHappyPath(t *testing.T) {
	dec, err := mustScheduler(t).Schedule(baseInput(testSystem("sys_a1"), testSystem("sys_a2")))
	if err != nil {
		t.Fatal(err)
	}
	if dec.Chosen.SystemID == "" || dec.Trace.ToSystemID != dec.Chosen.SystemID {
		t.Fatalf("no winner: %+v", dec.Chosen)
	}
	if len(dec.Trace.Candidates) != 2 {
		t.Fatalf("trace candidates = %d", len(dec.Trace.Candidates))
	}
	if dec.Trace.TierEscalation {
		t.Fatal("tier1 choice marked escalated")
	}
	if dec.Trace.JobID != "job_1" || dec.Trace.ScoreMicro != dec.Chosen.ScoreMicro {
		t.Fatalf("trace fields wrong: %+v", dec.Trace)
	}
	if len(dec.Winners) == 0 {
		t.Fatal("empty winners")
	}
}

func TestFilterReasonsRequireExactToolchainCapability(t *testing.T) {
	policy := testPolicy()
	job := testJob()
	job.RequiredToolchains = []ToolchainRequirementInput{{Toolchain: "node", VersionSpec: "22"}}
	now := int64(10_000)

	sys := testSystem("sys_a1")
	sys.PSI.AsOfMs = now
	if reasons := FilterReasons(sys, job, policy, now); !contains(reasons, "toolchain_missing:node:22") {
		t.Fatalf("missing toolchain was not rejected: %v", reasons)
	}

	sys.ToolchainCapabilities = []ToolchainCapabilityInput{{Toolchain: "node", Version: "22.23.2"}}
	if reasons := FilterReasons(sys, job, policy, now); len(reasons) != 0 {
		t.Fatalf("exact satisfying toolchain rejected: %v", reasons)
	}

	sys.ToolchainCapabilities = []ToolchainCapabilityInput{{Toolchain: "node", Version: "24.22.3"}}
	if reasons := FilterReasons(sys, job, policy, now); !contains(reasons, "toolchain_missing:node:22") {
		t.Fatalf("mismatched toolchain was not rejected: %v", reasons)
	}
}

func TestAdmissionRejections(t *testing.T) {
	s := mustScheduler(t)
	cases := []struct {
		name   string
		mutate func(*ScheduleInput)
		want   string
	}{
		{"estimate", func(in *ScheduleInput) { in.Job.EstimatedUnits = 0 }, "estimated_units"},
		{"handoff", func(in *ScheduleInput) { in.Job.HandoffMode = "bogus" }, "handoff_mode"},
		{"resources", func(in *ScheduleInput) { in.Job.Resources.CPUMillis = 0 }, "resources"},
		{"isolation", func(in *ScheduleInput) {
			in.Job.RequiredIsolation = "metal"
			in.Rule.AllowedIsolation = []string{"container"}
		}, "isolation_not_allowed"},
		{"source cap", func(in *ScheduleInput) {
			in.Job.SourceClass = "cron"
			in.Job.SourceInflight = 4
		}, "source_cap_exceeded:cron"},
	}
	for _, tt := range cases {
		in := baseInput(testSystem("sys_a1"))
		tt.mutate(&in)
		_, err := s.Schedule(in)
		var adm *AdmissionError
		if !errors.As(err, &adm) {
			t.Fatalf("%s: err = %v", tt.name, err)
		}
		if !errors.Is(err, ErrAdmission) {
			t.Fatalf("%s: errors.Is failed", tt.name)
		}
		found := false
		for _, r := range adm.Reasons {
			if r == tt.want {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: reasons %v, want %q", tt.name, adm.Reasons, tt.want)
		}
		if adm.Error() == "" {
			t.Errorf("%s: empty message", tt.name)
		}
	}
}

func TestFilterReasonsExhaustive(t *testing.T) {
	policy := testPolicy()
	policy.PSILimits.MaxAgeMs = 5_000
	job := testJob()
	job.RequiredCapabilities = []string{"docker"}
	now := int64(10_000)
	cases := []struct {
		mutate func(*SystemInput)
		want   string
	}{
		{func(s *SystemInput) { s.Status = "paused" }, "system_not_online"},
		{func(s *SystemInput) { s.SupportedIsolation = []string{"vm"} }, "isolation_unsupported"},
		{func(s *SystemInput) { s.HandoffModes = []string{HandoffCD} }, "handoff_unsupported"},
		{func(s *SystemInput) { s.Capabilities = []string{"kvm"} }, "capability_missing:docker"},
		{func(s *SystemInput) { s.Resources.CPUMillis = 500 }, "insufficient_resources"},
		{func(s *SystemInput) { s.InFlight = 4 }, "at_capacity"},
		{func(s *SystemInput) { s.PSI.AsOfMs = 1_000 }, "psi_stale"},
		{func(s *SystemInput) { s.PSI.CPUAvg10 = 90_000_000 }, "psi_cpu"},
		{func(s *SystemInput) { s.PSI.MemoryAvg10 = 95_000_000 }, "psi_memory"},
		{func(s *SystemInput) { s.PSI.IOAvg10 = 99_000_000 }, "psi_io"},
		{func(s *SystemInput) { s.Learn.ErrStreak = 4 }, "error_streak"},
	}
	for _, tt := range cases {
		sys := testSystem("sys_a1")
		tt.mutate(&sys)
		reasons := FilterReasons(sys, job, policy, now)
		found := false
		for _, r := range reasons {
			if r == tt.want {
				found = true
			}
		}
		if !found {
			t.Errorf("reasons %v, want %q", reasons, tt.want)
		}
	}
	// Burst cap: system cap binds when tighter than the policy cap.
	burstJob := job
	burstJob.HandoffMode = HandoffBurst
	burst := testSystem("sys_a1")
	burst.PSI.AsOfMs = now
	burst.BurstStartsRecent = 60
	if reasons := FilterReasons(burst, burstJob, policy, now); len(reasons) == 0 {
		t.Fatal("burst over policy cap was not limited")
	}
	burst.MaxBurstStartsPerMinute = 10
	burst.BurstStartsRecent = 10
	if reasons := FilterReasons(burst, burstJob, policy, now); len(reasons) == 0 {
		t.Fatal("burst over system cap was not limited")
	}
	burst.BurstStartsRecent = 9
	if reasons := FilterReasons(burst, burstJob, policy, now); len(reasons) != 0 {
		t.Fatalf("burst under cap rejected: %v", reasons)
	}
	// Disabled streak check.
	policy.MaxErrorStreak = -1
	streaky := testSystem("sys_a1")
	streaky.PSI.AsOfMs = now
	streaky.Learn.ErrStreak = 99
	if reasons := FilterReasons(streaky, job, policy, now); len(reasons) != 0 {
		t.Fatalf("disabled streak rejected: %v", reasons)
	}
}

func TestDeadSelectorAlarm(t *testing.T) {
	s := mustScheduler(t)
	dead := testSystem("sys_a1")
	dead.Status = "draining"
	busy := testSystem("sys_a2")
	busy.InFlight = 4
	_, err := s.Schedule(baseInput(dead, busy))
	var deadErr *DeadSelectorError
	if !errors.As(err, &deadErr) {
		t.Fatalf("err = %v", err)
	}
	if !errors.Is(err, ErrDeadSelector) {
		t.Fatal("errors.Is failed")
	}
	if deadErr.Reasons["system_not_online"] != 1 || deadErr.Reasons["at_capacity"] != 1 {
		t.Fatalf("reason counts = %v", deadErr.Reasons)
	}
	if !strings.Contains(deadErr.Error(), "polp_a") {
		t.Fatalf("message = %q", deadErr.Error())
	}
	// Empty pool also alarms.
	_, err = s.Schedule(baseInput())
	if !errors.Is(err, ErrDeadSelector) {
		t.Fatalf("empty pool err = %v", err)
	}
	// Wrong pool scoping alarms too.
	in := baseInput(testSystem("sys_a1"))
	in.Pool.ID = "polp_b"
	in.Job.PoolID = "polp_b"
	if _, err := s.Schedule(in); !errors.Is(err, ErrDeadSelector) {
		t.Fatalf("foreign pool err = %v", err)
	}
}

func TestTierCascadeEscalates(t *testing.T) {
	s := mustScheduler(t)
	tier2 := testSystem("sys_b1")
	tier2.Tier = 2
	dec, err := s.Schedule(baseInput(tier2))
	if err != nil {
		t.Fatal(err)
	}
	if dec.Chosen.SystemID != "sys_b1" || !dec.Trace.TierEscalation {
		t.Fatalf("escalation failed: %+v", dec.Trace)
	}
}

func TestTierCascadePrefersLower(t *testing.T) {
	s := mustScheduler(t)
	strong2 := testSystem("sys_b1")
	strong2.Tier = 2
	weak1 := testSystem("sys_a9")
	// Give tier2 a warm positive history and tier1 a cold (still optimistic) state.
	strong2.Learn = LearnState{AssignmentsMicro: 9 * microScale, LatencyMicro: 30 * microScale, LatencyPeakMicro: 30 * microScale, LastOutcomeMs: 9_000}
	dec, err := s.Schedule(baseInput(strong2, weak1))
	if err != nil {
		t.Fatal(err)
	}
	if dec.Chosen.Tier != 1 {
		t.Fatalf("chose tier %d over non-empty tier 1", dec.Chosen.Tier)
	}
}

func TestHysteresisPenalizesEscalatedScore(t *testing.T) {
	policy := testPolicy()
	s := mustScheduler(t)
	tier2 := testSystem("sys_b1")
	tier2.Tier = 2
	withPenalty, err := s.Schedule(baseInput(tier2))
	if err != nil {
		t.Fatal(err)
	}
	policy.TierHysteresis = 0
	free, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}
	withoutPenalty, err := free.Schedule(baseInput(tier2))
	if err != nil {
		t.Fatal(err)
	}
	if withPenalty.Chosen.ScoreMicro >= withoutPenalty.Chosen.ScoreMicro {
		t.Fatalf("hysteresis did not penalize: %d >= %d",
			withPenalty.Chosen.ScoreMicro, withoutPenalty.Chosen.ScoreMicro)
	}
	if withPenalty.Chosen.Subscores.TierPenalty != 50_000 {
		t.Fatalf("tier penalty = %d", withPenalty.Chosen.Subscores.TierPenalty)
	}
}

func TestTopKPerBudgetRef(t *testing.T) {
	ranked := []ScoredCandidate{
		{SystemID: "s1", BudgetRef: "bud_a", ScoreMicro: 5},
		{SystemID: "s2", BudgetRef: "bud_a", ScoreMicro: 4},
		{SystemID: "s3", BudgetRef: "bud_a", ScoreMicro: 3},
		{SystemID: "s4", BudgetRef: "bud_b", ScoreMicro: 2},
		{SystemID: "s5", BudgetRef: "bud_b", ScoreMicro: 1},
	}
	got := TopKPerBudgetRef(ranked, 1)
	if len(got) != 2 || got[0].SystemID != "s1" || got[1].SystemID != "s4" {
		t.Fatalf("top-1 per budget = %+v", got)
	}
	if got := TopKPerBudgetRef(ranked, 0); len(got) != 5 {
		t.Fatalf("unbounded = %d", len(got))
	}
	if got := TopKPerBudgetRef(ranked, 99); len(got) != 5 {
		t.Fatalf("k>n = %d", len(got))
	}
}

func TestScheduleTopKPerBudget(t *testing.T) {
	policy := testPolicy()
	policy.TopKPerBudget = 1
	s, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}
	a := testSystem("sys_a1")
	b := testSystem("sys_a2")
	b.BudgetRef = "bud_y"
	c := testSystem("sys_a3")
	dec, err := s.Schedule(baseInput(a, b, c))
	if err != nil {
		t.Fatal(err)
	}
	if len(dec.Winners) != 2 {
		t.Fatalf("winners = %+v", dec.Winners)
	}
	refs := map[string]bool{}
	for _, winner := range dec.Winners {
		if refs[winner.BudgetRef] {
			t.Fatal("duplicate budget ref in winners")
		}
		refs[winner.BudgetRef] = true
	}
}

func TestRuleOverrides(t *testing.T) {
	s := mustScheduler(t)
	// PSI override: a system just under the default CPU limit gets rejected
	// by a tighter rule-level limit.
	hot := testSystem("sys_a1")
	hot.PSI.CPUAvg10 = 70_000_000
	in := baseInput(hot)
	in.Rule.PSIOverrides = &PSILimits{CPUAvg10: 50_000_000}
	if _, err := s.Schedule(in); !errors.Is(err, ErrDeadSelector) {
		t.Fatalf("psi override err = %v", err)
	}
	// Weight override: a cold system wins when health is the only weight.
	stale := testSystem("sys_b1")
	stale.Learn.ErrStreak = 2
	warm := testSystem("sys_a9")
	in = baseInput(stale, warm)
	in.Rule.WeightOverrides = &Weights{Health: 1}
	dec, err := s.Schedule(in)
	if err != nil {
		t.Fatal(err)
	}
	if dec.Chosen.SystemID != "sys_a9" {
		t.Fatalf("weight override chose %s", dec.Chosen.SystemID)
	}
}

func TestLearnStateUpdates(t *testing.T) {
	st := LearnState{}
	st = UpdateOnAssign(st)
	if st.AssignmentsMicro != microScale {
		t.Fatalf("assign = %d", st.AssignmentsMicro)
	}
	st = UpdateOnOutcome(st, 100, 500_000, false, Quantize(0.85), Quantize(0.95), 1_000)
	if st.LatencyMicro != 100*microScale || st.LatencyPeakMicro != 100*microScale {
		t.Fatalf("cold outcome = %+v", st)
	}
	if st.LastOutcomeMs != 1_000 || st.ErrStreak != 0 {
		t.Fatalf("cold meta = %+v", st)
	}
	st = UpdateOnOutcome(st, 300, 700_000, true, Quantize(0.85), Quantize(0.95), 2_000)
	if st.LatencyPeakMicro != 300*microScale {
		t.Fatalf("peak attack = %d", st.LatencyPeakMicro)
	}
	if st.ErrStreak != 1 {
		t.Fatalf("streak = %d", st.ErrStreak)
	}
	st = UpdateOnOutcome(st, 50, 100_000, false, Quantize(0.85), Quantize(0.95), 3_000)
	if st.ErrStreak != 0 {
		t.Fatalf("streak reset = %d", st.ErrStreak)
	}
	if st.LatencyPeakMicro >= 300*microScale {
		t.Fatal("peak did not decay")
	}
}

func TestFilterReasonsRequireRustComponentCapabilities(t *testing.T) {
	policy := testPolicy()
	job := testJob()
	job.RequiredToolchains = []ToolchainRequirementInput{{Toolchain: "rust", VersionSpec: "1.98.0", Components: []string{"clippy", "rustfmt"}}}
	now := int64(10_000)
	sys := testSystem("sys_rust")
	sys.PSI.AsOfMs = now
	sys.ToolchainCapabilities = []ToolchainCapabilityInput{{Toolchain: "rust", Version: "1.98.0", Components: []string{"clippy"}}}
	if reasons := FilterReasons(sys, job, policy, now); !contains(reasons, "toolchain_missing:rust:1.98.0") {
		t.Fatalf("missing rustfmt component was not rejected: %v", reasons)
	}
	sys.ToolchainCapabilities[0].Components = []string{"clippy", "rustfmt"}
	if reasons := FilterReasons(sys, job, policy, now); len(reasons) != 0 {
		t.Fatalf("exact rust component capabilities rejected: %v", reasons)
	}
}

func TestSystemSatisfiesToolchainComponentPaths(t *testing.T) {
	policy := testPolicy()
	now := int64(10_000)

	// Large capability list (>16) + large requirement list (>4) exercises the map lookup path.
	largeCap := make([]string, 20)
	for i := range largeCap {
		largeCap[i] = "comp_" + string(rune('a'+i))
	}
	reqPresent := []string{"comp_a", "comp_e", "comp_j", "comp_o", "comp_t"}
	reqMissing := []string{"comp_a", "comp_e", "comp_j", "comp_o", "comp_missing"}

	sys := testSystem("sys_tc")
	sys.PSI.AsOfMs = now
	sys.ToolchainCapabilities = []ToolchainCapabilityInput{
		{Toolchain: "rust", Version: "1.98.0", Components: []string{"comp_a"}},
		{Toolchain: "rust", Version: "1.98.0", Components: largeCap},
	}

	job := testJob()
	job.RequiredToolchains = []ToolchainRequirementInput{{Toolchain: "rust", VersionSpec: "1.98.0", Components: reqPresent}}
	if reasons := FilterReasons(sys, job, policy, now); len(reasons) != 0 {
		t.Fatalf("large component set unexpectedly rejected: %v", reasons)
	}

	job.RequiredToolchains = []ToolchainRequirementInput{{Toolchain: "rust", VersionSpec: "1.98.0", Components: reqMissing}}
	if reasons := FilterReasons(sys, job, policy, now); !contains(reasons, "toolchain_missing:rust:1.98.0") {
		t.Fatalf("missing component in large set was not rejected: %v", reasons)
	}
}

func TestTopKPerBudgetRefEdgeCases(t *testing.T) {
	if got := TopKPerBudgetRef(nil, 2); got == nil || len(got) != 0 {
		t.Fatalf("empty input = %#v, want empty non-nil slice", got)
	}
	// >16 distinct budget_ref groups exercises the budgetCounter overflow map path.
	const groups = 20
	ranked := make([]ScoredCandidate, 0, groups*2)
	for i := range groups {
		ref := "bud_" + string(rune('a'+i))
		ranked = append(ranked,
			ScoredCandidate{SystemID: ref + "_1", BudgetRef: ref, ScoreMicro: int64(1000 - i*2)},
			ScoredCandidate{SystemID: ref + "_2", BudgetRef: ref, ScoreMicro: int64(999 - i*2)},
		)
	}
	got := TopKPerBudgetRef(ranked, 1)
	if len(got) != groups {
		t.Fatalf("overflow top-1 count = %d, want %d", len(got), groups)
	}
	for i, c := range got {
		wantID := "bud_" + string(rune('a'+i)) + "_1"
		if c.SystemID != wantID {
			t.Fatalf("got[%d].SystemID = %s, want %s", i, c.SystemID, wantID)
		}
	}
}

func TestScheduleOptimizedEquivalence(t *testing.T) {
	// Zero-value Scheduler must still validate and reject invalid policy.
	var uninit Scheduler
	if _, err := uninit.Schedule(baseInput(testSystem("sys_a1"))); !errors.Is(err, ErrAdmission) {
		t.Fatalf("zero-value scheduler err = %v, want ErrAdmission", err)
	}

	// Invalid rule override must fail admission.
	s := mustScheduler(t)
	badOverride := baseInput(testSystem("sys_a1"))
	negHyst := -1.0
	badOverride.Rule.TierHysteresis = &negHyst
	if _, err := s.Schedule(badOverride); !errors.Is(err, ErrAdmission) {
		t.Fatalf("invalid rule override err = %v, want ErrAdmission", err)
	}

	// Extreme weights exercise prepareScorePolicy rescaling without overflow.
	extremePolicy := testPolicy()
	extremePolicy.Weights = Weights{
		Fit:      math.MaxFloat64 / 2,
		Load:     math.MaxFloat64 / 2,
		Pressure: math.MaxFloat64 / 2,
		Latency:  math.MaxFloat64 / 2,
		Health:   math.MaxFloat64 / 2,
		Cost:     math.MaxFloat64 / 2,
	}
	extremeSched, err := NewScheduler(extremePolicy)
	if err != nil {
		t.Fatal(err)
	}
	if dec, err := extremeSched.Schedule(baseInput(testSystem("sys_a1"))); err != nil || dec.Chosen.ScoreMicro <= 0 {
		t.Fatalf("extreme weights schedule = %+v, err = %v", dec.Chosen, err)
	}

	// Unsorted multi-tier, mixed-pool, and >16 budget groups in Schedule.
	policy := testPolicy()
	policy.TopKPerBudget = 1
	sched, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}
	systems := make([]SystemInput, 0, 42)
	foreign := testSystem("sys_foreign")
	foreign.PoolID = "polp_other"
	systems = append(systems, foreign)
	for i := range 20 {
		tier2 := testSystem("sys_t2_" + string(rune('a'+i)))
		tier2.Tier = 2
		tier2.BudgetRef = "bud_" + string(rune('a'+i))
		tier1 := testSystem("sys_t1_" + string(rune('a'+i)))
		tier1.Tier = 1
		tier1.BudgetRef = "bud_" + string(rune('a'+i))
		tier1Dup := testSystem("sys_t1_dup_" + string(rune('a'+i)))
		tier1Dup.Tier = 1
		tier1Dup.BudgetRef = "bud_" + string(rune('a'+i))
		systems = append(systems, tier2, tier1, tier1Dup)
	}
	dec, err := sched.Schedule(baseInput(systems...))
	if err != nil {
		t.Fatal(err)
	}
	if dec.Chosen.Tier != 1 || dec.Trace.TierEscalation {
		t.Fatalf("unexpected tier choice: %+v", dec.Chosen)
	}
	if len(dec.Trace.Candidates) != 60 {
		t.Fatalf("trace candidates = %d, want 60", len(dec.Trace.Candidates))
	}
	if len(dec.Winners) != 20 {
		t.Fatalf("winners = %d, want 20", len(dec.Winners))
	}
}

func TestSelectBudgetedWinnersContinuesPastFullBudgetRef(t *testing.T) {
	evaluated := []ScoredCandidate{
		{SystemID: "sys_a1", Tier: 1, BudgetRef: "bud_a", ScoreMicro: 900_000},
		{SystemID: "sys_a2", Tier: 1, BudgetRef: "bud_a", ScoreMicro: 850_000},
		{SystemID: "sys_b1", Tier: 1, BudgetRef: "bud_b", ScoreMicro: 800_000},
		{SystemID: "sys_c1", Tier: 1, BudgetRef: "bud_c", ScoreMicro: 750_000},
	}
	chosen, winners := selectBudgetedWinners(evaluated, 1, 3, 1)
	if chosen.SystemID != "sys_a1" {
		t.Fatalf("chosen = %q, want sys_a1", chosen.SystemID)
	}
	if len(winners) != 3 {
		t.Fatalf("winners = %d (%+v), want 3", len(winners), winners)
	}
	want := []string{"sys_a1", "sys_b1", "sys_c1"}
	for i, id := range want {
		if winners[i].SystemID != id {
			t.Fatalf("winners[%d] = %q, want %q", i, winners[i].SystemID, id)
		}
	}
}

func TestSortEvaluatedEquivalenceAndHeapFallback(t *testing.T) {
	refCompare := func(a, b ScoredCandidate) int {
		if c := cmp.Compare(b.ScoreMicro, a.ScoreMicro); c != 0 {
			return c
		}
		if c := cmp.Compare(a.SystemID, b.SystemID); c != 0 {
			return c
		}
		return cmp.Compare(a.Tier, b.Tier)
	}

	// Empty and single-element slices.
	sortEvaluated(nil)
	single := []ScoredCandidate{{SystemID: "sys_0", ScoreMicro: 100, Tier: 1}}
	sortEvaluated(single)
	if single[0].SystemID != "sys_0" {
		t.Fatalf("single element mutated: %+v", single)
	}

	// Score ties broken by SystemID, then Tier, plus rejected candidates,
	// both within stackRankLimit (<=128) and above stackRankLimit (200).
	// Using unique (SystemID, Tier) pairs makes the total order strict.
	for _, n := range []int{2, 17, 128, 200} {
		input := make([]ScoredCandidate, n)
		for i := range n {
			score := int64((i * 37) % 11 * 100_000)
			var reasons []string
			if i%9 == 0 {
				score = rejectedScoreMicro
				reasons = []string{"psi_cpu"}
			}
			input[i] = ScoredCandidate{
				SystemID:         fmt.Sprintf("sys_%03d", (i*7)%max(1, min(n, 16))),
				BudgetRef:        fmt.Sprintf("bud_%d", i%5),
				Tier:             1 + (n - i),
				ScoreMicro:       score,
				Subscores:        Subscores{Fit: int64(i), Base: score},
				RejectionReasons: reasons,
			}
		}
		got := slices.Clone(input)
		want := slices.Clone(input)
		sortEvaluated(got)
		slices.SortFunc(want, refCompare)
		for i := range want {
			if got[i].SystemID != want[i].SystemID ||
				got[i].Tier != want[i].Tier ||
				got[i].ScoreMicro != want[i].ScoreMicro ||
				got[i].Subscores != want[i].Subscores ||
				got[i].BudgetRef != want[i].BudgetRef ||
				!slices.Equal(got[i].RejectionReasons, want[i].RejectionReasons) {
				t.Fatalf("n=%d mismatch at index %d: got %+v, want %+v", n, i, got[i], want[i])
			}
		}
	}
}
