package ilb

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func TestDeadSelectorTransientSaturationClassification(t *testing.T) {
	sched, err := NewScheduler(PolicyConfig{
		EWMADecay:     0.2,
		PeakDecay:     0.5,
		DiscountGamma: 0.9,
		Weights:       Weights{Fit: 1, Load: 1, Health: 1},
		PSILimits:     PSILimits{CPUAvg10: 50_000_000},
		FitSaturation: 2,
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	baseJob := JobInput{
		ID:                "job_01J0000000000000000000001",
		PoolID:            "polp_01J0000000000000000000001",
		TenantID:          "tenant-a",
		Priority:          50,
		HandoffMode:       HandoffJITEphemeral,
		RequiredIsolation: "container",
		Resources:         Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		EstimatedUnits:    10,
	}
	pool := PoolInput{ID: baseJob.PoolID, Tiers: []PoolTier{{Tier: 0, Placement: PlacementSpread}}}

	t.Run("empty pool is permanent", func(t *testing.T) {
		_, err := sched.Schedule(ScheduleInput{Job: baseJob, Pool: pool, Systems: nil, NowMs: 1000})
		var dse *DeadSelectorError
		if !errors.As(err, &dse) || dse.TransientSaturation {
			t.Fatalf("got err=%v, want DeadSelectorError with TransientSaturation=false", err)
		}
	})

	t.Run("at_capacity system is transient", func(t *testing.T) {
		sys := SystemInput{
			ID:                 "sys_01J0000000000000000000001",
			PoolID:             baseJob.PoolID,
			Status:             StatusOnline,
			Resources:          Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
			MaxConcurrency:     2,
			InFlight:           2,
			SupportedIsolation: []string{"container"},
			HandoffModes:       []string{HandoffJITEphemeral},
		}
		_, err := sched.Schedule(ScheduleInput{Job: baseJob, Pool: pool, Systems: []SystemInput{sys}, NowMs: 1000})
		var dse *DeadSelectorError
		if !errors.As(err, &dse) || !dse.TransientSaturation {
			t.Fatalf("got err=%v, want DeadSelectorError with TransientSaturation=true", err)
		}
	})

	t.Run("psi overloaded system is transient", func(t *testing.T) {
		sys := SystemInput{
			ID:                 "sys_01J0000000000000000000001",
			PoolID:             baseJob.PoolID,
			Status:             StatusOnline,
			Resources:          Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
			MaxConcurrency:     2,
			InFlight:           0,
			PSI:                PSI{CPUAvg10: 80_000_000, AsOfMs: 900},
			SupportedIsolation: []string{"container"},
			HandoffModes:       []string{HandoffJITEphemeral},
		}
		_, err := sched.Schedule(ScheduleInput{Job: baseJob, Pool: pool, Systems: []SystemInput{sys}, NowMs: 1000})
		var dse *DeadSelectorError
		if !errors.As(err, &dse) || !dse.TransientSaturation {
			t.Fatalf("got err=%v, want DeadSelectorError with TransientSaturation=true", err)
		}
	})

	t.Run("unsupported isolation even when at capacity is permanent", func(t *testing.T) {
		sys := SystemInput{
			ID:                 "sys_01J0000000000000000000001",
			PoolID:             baseJob.PoolID,
			Status:             StatusOnline,
			Resources:          Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
			MaxConcurrency:     2,
			InFlight:           2,
			SupportedIsolation: []string{"microvm"},
			HandoffModes:       []string{HandoffJITEphemeral},
		}
		_, err := sched.Schedule(ScheduleInput{Job: baseJob, Pool: pool, Systems: []SystemInput{sys}, NowMs: 1000})
		var dse *DeadSelectorError
		if !errors.As(err, &dse) || dse.TransientSaturation {
			t.Fatalf("got err=%v, want DeadSelectorError with TransientSaturation=false", err)
		}
	})
}

func TestOrderBacklogCandidatesFairShareAndAging(t *testing.T) {
	cfg := BacklogOrderConfig{AgeStepMs: 10_000, MaxAgeBoost: 50}
	nowMs := int64(200_000)

	cands := []BacklogCandidate{
		{JobID: "job_noisy", TenantID: "tenant-a", Priority: 10, EnqueuedAtMs: 190_000, TenantInFlight: 4},
		{JobID: "job_quiet", TenantID: "tenant-b", Priority: 10, EnqueuedAtMs: 195_000, TenantInFlight: 0},
		{JobID: "job_urgent", TenantID: "tenant-a", Priority: 100, EnqueuedAtMs: 199_000, TenantInFlight: 4},
		{JobID: "job_aged", TenantID: "tenant-c", Priority: 1, EnqueuedAtMs: 0, TenantInFlight: 0},
		{JobID: "job_aged_real", TenantID: "tenant-c", Priority: 1, EnqueuedAtMs: 1, TenantInFlight: 0},
	}
	ranked := OrderBacklogCandidates(cands, cfg, nowMs)
	if len(ranked) != len(cands) {
		t.Fatalf("len=%d, want %d", len(ranked), len(cands))
	}
	// Aged job (prio 1 + 50 boost = 51, inFlight 0 -> score 52_000_000) beats
	// urgent job of noisy tenant (prio 100, inFlight 4 -> score 101_000_000/5 = 20_200_000)
	// and quiet tenant (prio 10, inFlight 0 -> score 11_000_000) beats noisy tenant (prio 10, inFlight 4 -> 2_200_000).
	if ranked[0].JobID != "job_aged_real" {
		t.Fatalf("rank 0 = %+v, want job_aged_real", ranked[0])
	}
	if ranked[1].JobID != "job_urgent" {
		t.Fatalf("rank 1 = %+v, want job_urgent", ranked[1])
	}
	if ranked[2].JobID != "job_quiet" {
		t.Fatalf("rank 2 = %+v, want job_quiet", ranked[2])
	}

	// FrontOfTier breaks ties ahead of earlier non-preempted jobs at the same effective priority & share.
	tied := []BacklogCandidate{
		{JobID: "job_normal", TenantID: "tenant-a", Priority: 10, EnqueuedAtMs: 100_000, TenantInFlight: 0, FrontOfTier: false},
		{JobID: "job_victim", TenantID: "tenant-a", Priority: 10, EnqueuedAtMs: 150_000, TenantInFlight: 0, FrontOfTier: true},
	}
	rankedTied := OrderBacklogCandidates(tied, BacklogOrderConfig{}, nowMs)
	if rankedTied[0].JobID != "job_victim" {
		t.Fatalf("front-of-tier victim should rank first, got %+v", rankedTied)
	}
}

func TestSelectPreemptionVictimGuardrails(t *testing.T) {
	incoming := JobInput{ID: "job_high", Priority: 100, TenantID: "tenant-a"}
	nowMs := int64(50_000)

	attempts := []ActiveAttemptCandidate{
		{AttemptID: "att_cd", JobID: "job_cd", SystemID: "sys_1", Priority: 1, HandoffMode: HandoffCD, StartedAtMs: 10_000},
		{AttemptID: "att_same", JobID: "job_same", SystemID: "sys_1", Priority: 100, HandoffMode: HandoffJITEphemeral, StartedAtMs: 10_000},
		{AttemptID: "att_capped", JobID: "job_capped", SystemID: "sys_1", Priority: 1, HandoffMode: HandoffJITEphemeral, StartedAtMs: 10_000, PreemptionCount: 3},
		{AttemptID: "att_grace", JobID: "job_grace", SystemID: "sys_1", Priority: 1, HandoffMode: HandoffJITEphemeral, StartedAtMs: 48_000},
		{AttemptID: "att_cancelling", JobID: "job_cancelling", SystemID: "sys_1", Priority: 1, HandoffMode: HandoffJITEphemeral, StartedAtMs: 10_000, AlreadyCancelling: true},
		{AttemptID: "att_older_low", JobID: "job_low1", SystemID: "sys_1", Priority: 10, HandoffMode: HandoffJITEphemeral, StartedAtMs: 10_000},
		{AttemptID: "att_younger_low", JobID: "job_low2", SystemID: "sys_1", Priority: 10, HandoffMode: HandoffJITEphemeral, StartedAtMs: 30_000},
		{AttemptID: "att_lowest", JobID: "job_lowest", SystemID: "sys_2", Priority: 5, HandoffMode: HandoffJITEphemeral, StartedAtMs: 20_000},
	}

	// Rule.Preemption=false never preempts.
	if _, ok := SelectPreemptionVictim(PreemptionInput{
		Incoming: incoming, Rule: RuleInput{Preemption: false}, ActiveAttempts: attempts, NowMs: nowMs,
	}); ok {
		t.Fatal("expected no victim when Rule.Preemption=false")
	}

	// Nil or empty EligibleSystemIDs fails closed and never selects a victim.
	if victim, ok := SelectPreemptionVictim(PreemptionInput{
		Incoming:             incoming,
		Rule:                 RuleInput{Preemption: true},
		ActiveAttempts:       attempts,
		MaxPreemptionsPerJob: 3,
		MinRuntimeGraceMs:    5_000,
		NowMs:                nowMs,
	}); ok {
		t.Fatalf("expected fail-closed no victim when EligibleSystemIDs is nil, got %+v", victim)
	}
	if victim, ok := SelectPreemptionVictim(PreemptionInput{
		Incoming:             incoming,
		Rule:                 RuleInput{Preemption: true},
		ActiveAttempts:       attempts,
		EligibleSystemIDs:    map[string]bool{},
		MaxPreemptionsPerJob: 3,
		MinRuntimeGraceMs:    5_000,
		NowMs:                nowMs,
	}); ok {
		t.Fatalf("expected fail-closed no victim when EligibleSystemIDs is empty, got %+v", victim)
	}

	// Picks strictly lowest priority eligible attempt across eligible systems.
	victim, ok := SelectPreemptionVictim(PreemptionInput{
		Incoming:             incoming,
		Rule:                 RuleInput{Preemption: true},
		ActiveAttempts:       attempts,
		EligibleSystemIDs:    map[string]bool{"sys_1": true, "sys_2": true},
		MaxPreemptionsPerJob: 3,
		MinRuntimeGraceMs:    5_000,
		NowMs:                nowMs,
	})
	if !ok || victim.AttemptID != "att_lowest" {
		t.Fatalf("got victim=%+v ok=%v, want att_lowest", victim, ok)
	}

	// Restricting EligibleSystemIDs to sys_1 picks youngest among priority 10 (att_younger_low).
	victim, ok = SelectPreemptionVictim(PreemptionInput{
		Incoming:             incoming,
		Rule:                 RuleInput{Preemption: true},
		ActiveAttempts:       attempts,
		EligibleSystemIDs:    map[string]bool{"sys_1": true},
		MaxPreemptionsPerJob: 3,
		MinRuntimeGraceMs:    5_000,
		NowMs:                nowMs,
	})
	if !ok || victim.AttemptID != "att_younger_low" {
		t.Fatalf("got victim=%+v ok=%v, want att_younger_low", victim, ok)
	}
}

func TestEligiblePreemptionSystemIDsStaticFit(t *testing.T) {
	job := JobInput{
		ID:                   "job_high",
		PoolID:               "polp_mixed",
		Priority:             100,
		HandoffMode:          HandoffJITEphemeral,
		RequiredIsolation:    "container",
		RequiredCapabilities: []string{"gpu"},
		RequiredToolchains: []ToolchainRequirementInput{
			{Toolchain: "go", VersionSpec: "1.24"},
		},
		Resources: Resources{CPUMillis: 2000, MemoryBytes: 4 << 30, DiskBytes: 10 << 30},
	}
	baseSys := SystemInput{
		PoolID:             "polp_mixed",
		Status:             StatusOnline,
		MaxConcurrency:     2,
		InFlight:           2, // Saturated at_capacity must still be eligible for preemption.
		SupportedIsolation: []string{"container"},
		HandoffModes:       []string{HandoffJITEphemeral},
		Capabilities:       []string{"gpu", "kvm"},
		ToolchainCapabilities: []ToolchainCapabilityInput{
			{Toolchain: "go", Version: "1.24.1"},
		},
		Resources: Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30},
	}

	compatibleSaturated := baseSys
	compatibleSaturated.ID = "sys_compat_full"

	offline := baseSys
	offline.ID = "sys_offline"
	offline.Status = "offline"

	wrongIso := baseSys
	wrongIso.ID = "sys_wrong_iso"
	wrongIso.SupportedIsolation = []string{"microvm"}

	wrongHandoff := baseSys
	wrongHandoff.ID = "sys_wrong_handoff"
	wrongHandoff.HandoffModes = []string{HandoffBurst}

	missingCap := baseSys
	missingCap.ID = "sys_no_gpu"
	missingCap.Capabilities = []string{"kvm"}

	missingToolchain := baseSys
	missingToolchain.ID = "sys_old_go"
	missingToolchain.ToolchainCapabilities = []ToolchainCapabilityInput{{Toolchain: "go", Version: "1.22.0"}}

	smallResources := baseSys
	smallResources.ID = "sys_small"
	smallResources.Resources = Resources{CPUMillis: 1000, MemoryBytes: 8 << 30, DiskBytes: 20 << 30}

	otherPool := baseSys
	otherPool.ID = "sys_other_pool"
	otherPool.PoolID = "polp_other"

	eligible := EligiblePreemptionSystemIDs(job, []SystemInput{
		compatibleSaturated,
		offline,
		wrongIso,
		wrongHandoff,
		missingCap,
		missingToolchain,
		smallResources,
		otherPool,
	})
	if len(eligible) != 1 || !eligible["sys_compat_full"] {
		t.Fatalf("EligiblePreemptionSystemIDs = %v, want only sys_compat_full", eligible)
	}
}

func referenceOrderBacklogCandidates(candidates []BacklogCandidate, cfg BacklogOrderConfig, nowMs int64) []RankedBacklogCandidate {
	if len(candidates) == 0 {
		return nil
	}
	ranked := make([]RankedBacklogCandidate, len(candidates))
	for i, c := range candidates {
		eff, waitMs := EffectivePriority(c.Priority, c.EnqueuedAtMs, nowMs, cfg)
		ranked[i] = RankedBacklogCandidate{
			BacklogCandidate:  c,
			WaitMs:            waitMs,
			EffectivePriority: eff,
			FairShareScore:    fairShareScoreMicro(eff, max(int64(0), c.TenantInFlight)),
		}
	}
	slices.SortStableFunc(ranked, func(a, b RankedBacklogCandidate) int {
		if c := cmp.Compare(b.FairShareScore, a.FairShareScore); c != 0 {
			return c
		}
		if c := cmp.Compare(b.EffectivePriority, a.EffectivePriority); c != 0 {
			return c
		}
		if a.FrontOfTier != b.FrontOfTier {
			if a.FrontOfTier {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(a.TenantInFlight, b.TenantInFlight); c != 0 {
			return c
		}
		if c := cmp.Compare(a.EnqueuedAtMs, b.EnqueuedAtMs); c != 0 {
			return c
		}
		return cmp.Compare(a.JobID, b.JobID)
	})
	for i := range ranked {
		ranked[i].Rank = i + 1
	}
	return ranked
}

func TestOrderBacklogCandidatesMatchesReference(t *testing.T) {
	cfg := BacklogOrderConfig{AgeStepMs: 30_000, MaxAgeBoost: 100}
	nowMs := int64(250_000)

	for _, n := range []int{0, 1, 2, 16, 64, 256, 320} {
		cands := make([]BacklogCandidate, n)
		for i := range n {
			prio := int64(((i * 19) % 40) - 5) // includes negative priorities and ties
			jobID := fmt.Sprintf("job_%04d", i%max(1, n-3))
			cands[i] = BacklogCandidate{
				JobID:          jobID,
				TenantID:       fmt.Sprintf("tenant_%02d", i%9),
				Priority:       prio,
				EnqueuedAtMs:   int64(100_000 + (i%17)*5_000),
				TenantInFlight: int64((i % 6) - 1),
				FrontOfTier:    i%5 == 0,
			}
		}
		got := OrderBacklogCandidates(cands, cfg, nowMs)
		want := referenceOrderBacklogCandidates(cands, cfg, nowMs)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("n=%d: OrderBacklogCandidates diverged from reference", n)
		}
	}

	// Explicitly exercise heapSortBacklogKeys fallback (maxDepth=0).
	cands := buildBenchBacklogCandidates(40)
	ranked := OrderBacklogCandidates(cands, cfg, nowMs)
	keys := make([]backlogRankKey, len(ranked))
	for i := range ranked {
		keys[i] = backlogRankKey{score: ranked[i].FairShareScore, index: len(ranked) - 1 - i}
	}
	introSortBacklogKeys(keys, ranked, 0)
	for i := 1; i < len(keys); i++ {
		if backlogRankKeyLess(keys[i], keys[i-1], ranked) {
			t.Fatalf("heapSortBacklogKeys out of order at %d", i)
		}
	}
}

func TestSelectPreemptionVictimMatchesReference(t *testing.T) {
	in := buildBenchPreemptionInput(500)
	// Add duplicate-priority and tie-break entries at the end to verify stability.
	in.ActiveAttempts = append(in.ActiveAttempts,
		ActiveAttemptCandidate{AttemptID: "att_tie_a", JobID: "job_tie_a", SystemID: "sys_001", Priority: 1, HandoffMode: HandoffJITEphemeral, StartedAtMs: 25_000, PreemptionCount: 0},
		ActiveAttemptCandidate{AttemptID: "att_tie_a", JobID: "job_tie_b", SystemID: "sys_002", Priority: 1, HandoffMode: HandoffJITEphemeral, StartedAtMs: 25_000, PreemptionCount: 0},
	)
	got, ok := SelectPreemptionVictim(in)
	if !ok {
		t.Fatal("expected preemption victim")
	}
	if got.AttemptID != "att_tie_a" || got.JobID != "job_tie_a" {
		t.Fatalf("got %+v, want stable first tie job_tie_a", got)
	}

	// Isolation not allowed by rule returns false.
	blocked := in
	blocked.Rule.AllowedIsolation = []string{"microvm"}
	if _, ok := SelectPreemptionVictim(blocked); ok {
		t.Fatal("expected no victim when incoming isolation is not allowed by rule")
	}
}

func TestEligiblePreemptionSystemIDsMatchesStaticFitReasons(t *testing.T) {
	job, systems := buildBenchPreemptionSystems(128)
	got := EligiblePreemptionSystemIDs(job, systems)
	var prep preparedJobFilter
	prep.init(&job)
	var slab reasonSlab
	for i := range systems {
		sys := &systems[i]
		slab.buf = slab.buf[:0]
		appendStaticFitReasonsWithPrep(&slab, sys, &job, &prep)
		wantEligible := sys.ID != "" && (job.PoolID == "" || sys.PoolID == job.PoolID) && len(slab.buf) == 0
		if got[sys.ID] != wantEligible {
			t.Fatalf("system %s: got eligible=%v, want %v (reasons=%v)", sys.ID, got[sys.ID], wantEligible, slab.buf)
		}
	}
	if empty := EligiblePreemptionSystemIDs(job, nil); len(empty) != 0 {
		t.Fatalf("nil systems: got %v, want empty map", empty)
	}
	if none := EligiblePreemptionSystemIDs(job, []SystemInput{{ID: "sys_off", PoolID: job.PoolID, Status: "offline"}}); len(none) != 0 {
		t.Fatalf("no eligible systems: got %v, want empty map", none)
	}
}
