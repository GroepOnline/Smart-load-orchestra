package ilb

import (
	"fmt"
	"slices"
	"testing"
)

func TestReasonSlabNonAliasing(t *testing.T) {
	policy := testPolicy()
	policy.PSILimits.MaxAgeMs = 30_000
	scheduler, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}

	eligible := testSystem("sys_ok")
	eligible.PSI.AsOfMs = 99_000
	eligible.Capabilities = []string{"gpu", "kvm"}
	eligible.ToolchainCapabilities = []ToolchainCapabilityInput{
		{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo"}},
	}

	rejA := testSystem("sys_rej_a")
	rejA.PSI.AsOfMs = 10_000 // stale
	rejA.Capabilities = nil  // missing gpu, kvm
	rejA.ToolchainCapabilities = nil

	rejB := testSystem("sys_rej_b")
	rejB.Status = "draining"
	rejB.PSI.AsOfMs = 99_000
	rejB.PSI.CPUAvg10 = 95_000_000
	rejB.Capabilities = []string{"gpu"} // missing kvm
	rejB.ToolchainCapabilities = nil

	in := baseInput(rejA, rejB, eligible)
	in.NowMs = 100_000
	in.Job.RequiredCapabilities = []string{"gpu", "kvm"}
	in.Job.RequiredToolchains = []ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo"}},
	}

	dec, err := scheduler.Schedule(in)
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	var rejected []*ScoredCandidate
	for i := range dec.Trace.Candidates {
		c := &dec.Trace.Candidates[i]
		if len(c.RejectionReasons) > 0 {
			rejected = append(rejected, c)
		}
	}
	if len(rejected) != 2 {
		t.Fatalf("got %d rejected candidates, want 2", len(rejected))
	}

	orig0 := slices.Clone(rejected[0].RejectionReasons)
	orig1 := slices.Clone(rejected[1].RejectionReasons)

	// Verify 3-index full-slice capacity cap prevents aliasing on append.
	if cap(rejected[0].RejectionReasons) != len(rejected[0].RejectionReasons) {
		t.Fatalf("candidate 0 cap=%d len=%d, want cap==len", cap(rejected[0].RejectionReasons), len(rejected[0].RejectionReasons))
	}
	if cap(rejected[1].RejectionReasons) != len(rejected[1].RejectionReasons) {
		t.Fatalf("candidate 1 cap=%d len=%d, want cap==len", cap(rejected[1].RejectionReasons), len(rejected[1].RejectionReasons))
	}

	rejected[0].RejectionReasons = append(rejected[0].RejectionReasons, "caller_mutated_extra")
	if !slices.Equal(rejected[1].RejectionReasons, orig1) {
		t.Fatalf("appending to candidate 0 mutated candidate 1: got %v, want %v", rejected[1].RejectionReasons, orig1)
	}
	if !slices.Equal(rejected[0].RejectionReasons[:len(orig0)], orig0) {
		t.Fatalf("candidate 0 prefix changed: got %v, want %v", rejected[0].RejectionReasons, orig0)
	}
}

func TestPreparedJobFilterOverflowPaths(t *testing.T) {
	policy := testPolicy()
	scheduler, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}

	reqCaps := []string{"cap0", "cap1", "cap2", "cap3", "cap4", "cap5"}
	reqToolchains := []ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo"}},
		{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy"}},
		{Toolchain: "node", VersionSpec: "22"},
		{Toolchain: "python", VersionSpec: "3.13"},
		{Toolchain: "zig", VersionSpec: "0.14"},
		{Toolchain: "java", VersionSpec: "21.0.2"},
	}

	fullSys := testSystem("sys_full")
	fullSys.Capabilities = slices.Clone(reqCaps)
	fullSys.ToolchainCapabilities = []ToolchainCapabilityInput{
		{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
		{Toolchain: "rust", Version: "1.85.1", Components: []string{"clippy"}},
		{Toolchain: "node", Version: "22.14.0"},
		{Toolchain: "python", Version: "3.13.1"},
		{Toolchain: "zig", Version: "0.14.0"},
		{Toolchain: "java", Version: "21.0.2"},
	}

	partialSys := testSystem("sys_partial")
	partialSys.Capabilities = []string{"cap0", "cap2", "cap4"}
	partialSys.ToolchainCapabilities = []ToolchainCapabilityInput{
		{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo"}},
		{Toolchain: "rust", Version: "1.84.0", Components: []string{"clippy"}}, // wrong version
		{Toolchain: "node", Version: "22.14.0"},
		{Toolchain: "python", Version: "3.13.1"},
		// zig missing
		{Toolchain: "java", Version: "21.0.1"}, // wrong patch
	}

	emptySys := testSystem("sys_empty")
	emptySys.Capabilities = nil
	emptySys.ToolchainCapabilities = nil

	in := baseInput(partialSys, emptySys, fullSys)
	in.Job.RequiredCapabilities = reqCaps
	in.Job.RequiredToolchains = reqToolchains

	dec, err := scheduler.Schedule(in)
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}
	if dec.Chosen.SystemID != "sys_full" {
		t.Fatalf("chosen=%q, want sys_full", dec.Chosen.SystemID)
	}

	wantPartial := []string{
		"capability_missing:cap1",
		"capability_missing:cap3",
		"capability_missing:cap5",
		"toolchain_missing:rust:1.85",
		"toolchain_missing:zig:0.14",
		"toolchain_missing:java:21.0.2",
	}
	wantEmpty := []string{
		"capability_missing:cap0",
		"capability_missing:cap1",
		"capability_missing:cap2",
		"capability_missing:cap3",
		"capability_missing:cap4",
		"capability_missing:cap5",
		"toolchain_missing:go:1.27",
		"toolchain_missing:rust:1.85",
		"toolchain_missing:node:22",
		"toolchain_missing:python:3.13",
		"toolchain_missing:zig:0.14",
		"toolchain_missing:java:21.0.2",
	}

	for _, c := range dec.Trace.Candidates {
		switch c.SystemID {
		case "sys_full":
			if c.RejectionReasons != nil {
				t.Fatalf("sys_full RejectionReasons=%#v, want nil", c.RejectionReasons)
			}
		case "sys_partial":
			if !slices.Equal(c.RejectionReasons, wantPartial) {
				t.Fatalf("sys_partial RejectionReasons=%v, want %v", c.RejectionReasons, wantPartial)
			}
		case "sys_empty":
			if !slices.Equal(c.RejectionReasons, wantEmpty) {
				t.Fatalf("sys_empty RejectionReasons=%v, want %v", c.RejectionReasons, wantEmpty)
			}
		}
	}
}

func TestScheduleScorePoolFilterReasonsParity(t *testing.T) {
	policy := testPolicy()
	policy.PSILimits.MaxAgeMs = 30_000
	policy.MaxErrorStreak = 2
	policy.MaxBurstStartsPerMinute = 5
	scheduler, err := NewScheduler(policy)
	if err != nil {
		t.Fatal(err)
	}

	systems := make([]SystemInput, 0, 8)
	for i := range 8 {
		sys := testSystem(fmt.Sprintf("sys_%d", i))
		sys.PSI.AsOfMs = 99_000
		sys.HandoffModes = []string{HandoffBurst, HandoffJITEphemeral}
		sys.Capabilities = []string{"c0", "c1", "c2", "c3", "c4"}
		sys.ToolchainCapabilities = []ToolchainCapabilityInput{
			{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
			{Toolchain: "rust", Version: "1.85.0", Components: []string{"clippy"}},
		}
		switch i {
		case 1:
			sys.Status = "paused"
			sys.SupportedIsolation = nil
		case 2:
			sys.Capabilities = []string{"c0", "c2"}
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo"}}, // missing vet
			}
		case 3:
			sys.PSI.AsOfMs = 10_000
			sys.PSI.CPUAvg10 = 95_000_000
			sys.PSI.MemoryAvg10 = 95_000_000
			sys.PSI.IOAvg10 = 95_000_000
		case 4:
			sys.Learn.ErrStreak = 4
			sys.Learn.HasOutcome = true
			sys.Learn.LastOutcomeMs = 99_000
			sys.BurstStartsRecent = 5
		case 5:
			sys.Resources.CPUMillis = 100
			sys.InFlight = sys.MaxConcurrency
		case 6:
			// invalid toolchain version on system
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27", Components: []string{"cgo", "vet"}},
			}
		}
		systems = append(systems, sys)
	}

	in := baseInput(systems...)
	in.NowMs = 100_000
	in.Job.HandoffMode = HandoffBurst
	in.Job.RequiredCapabilities = []string{"c0", "c1", "c2", "c3", "c4"}
	in.Job.RequiredToolchains = []ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
		{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy"}},
	}

	// Also verify invalid VersionSpec short-circuit parity.
	invalidJob := in.Job
	invalidJob.RequiredToolchains = []ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "01.27"},
	}
	wantInvalid := FilterReasons(systems[0], invalidJob, policy, in.NowMs)
	gotInvalid := ScorePool(Candidate{
		System:         systems[0],
		Job:            invalidJob,
		PoolTotalMicro: 0,
		TierOffset:     0,
		Placement:      PlacementSpread,
	}, policy, in.NowMs).RejectionReasons
	if !slices.Equal(wantInvalid, []string{"toolchain_missing:go:01.27"}) || !slices.Equal(gotInvalid, wantInvalid) {
		t.Fatalf("invalid spec mismatch: FilterReasons=%v ScorePool=%v", wantInvalid, gotInvalid)
	}

	dec, err := scheduler.Schedule(in)
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	_, _, totalMicro := scopedPoolSummary(systems, in.Pool.ID)
	byID := make(map[string]SystemInput, len(systems))
	for _, sys := range systems {
		byID[sys.ID] = sys
	}

	for _, cand := range dec.Trace.Candidates {
		sys := byID[cand.SystemID]
		gotFilter := FilterReasons(sys, in.Job, policy, in.NowMs)
		gotScore := ScorePool(Candidate{
			System:         sys,
			Job:            in.Job,
			PoolTotalMicro: totalMicro,
			TierOffset:     0,
			Placement:      PlacementSpread,
		}, policy, in.NowMs)

		if (cand.RejectionReasons == nil) != (gotFilter == nil) || !slices.Equal(cand.RejectionReasons, gotFilter) {
			t.Fatalf("%s: Schedule reasons=%#v != FilterReasons=%#v", cand.SystemID, cand.RejectionReasons, gotFilter)
		}
		if (cand.RejectionReasons == nil) != (gotScore.RejectionReasons == nil) || !slices.Equal(cand.RejectionReasons, gotScore.RejectionReasons) {
			t.Fatalf("%s: Schedule reasons=%#v != ScorePool=%#v", cand.SystemID, cand.RejectionReasons, gotScore.RejectionReasons)
		}
		if cand.ScoreMicro != gotScore.ScoreMicro {
			t.Fatalf("%s: Schedule ScoreMicro=%d != ScorePool=%d", cand.SystemID, cand.ScoreMicro, gotScore.ScoreMicro)
		}
	}
}
