package ilb

import (
	"fmt"
	"testing"
)

var (
	benchVictimSink   PreemptionVictim
	benchVictimOKSink bool
	benchEligibleSink map[string]bool
	benchBacklogSink  []RankedBacklogCandidate
)

func buildBenchPreemptionInput(n int) PreemptionInput {
	attempts := make([]ActiveAttemptCandidate, n)
	eligible := make(map[string]bool, 32)
	for i := range 24 {
		eligible[fmt.Sprintf("sys_%03d", i)] = true
	}
	for i := range n {
		handoff := HandoffJITEphemeral
		if i%17 == 0 {
			handoff = HandoffCD
		}
		attempts[i] = ActiveAttemptCandidate{
			AttemptID:         fmt.Sprintf("att_%04d", i),
			JobID:             fmt.Sprintf("job_%04d", i),
			SystemID:          fmt.Sprintf("sys_%03d", i%32),
			TenantID:          fmt.Sprintf("tenant_%02d", i%12),
			Priority:          int64(10 + (i*37)%95),
			HandoffMode:       handoff,
			StartedAtMs:       int64(10_000 + (i*997)%40_000),
			PreemptionCount:   int64(i % 4),
			AlreadyCancelling: i%19 == 0,
		}
	}
	return PreemptionInput{
		Incoming: JobInput{
			ID:                "job_incoming_high",
			PoolID:            "polp_bench",
			TenantID:          "tenant_00",
			Priority:          100,
			RequiredIsolation: "container",
		},
		Rule: RuleInput{
			AllowedIsolation: []string{"container", "microvm"},
			Preemption:       true,
		},
		ActiveAttempts:       attempts,
		EligibleSystemIDs:    eligible,
		MaxPreemptionsPerJob: 3,
		MinRuntimeGraceMs:    15_000,
		NowMs:                60_000,
	}
}

func BenchmarkSelectPreemptionVictim64(b *testing.B) {
	in := buildBenchPreemptionInput(64)
	b.ReportAllocs()
	b.ResetTimer()
	var v PreemptionVictim
	var ok bool
	for range b.N {
		v, ok = SelectPreemptionVictim(in)
	}
	benchVictimSink, benchVictimOKSink = v, ok
}

func BenchmarkSelectPreemptionVictim500(b *testing.B) {
	in := buildBenchPreemptionInput(500)
	b.ReportAllocs()
	b.ResetTimer()
	var v PreemptionVictim
	var ok bool
	for range b.N {
		v, ok = SelectPreemptionVictim(in)
	}
	benchVictimSink, benchVictimOKSink = v, ok
}

func buildBenchPreemptionSystems(n int) (JobInput, []SystemInput) {
	job := JobInput{
		ID:                   "job_preempt_bench",
		PoolID:               "polp_bench",
		Priority:             100,
		HandoffMode:          HandoffJITEphemeral,
		RequiredIsolation:    "container",
		RequiredCapabilities: []string{"gpu", "kvm"},
		RequiredToolchains: []ToolchainRequirementInput{
			{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
			{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy"}},
		},
		Resources: Resources{CPUMillis: 2000, MemoryBytes: 4 << 30, DiskBytes: 10 << 30},
	}
	systems := make([]SystemInput, n)
	for i := range n {
		sys := SystemInput{
			ID:                 fmt.Sprintf("sys_%03d", i),
			PoolID:             "polp_bench",
			Status:             StatusOnline,
			MaxConcurrency:     4,
			InFlight:           4,
			SupportedIsolation: []string{"container", "microvm"},
			HandoffModes:       []string{HandoffJITEphemeral, HandoffBurst},
			Capabilities:       []string{"gpu", "kvm", "nvme"},
			ToolchainCapabilities: []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "race", "vet"}},
				{Toolchain: "rust", Version: "1.85.2", Components: []string{"clippy", "rustfmt"}},
			},
			Resources: Resources{CPUMillis: 8000, MemoryBytes: 16 << 30, DiskBytes: 50 << 30},
		}
		switch i % 6 {
		case 1:
			sys.Status = "draining"
		case 2:
			sys.Resources.MemoryBytes = 2 << 30
		case 3:
			sys.Capabilities = []string{"kvm"}
		case 4:
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.26.2", Components: []string{"cgo"}},
			}
		case 5:
			sys.SupportedIsolation = []string{"microvm"}
		}
		systems[i] = sys
	}
	return job, systems
}

func BenchmarkEligiblePreemptionSystemIDs128(b *testing.B) {
	job, systems := buildBenchPreemptionSystems(128)
	b.ReportAllocs()
	b.ResetTimer()
	var out map[string]bool
	for range b.N {
		out = EligiblePreemptionSystemIDs(job, systems)
	}
	benchEligibleSink = out
}

func buildBenchBacklogCandidates(n int) []BacklogCandidate {
	cands := make([]BacklogCandidate, n)
	for i := range n {
		cands[i] = BacklogCandidate{
			JobID:          fmt.Sprintf("job_%04d", i),
			TenantID:       fmt.Sprintf("tenant_%02d", i%16),
			Priority:       int64((i * 29) % 100),
			EnqueuedAtMs:   int64(100_000 + (i*131)%50_000),
			TenantInFlight: int64(i % 8),
			FrontOfTier:    i%11 == 0,
		}
	}
	return cands
}

func BenchmarkOrderBacklogCandidates64(b *testing.B) {
	cands := buildBenchBacklogCandidates(64)
	cfg := BacklogOrderConfig{AgeStepMs: 30_000, MaxAgeBoost: 100}
	b.ReportAllocs()
	b.ResetTimer()
	var out []RankedBacklogCandidate
	for range b.N {
		out = OrderBacklogCandidates(cands, cfg, 200_000)
	}
	benchBacklogSink = out
}

func BenchmarkOrderBacklogCandidates256(b *testing.B) {
	cands := buildBenchBacklogCandidates(256)
	cfg := BacklogOrderConfig{AgeStepMs: 30_000, MaxAgeBoost: 100}
	b.ReportAllocs()
	b.ResetTimer()
	var out []RankedBacklogCandidate
	for range b.N {
		out = OrderBacklogCandidates(cands, cfg, 200_000)
	}
	benchBacklogSink = out
}
