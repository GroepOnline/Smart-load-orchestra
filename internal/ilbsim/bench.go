package ilbsim

import (
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const benchMicroScale int64 = 1_000_000

// BuildSchedule128Input constructs the deterministic 128-system scheduling
// input matching internal/ilb/scheduler_bench_test.go (BenchmarkSchedule128).
func BuildSchedule128Input() ilb.ScheduleInput {
	systems := make([]ilb.SystemInput, 0, 128)
	for i := range 128 {
		sys := ilb.SystemInput{
			ID:                 fmt.Sprintf("sys_%03d", i),
			PoolID:             "polp_a",
			Tier:               1 + i%2,
			Status:             ilb.StatusOnline,
			Resources:          ilb.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
			InFlight:           int64(i % 4),
			MaxConcurrency:     4,
			SupportedIsolation: []string{"container", "vm"},
			HandoffModes:       []string{ilb.HandoffJITEphemeral, ilb.HandoffExternalCI, ilb.HandoffBurst, ilb.HandoffCD},
			Capabilities:       []string{"docker", "kvm"},
			BudgetRef:          fmt.Sprintf("bud_%d", i%8),
			PSI: ilb.PSI{
				CPUAvg10:    30_000_000 + int64(i%7)*1_000_000,
				MemoryAvg10: 40_000_000,
				IOAvg10:     10_000_000,
				AsOfMs:      1_000,
			},
			Learn: ilb.LearnState{
				AssignmentsMicro: int64(1+i%11) * benchMicroScale,
				LatencyMicro:     int64(100+i%13) * benchMicroScale,
				LatencyPeakMicro: int64(150+i%17) * benchMicroScale,
				CostMicro:        int64(20+i%19) * benchMicroScale,
				HasOutcome:       true,
				LastOutcomeMs:    9_000,
			},
		}
		systems = append(systems, sys)
	}
	return ilb.ScheduleInput{
		Job: ilb.JobInput{
			ID:                "job_1",
			PoolID:            "polp_a",
			SourceClass:       "webhook",
			HandoffMode:       ilb.HandoffJITEphemeral,
			RequiredIsolation: "container",
			Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			BudgetRef:         "bud_x",
			EstimatedUnits:    100,
		},
		Rule: ilb.RuleInput{AllowedIsolation: []string{"container", "vm"}},
		Pool: ilb.PoolInput{
			ID: "polp_a",
			Tiers: []ilb.PoolTier{
				{Tier: 1, Placement: ilb.PlacementSpread},
				{Tier: 2, Placement: ilb.PlacementBinpack},
			},
		},
		Systems: systems,
		NowMs:   10_000,
	}
}

// BuildSchedule128ToolchainPSIInput constructs a deterministic 128-system
// scheduling input exercising ToolchainCapabilities matching alongside fresh,
// stale, and high-pressure PSI readings.
func BuildSchedule128ToolchainPSIInput() ilb.ScheduleInput {
	in := BuildSchedule128Input()
	in.NowMs = 100_000
	in.Job.ID = "job_tc_psi_1"
	in.Job.RequiredToolchains = []ilb.ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
		{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy"}},
	}
	for i := range in.Systems {
		sys := &in.Systems[i]
		sys.PSI.CPUAvg10 = 20_000_000 + int64(i%5)*3_000_000
		sys.PSI.MemoryAvg10 = 25_000_000 + int64(i%4)*3_000_000
		sys.PSI.IOAvg10 = 10_000_000
		sys.PSI.AsOfMs = 99_000
		sys.Learn.LastOutcomeMs = 99_000
		switch i % 6 {
		case 0:
			// Stale PSI reading (50s old > 30s production max_age_ms).
			sys.PSI.AsOfMs = 50_000
		case 1:
			// High PSI pressure exceeding limits.
			sys.PSI.CPUAvg10 = 92_000_000
		}
		switch i % 3 {
		case 0:
			sys.ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "race", "vet"}},
				{Toolchain: "rust", Version: "1.85.0", Components: []string{"clippy", "rustfmt"}},
			}
		case 1:
			sys.ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.26.2", Components: []string{"cgo"}},
				{Toolchain: "rust", Version: "1.84.1", Components: []string{"clippy"}},
			}
		default:
			sys.ToolchainCapabilities = []ilb.ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
				{Toolchain: "rust", Version: "1.85.2", Components: []string{"clippy", "rustfmt"}},
				{Toolchain: "node", Version: "22.14.0", Components: []string{"npm", "pnpm"}},
			}
		}
	}
	return in
}
