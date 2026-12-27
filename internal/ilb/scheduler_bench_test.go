package ilb

import (
	"fmt"
	"testing"
)

func BenchmarkSchedule128(b *testing.B) {
	scheduler, err := NewScheduler(testPolicy())
	if err != nil {
		b.Fatal(err)
	}
	systems := make([]SystemInput, 0, 128)
	for i := range 128 {
		sys := testSystem(fmt.Sprintf("sys_%03d", i))
		sys.Tier = 1 + i%2
		sys.InFlight = int64(i % 4)
		sys.BudgetRef = fmt.Sprintf("bud_%d", i%8)
		sys.PSI.CPUAvg10 += int64(i%7) * 1_000_000
		sys.Learn = LearnState{
			AssignmentsMicro: int64(1+i%11) * microScale,
			LatencyMicro:     int64(100+i%13) * microScale,
			LatencyPeakMicro: int64(150+i%17) * microScale,
			CostMicro:        int64(20+i%19) * microScale,
			HasOutcome:       true,
			LastOutcomeMs:    9_000,
		}
		systems = append(systems, sys)
	}
	in := baseInput(systems...)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := scheduler.Schedule(in); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSchedule128ToolchainPSI(b *testing.B) {
	policy := testPolicy()
	policy.PSILimits.MaxAgeMs = 30_000
	scheduler, err := NewScheduler(policy)
	if err != nil {
		b.Fatal(err)
	}
	systems := make([]SystemInput, 0, 128)
	for i := range 128 {
		sys := testSystem(fmt.Sprintf("sys_%03d", i))
		sys.Tier = 1 + i%2
		sys.InFlight = int64(i % 4)
		sys.BudgetRef = fmt.Sprintf("bud_%d", i%8)
		sys.PSI = PSI{
			CPUAvg10:    20_000_000 + int64(i%5)*3_000_000,
			MemoryAvg10: 25_000_000 + int64(i%4)*3_000_000,
			IOAvg10:     10_000_000,
			AsOfMs:      99_000,
		}
		sys.Learn = LearnState{
			AssignmentsMicro: int64(1+i%11) * microScale,
			LatencyMicro:     int64(100+i%13) * microScale,
			LatencyPeakMicro: int64(150+i%17) * microScale,
			CostMicro:        int64(20+i%19) * microScale,
			HasOutcome:       true,
			LastOutcomeMs:    99_000,
		}
		switch i % 6 {
		case 0:
			sys.PSI.AsOfMs = 50_000
		case 1:
			sys.PSI.CPUAvg10 = 92_000_000
		}
		switch i % 3 {
		case 0:
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "race", "vet"}},
				{Toolchain: "rust", Version: "1.85.0", Components: []string{"clippy", "rustfmt"}},
			}
		case 1:
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.26.2", Components: []string{"cgo"}},
				{Toolchain: "rust", Version: "1.84.1", Components: []string{"clippy"}},
			}
		default:
			sys.ToolchainCapabilities = []ToolchainCapabilityInput{
				{Toolchain: "go", Version: "1.27.5", Components: []string{"cgo", "vet"}},
				{Toolchain: "rust", Version: "1.85.2", Components: []string{"clippy", "rustfmt"}},
				{Toolchain: "node", Version: "22.14.0", Components: []string{"npm", "pnpm"}},
			}
		}
		systems = append(systems, sys)
	}
	in := baseInput(systems...)
	in.NowMs = 100_000
	in.Job.ID = "job_tc_psi_1"
	in.Job.RequiredToolchains = []ToolchainRequirementInput{
		{Toolchain: "go", VersionSpec: "1.27", Components: []string{"cgo", "vet"}},
		{Toolchain: "rust", VersionSpec: "1.85", Components: []string{"clippy"}},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := scheduler.Schedule(in); err != nil {
			b.Fatal(err)
		}
	}
}

var benchToolchainSink bool

func BenchmarkToolchainVersionSatisfies(b *testing.B) {
	cases := [][2]string{
		{"1.27", "1.27.5"},
		{"1.85.0", "1.85.0"},
		{"22", "22.14.0"},
		{"1.27", "1.26.2"},
		{"01.2", "1.2.3"},
		{"1.2.3.4", "1.2.3"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		tc := cases[i%len(cases)]
		sink = ToolchainVersionSatisfies(tc[0], tc[1])
	}
	benchToolchainSink = sink
}
