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
