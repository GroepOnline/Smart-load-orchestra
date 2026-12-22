package main

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// BenchmarkMetric holds structured in-process Go benchmark measurements.
type BenchmarkMetric struct {
	Name        string `json:"name"`
	Iterations  int    `json:"iterations"`
	NsPerOp     int64  `json:"ns_per_op"`
	BytesPerOp  int64  `json:"bytes_per_op"`
	AllocsPerOp int64  `json:"allocs_per_op"`
}

type registeredBenchmark struct {
	name string
	run  func(policy ilb.PolicyConfig) (testing.BenchmarkResult, error)
}

func benchmarkRegistry() []registeredBenchmark {
	return []registeredBenchmark{
		{
			name: "Schedule128",
			run:  runSchedule128Benchmark,
		},
	}
}

func runSchedule128Benchmark(policy ilb.PolicyConfig) (testing.BenchmarkResult, error) {
	scheduler, err := ilb.NewScheduler(policy)
	if err != nil {
		return testing.BenchmarkResult{}, fmt.Errorf("create benchmark scheduler: %w", err)
	}
	in := ilbsim.BuildSchedule128Input()
	var schedErr error
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, callErr := scheduler.Schedule(in); callErr != nil {
				schedErr = callErr
				b.StopTimer()
				b.Fail()
				return
			}
		}
	})
	if schedErr != nil {
		return testing.BenchmarkResult{}, fmt.Errorf("Schedule128 failed: %w", schedErr)
	}
	return res, nil
}

func runBenchmarks(policy ilb.PolicyConfig, filter string) ([]BenchmarkMetric, error) {
	trimmed := strings.TrimSpace(filter)
	if trimmed == "" {
		return nil, fmt.Errorf("benchmark filter must not be empty")
	}
	re, err := regexp.Compile(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid benchmark filter %q: %w", filter, err)
	}
	var results []BenchmarkMetric
	for _, entry := range benchmarkRegistry() {
		if !re.MatchString(entry.name) {
			continue
		}
		br, runErr := entry.run(policy)
		if runErr != nil {
			return nil, runErr
		}
		if br.N <= 0 {
			return nil, fmt.Errorf("benchmark %s produced zero iterations", entry.name)
		}
		results = append(results, BenchmarkMetric{
			Name:        entry.name,
			Iterations:  br.N,
			NsPerOp:     br.NsPerOp(),
			BytesPerOp:  br.AllocedBytesPerOp(),
			AllocsPerOp: br.AllocsPerOp(),
		})
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("benchmark filter %q matched zero benchmarks", filter)
	}
	return results, nil
}
