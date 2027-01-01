package cachetelemetry

import (
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestCacheTelemetryHelpers(t *testing.T) {
	errBad := errors.New("bad")
	if err := ValidateJSON("", 64, errBad); err != nil {
		t.Fatalf("empty: %v", err)
	}
	if err := ValidateJSON(`{"hits":1}`, 64, errBad); err != nil {
		t.Fatalf("valid: %v", err)
	}
	if err := ValidateJSON(`{"hits":1}`, 4, errBad); !errors.Is(err, errBad) {
		t.Fatalf("oversize: %v", err)
	}
	if err := ValidateJSON(`[]`, 64, errBad); !errors.Is(err, errBad) {
		t.Fatalf("non-object: %v", err)
	}

	parse := func(any) int64 { return 750_000 }
	if r, ok := DecodeLearnCache(make([]any, 8), parse); ok || r != 0 {
		t.Fatalf("short vals: %d %v", r, ok)
	}
	vals := make([]any, 10)
	vals[9] = "1"
	if r, ok := DecodeLearnCache(vals, parse); !ok || r != 750_000 {
		t.Fatalf("present vals: %d %v", r, ok)
	}

	cold := ApplyOutcome(ilb.LearnState{}, 100, 50, false, 800_000, true, 0, 0, 1000)
	if !cold.HasOutcome || !cold.HasCacheOutcome || cold.CacheHitRatioMicro != 800_000 {
		t.Fatalf("cold outcome: %+v", cold)
	}
	warmFail := ApplyOutcome(cold, 200, 60, true, 900_000, true, 0, 0, 2000)
	if warmFail.ErrStreak != 1 || warmFail.CacheHitRatioMicro != 900_000 {
		t.Fatalf("warm fail: %+v", warmFail)
	}
	warmOK := ApplyOutcome(warmFail, 150, 55, false, 0, false, 0, 0, 3000)
	if warmOK.ErrStreak != 0 {
		t.Fatalf("warm ok: %+v", warmOK)
	}

	args := BuildOutcomeCASArgs(3, warmOK, "att_1")
	if len(args) != 10 || args[0] != "3" || args[5] != "1" || args[7] != "att_1" || args[9] != "1" {
		t.Fatalf("unexpected CAS args: %+v", args)
	}
}
