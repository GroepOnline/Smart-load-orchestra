package harness

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestTimeoutScaleDefaultAndRace(t *testing.T) {
	t.Parallel()

	if got := timeoutScale(false, ""); got != 1.0 {
		t.Fatalf("default timeoutScale = %v, want 1.0", got)
	}
	if got := timeoutScale(true, ""); got != 3.0 {
		t.Fatalf("race timeoutScale = %v, want 3.0", got)
	}
	if got := scaledTimeout(5*time.Second, false, ""); got != 5*time.Second {
		t.Fatalf("default scaledTimeout(5s) = %v, want 5s", got)
	}
	if got := scaledTimeout(5*time.Second, true, ""); got != 15*time.Second {
		t.Fatalf("race scaledTimeout(5s) = %v, want 15s", got)
	}
}

func TestTimeoutScaleEnvOverride(t *testing.T) {
	tests := []struct {
		name      string
		envVal    string
		race      bool
		wantScale float64
	}{
		{name: "default_override_2x", envVal: "2", race: false, wantScale: 2.0},
		{name: "race_override_2x", envVal: "2", race: true, wantScale: 6.0},
		{name: "fractional_override", envVal: " 1.5 ", race: false, wantScale: 1.5},
		{name: "invalid_text_fallback", envVal: "fast", race: true, wantScale: 3.0},
		{name: "zero_fallback", envVal: "0", race: false, wantScale: 1.0},
		{name: "negative_fallback", envVal: "-2", race: true, wantScale: 3.0},
		{name: "nan_fallback", envVal: "NaN", race: false, wantScale: 1.0},
		{name: "inf_fallback", envVal: "Inf", race: true, wantScale: 3.0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := timeoutScale(tc.race, tc.envVal); got != tc.wantScale {
				t.Fatalf("timeoutScale(%v, %q) = %v, want %v", tc.race, tc.envVal, got, tc.wantScale)
			}
		})
	}
}

func TestScaledTimeoutEdgeCases(t *testing.T) {
	t.Parallel()

	if got := scaledTimeout(0, true, "2"); got != 0 {
		t.Fatalf("scaledTimeout(0) = %v, want 0", got)
	}
	if got := scaledTimeout(-time.Second, true, "2"); got != -time.Second {
		t.Fatalf("scaledTimeout(-1s) = %v, want -1s", got)
	}
	if got := scaledTimeout(time.Duration(math.MaxInt64), true, "10"); got != time.Duration(math.MaxInt64) {
		t.Fatalf("overflow clamp = %v, want MaxInt64", got)
	}
	if got := scaledTimeout(time.Nanosecond, false, "0.001"); got != time.Nanosecond {
		t.Fatalf("sub-nanosecond floor = %v, want 1ns", got)
	}
}

func TestDeadlineAndContextHonorsEnvMultiplier(t *testing.T) {
	t.Setenv(TestTimeoutScaleEnv, "2")

	baseScale := defaultTimeoutScale
	if RaceEnabled() {
		baseScale = defaultRaceTimeoutScale
	}
	wantScale := baseScale * 2.0
	if got := TimeoutScale(); got != wantScale {
		t.Fatalf("TimeoutScale() = %v, want %v", got, wantScale)
	}

	base := 500 * time.Millisecond
	wantDuration := time.Duration(float64(base) * wantScale)
	if got := ScaledTimeout(base); got != wantDuration {
		t.Fatalf("ScaledTimeout(%v) = %v, want %v", base, got, wantDuration)
	}

	before := time.Now()
	deadline := TestDeadline(base)
	after := time.Now()
	if deadline.Before(before.Add(wantDuration)) || deadline.After(after.Add(wantDuration+50*time.Millisecond)) {
		t.Fatalf("TestDeadline(%v) = %v outside expected window around +%v", base, deadline, wantDuration)
	}

	ctx, cancel := ContextWithScaledTimeout(context.Background(), base)
	defer cancel()
	ctxDeadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("ContextWithScaledTimeout did not set a deadline")
	}
	remaining := time.Until(ctxDeadline)
	if remaining <= 0 || remaining > wantDuration+50*time.Millisecond {
		t.Fatalf("context remaining = %v, want <= %v", remaining, wantDuration)
	}
}
