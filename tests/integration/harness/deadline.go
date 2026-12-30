package harness

import (
	"context"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// TestTimeoutScaleEnv is an optional positive float multiplier applied on
	// top of the default (or -race) test timeout scale so constrained CI runners
	// can tune wait budgets without code edits.
	TestTimeoutScaleEnv = "CHEF_TEST_TIMEOUT_SCALE"

	defaultTimeoutScale     = 1.0
	defaultRaceTimeoutScale = 3.0
)

// RaceEnabled reports whether the test binary was compiled with -race.
func RaceEnabled() bool {
	return raceEnabled
}

// TimeoutScale returns the active multiplier for integration test deadlines.
// Under -race the base scale is 3x; CHEF_TEST_TIMEOUT_SCALE multiplies that
// scale when set to a finite positive float.
func TimeoutScale() float64 {
	return timeoutScale(raceEnabled, os.Getenv(TestTimeoutScaleEnv))
}

func timeoutScale(race bool, envVal string) float64 {
	scale := defaultTimeoutScale
	if race {
		scale = defaultRaceTimeoutScale
	}
	trimmed := strings.TrimSpace(envVal)
	if trimmed == "" {
		return scale
	}
	mult, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(mult) || math.IsInf(mult, 0) || mult <= 0 {
		return scale
	}
	return scale * mult
}

// ScaledTimeout scales base by TimeoutScale(). Non-positive durations are
// returned unchanged; overflow clamps to math.MaxInt64.
func ScaledTimeout(base time.Duration) time.Duration {
	return scaledTimeout(base, raceEnabled, os.Getenv(TestTimeoutScaleEnv))
}

func scaledTimeout(base time.Duration, race bool, envVal string) time.Duration {
	if base <= 0 {
		return base
	}
	scaled := float64(base) * timeoutScale(race, envVal)
	if math.IsInf(scaled, 1) || scaled >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	if scaled < 1 {
		return time.Nanosecond
	}
	return time.Duration(math.Round(scaled))
}

// TestDeadline returns clock.Now().Add(ScaledTimeout(base)).
func TestDeadline(base time.Duration) time.Time {
	return clock.Now().Add(ScaledTimeout(base))
}

// ContextWithScaledTimeout returns context.WithTimeout using ScaledTimeout(base).
func ContextWithScaledTimeout(parent context.Context, base time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, ScaledTimeout(base))
}
