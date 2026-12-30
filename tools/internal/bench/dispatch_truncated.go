// Package bench provides native Go benchmark helpers for Smart Load Orchestra.
package bench

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"os/exec"
	"slices"
	"time"
)

// DispatchTruncatedConfig configures the median wall-time benchmark for TestDispatchDryRunTruncatedResponse.
type DispatchTruncatedConfig struct {
	Samples int
	Runner  func() (time.Duration, int, string, error)
}

// RunDispatchTruncated runs TestDispatchDryRunTruncatedResponse and writes the median wall time in seconds.
func RunDispatchTruncated(cfg DispatchTruncatedConfig, stdout, stderr io.Writer) int {
	samples := cfg.Samples
	if samples <= 0 {
		samples = 3
	}
	runner := cfg.Runner
	if runner == nil {
		runner = runDefaultDispatchTruncated
	}

	durations := make([]float64, 0, samples)
	for range samples {
		elapsed, rc, errOut, err := runner()
		if err != nil {
			if errOut != "" {
				_, _ = io.WriteString(stderr, errOut)
			} else {
				_, _ = fmt.Fprintf(stderr, "bench-dispatch-truncated: %v\n", err)
			}
			if rc > 0 {
				return rc
			}
			return 1
		}
		durations = append(durations, elapsed.Seconds())
	}

	slices.Sort(durations)
	median := durations[len(durations)/2]
	_, _ = fmt.Fprintf(stdout, "%.3f\n", median)
	return 0
}

func runDefaultDispatchTruncated() (time.Duration, int, string, error) {
	return runCommand(
		"go", "test", "-race", "-run", "^TestDispatchDryRunTruncatedResponse$", "-count=1", "./cmd/chef-bridge",
	)
}

func runCommand(name string, args ...string) (time.Duration, int, string, error) {
	cmd := exec.CommandContext(context.Background(), name, args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	cmd.Env = append(os.Environ(), "CGO_ENABLED=1")
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	start := clock.Now()
	err := cmd.Run()
	elapsed := time.Since(start)
	if err != nil {
		rc := 1
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			rc = ee.ExitCode()
		}
		return elapsed, rc, errBuf.String(), err
	}
	return elapsed, 0, "", nil
}
