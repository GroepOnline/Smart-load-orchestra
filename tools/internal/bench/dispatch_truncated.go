// Package bench provides native Go benchmark helpers for Smart Load Orchestra.
package bench

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"time"
)

// RunFunc executes one benchmark sample and returns its exit code and stderr output.
type RunFunc func(ctx context.Context) (int, []byte)

// DefaultSamples is the number of repetitions used to compute the median wall time.
const DefaultSamples = 3

// RunDispatchTruncated measures the median wall time of TestDispatchDryRunTruncatedResponse.
func RunDispatchTruncated(ctx context.Context, samples int, runner RunFunc, stdout, stderr io.Writer) int {
	if samples <= 0 {
		samples = DefaultSamples
	}
	if runner == nil {
		runner = defaultDispatchRunner
	}
	durations := make([]float64, 0, samples)
	for range samples {
		start := time.Now()
		rc, errOut := runner(ctx)
		elapsed := time.Since(start).Seconds()
		if rc != 0 {
			_, _ = stderr.Write(errOut)
			return rc
		}
		durations = append(durations, elapsed)
	}
	slices.Sort(durations)
	_, _ = fmt.Fprintf(stdout, "%.3f\n", durations[len(durations)/2])
	return 0
}

func defaultDispatchRunner(ctx context.Context) (int, []byte) {
	return runExecCommand(ctx, "go", "test", "-race", "-run", "^TestDispatchDryRunTruncatedResponse$", "-count=1", "./cmd/chef-bridge")
}

func runExecCommand(ctx context.Context, name string, args ...string) (int, []byte) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=1")
	cmd.Stdout = io.Discard
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err == nil {
		return 0, nil
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode(), errBuf.Bytes()
	}
	_, _ = fmt.Fprintf(&errBuf, "%v\n", err)
	return 1, errBuf.Bytes()
}
