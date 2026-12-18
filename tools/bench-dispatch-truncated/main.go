package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"time"
)

const sampleRuns = 3

var defaultCmd = []string{
	"go", "test", "-race", "-run", "^TestDispatchDryRunTruncatedResponse$", "-count=1", "./cmd/chef-bridge",
}

func runBenchmark(cmdArgs []string, runs int, stdout, stderr io.Writer) int {
	if len(cmdArgs) == 0 || runs <= 0 {
		_, _ = fmt.Fprintln(stderr, "bench-dispatch-truncated: invalid command or run count")
		return 1
	}
	samples := make([]float64, 0, runs)
	env := append(os.Environ(), "CGO_ENABLED=1")
	for range runs {
		start := time.Now()
		cmd := exec.Command(cmdArgs[0], cmdArgs[1:]...)
		cmd.Env = env
		cmd.Stdout = io.Discard
		var errBuf bytes.Buffer
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			_, _ = stderr.Write(errBuf.Bytes())
			if exitErr, ok := err.(*exec.ExitError); ok {
				return exitErr.ExitCode()
			}
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		samples = append(samples, time.Since(start).Seconds())
	}
	sort.Float64s(samples)
	_, _ = fmt.Fprintf(stdout, "%.3f\n", samples[len(samples)/2])
	return 0
}

func main() {
	os.Exit(runBenchmark(defaultCmd, sampleRuns, os.Stdout, os.Stderr))
}
