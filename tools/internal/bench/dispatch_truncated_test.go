package bench

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRunDispatchTruncatedComputesMedian(t *testing.T) {
	t.Parallel()
	values := []time.Duration{
		3200 * time.Millisecond,
		1100 * time.Millisecond,
		2450 * time.Millisecond,
	}
	idx := 0
	var stdout, stderr bytes.Buffer
	rc := RunDispatchTruncated(DispatchTruncatedConfig{
		Samples: 3,
		Runner: func() (time.Duration, int, string, error) {
			d := values[idx]
			idx++
			return d, 0, "", nil
		},
	}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
	if got := strings.TrimSpace(stdout.String()); got != "2.450" {
		t.Fatalf("expected median 2.450, got %q", got)
	}
}

func TestRunDispatchTruncatedPropagatesFailureExitCode(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	rc := RunDispatchTruncated(DispatchTruncatedConfig{
		Samples: 3,
		Runner: func() (time.Duration, int, string, error) {
			return 0, 2, "race detected\n", errors.New("exit status 2")
		},
	}, &stdout, &stderr)
	if rc != 2 {
		t.Fatalf("expected rc=2, got %d", rc)
	}
	if !strings.Contains(stderr.String(), "race detected") {
		t.Fatalf("expected stderr to contain race detected, got %q", stderr.String())
	}
}

func TestRunDispatchTruncatedDefaultsAndFallbackError(t *testing.T) {
	t.Parallel()
	calls := 0
	var stdout, stderr bytes.Buffer
	rc := RunDispatchTruncated(DispatchTruncatedConfig{
		Samples: 0,
		Runner: func() (time.Duration, int, string, error) {
			calls++
			return 500 * time.Millisecond, 0, "", nil
		},
	}, &stdout, &stderr)
	if rc != 0 || calls != 3 {
		t.Fatalf("expected default 3 samples with rc=0, got rc=%d calls=%d", rc, calls)
	}

	stdout.Reset()
	stderr.Reset()
	rc = RunDispatchTruncated(DispatchTruncatedConfig{
		Samples: 1,
		Runner: func() (time.Duration, int, string, error) {
			return 0, 0, "", errors.New("boom")
		},
	}, &stdout, &stderr)
	if rc != 1 {
		t.Fatalf("expected rc=1 on zero exit code error, got %d", rc)
	}
	if !strings.Contains(stderr.String(), "bench-dispatch-truncated: boom") {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestRunCommandSuccessAndExitError(t *testing.T) {
	t.Parallel()
	elapsed, rc, errOut, err := runCommand("go", "version")
	if err != nil || rc != 0 || elapsed < 0 || errOut != "" {
		t.Fatalf("expected go version to succeed, got elapsed=%v rc=%d errOut=%q err=%v", elapsed, rc, errOut, err)
	}

	_, rc, _, err = runCommand("sh", "-c", "echo fail >&2; exit 3")
	if err == nil || rc != 3 {
		t.Fatalf("expected exit code 3, got rc=%d err=%v", rc, err)
	}
}
