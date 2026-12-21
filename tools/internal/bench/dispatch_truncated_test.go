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
