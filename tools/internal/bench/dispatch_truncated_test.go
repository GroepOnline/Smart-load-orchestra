package bench

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRunDispatchTruncatedMedianAndError(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	calls := 0
	runner := func(_ context.Context) (int, []byte) {
		calls++
		time.Sleep(time.Duration(calls) * time.Millisecond)
		return 0, nil
	}
	rc := RunDispatchTruncated(context.Background(), 0, runner, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("rc=%d stderr=%s", rc, stderr.String())
	}
	if calls != DefaultSamples {
		t.Fatalf("calls=%d, want %d", calls, DefaultSamples)
	}
	val, err := strconv.ParseFloat(strings.TrimSpace(stdout.String()), 64)
	if err != nil || val <= 0 {
		t.Fatalf("unexpected median output %q (err=%v)", stdout.String(), err)
	}

	stdout.Reset()
	stderr.Reset()
	failRunner := func(_ context.Context) (int, []byte) {
		return 7, []byte("test failed\n")
	}
	rc = RunDispatchTruncated(context.Background(), 3, failRunner, &stdout, &stderr)
	if rc != 7 || !strings.Contains(stderr.String(), "test failed") {
		t.Fatalf("expected failure rc=7, got rc=%d stderr=%q", rc, stderr.String())
	}
}

func TestRunExecCommandPaths(t *testing.T) {
	t.Parallel()
	rc, out := runExecCommand(context.Background(), "true")
	if rc != 0 || len(out) != 0 {
		t.Fatalf("expected true rc=0, got rc=%d out=%q", rc, out)
	}
	rc, _ = runExecCommand(context.Background(), "false")
	if rc == 0 {
		t.Fatalf("expected false non-zero rc, got 0")
	}
	rc, out = runExecCommand(context.Background(), "/nonexistent-binary-slo-bench")
	if rc != 1 || len(out) == 0 {
		t.Fatalf("expected missing binary rc=1 with error message, got rc=%d out=%q", rc, out)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	var stdout, stderr bytes.Buffer
	rc = RunDispatchTruncated(canceledCtx, 1, nil, &stdout, &stderr)
	if rc == 0 {
		t.Fatalf("expected canceled default runner to fail")
	}
}
