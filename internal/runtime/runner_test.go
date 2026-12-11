package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeNodePlane struct {
	mu             sync.Mutex
	attempt        Attempt
	heartbeats     int
	renews         int
	logs           []string
	completed      *Completion
	claimErr       error
	appendErr      error
	disableRenew   bool
	failFirstRenew bool
}

func (f *fakeNodePlane) Heartbeat(context.Context, Heartbeat) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	return nil
}
func (f *fakeNodePlane) ClaimLease(context.Context, string) (Attempt, error) {
	if f.claimErr != nil {
		return Attempt{}, f.claimErr
	}
	return f.attempt, nil
}
func (f *fakeNodePlane) RenewLease(_ context.Context, _ string, fence int64) (Attempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews++
	if f.disableRenew || f.failFirstRenew {
		f.failFirstRenew = false
		return f.attempt, errors.New("renew failed")
	}
	f.attempt.FenceToken = fence
	f.attempt.LeaseExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	return f.attempt, nil
}
func (f *fakeNodePlane) AppendLogs(_ context.Context, _ string, _ int64, offset int64, messages []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.appendErr != nil {
		return f.appendErr
	}
	if offset != int64(len(f.logs)) {
		return fmt.Errorf("offset mismatch")
	}
	f.logs = append(f.logs, messages...)
	return nil
}
func (f *fakeNodePlane) CompleteAttempt(_ context.Context, _ string, _ int64, completion Completion) (Attempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	copy := completion
	f.completed = &copy
	return f.attempt, nil
}

func runnerTestPolicy() RuntimePolicy {
	return RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     100,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     5,
		OfflineLogBufferBytes: 4096,
	}
}

func newTestAttemptRunner(t *testing.T, node NodePlane, command []string) *AttemptRunner {
	t.Helper()
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Command:        command,
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestAttemptRunnerSuccessStreamsLogsAndCompletes(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'out-one\\n'; printf 'err-one\\n' >&2; sleep 0.05"})
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("exit code %d", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion %+v", node.completed)
	}
	joined := strings.Join(node.logs, "\n")
	if !strings.Contains(joined, "out-one") || !strings.Contains(joined, "err-one") {
		t.Fatalf("logs %q", joined)
	}
	if node.heartbeats < 1 || node.renews < 1 {
		t.Fatalf("heartbeats=%d renews=%d", node.heartbeats, node.renews)
	}
}

func TestAttemptRunnerTransientRenewalFailureRecovers(t *testing.T) {
	node := &fakeNodePlane{failFirstRenew: true, attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(400 * time.Millisecond).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 0.45; printf 'recovered\n'"})
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("exit code %d", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.renews < 2 || node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("renews=%d completion=%+v", node.renews, node.completed)
	}
}

func TestAttemptRunnerPropagatesNonzeroExit(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "exit 3"})
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 3 {
		t.Fatalf("exit code %d", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 3 {
		t.Fatalf("completion %+v", node.completed)
	}
}

func TestAttemptRunnerSelfFenceCancelsLongCommand(t *testing.T) {
	node := &fakeNodePlane{disableRenew: true, attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(30 * time.Millisecond).UnixMilli()}}
	// Disable renewal by racing the fence before the first ticker where practical;
	// the exact outcome is deterministic because 30ms is far below one hour and
	// the command would otherwise outlive it.
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "exec sleep 2"})
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 125 {
		t.Fatalf("exit code %d", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 125 {
		t.Fatalf("completion %+v", node.completed)
	}
}

func TestAttemptRunnerDoesNotStartFencedClaim(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(-time.Second).UnixMilli()}}
	marker := filepath.Join(t.TempDir(), "started")
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", `printf 'started' > "$1"`, "fixture", marker})
	if code, err := runner.Run(context.Background(), "att-expired"); err != nil || code != 125 {
		t.Fatalf("Run = (%d, %v); want (125, nil)", code, err)
	}
	if _, err := os.ReadFile(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired claim reached the process fixture: %v", err)
	}
}

type stalledRenewalNode struct {
	*fakeNodePlane
	renewing chan context.Context
	release  chan struct{}
}

func (n *stalledRenewalNode) RenewLease(ctx context.Context, _ string, _ int64) (Attempt, error) {
	n.renewing <- ctx
	<-n.release
	// Simulate a successful response returning after the local deadline,
	// even though the runner has cancelled the request in the meantime.
	return Attempt{LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}, nil
}

func TestAttemptRunnerFencesProcessWhileRenewalIsBlocked(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("checks the benign fixture's lifetime via procfs")
	}
	node := &stalledRenewalNode{
		fakeNodePlane: &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(400 * time.Millisecond).UnixMilli()}},
		renewing:      make(chan context.Context, 1),
		release:       make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(node.release) }) }
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pidFile := filepath.Join(t.TempDir(), "fixture.pid")
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", `printf '%s' "$$" > "$1"; exec sleep 10`, "fixture", pidFile})
	type outcome struct {
		code int
		err  error
	}
	finished := make(chan outcome, 1)
	go func() {
		code, err := runner.Run(ctx, "att-stalled")
		finished <- outcome{code, err}
	}()
	var requestCtx context.Context
	select {
	case requestCtx = <-node.renewing:
	case <-time.After(2 * time.Second):
		t.Fatal("renewal did not start")
	}
	waitClosed(t, requestCtx.Done(), "cancellation of blocked renewal")
	pid, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	processDir := filepath.Join("/proc", string(pid))
	deadline := time.Now().Add(time.Second)
	for {
		_, err := os.Stat(processDir)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("fixture still present while renewal is blocked: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	release()
	select {
	case got := <-finished:
		if got.err != nil || got.code != 125 {
			t.Fatalf("Run = (%d, %v); want (125, nil)", got.code, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not finish after releasing renewal")
	}
	if node.completed == nil || node.completed.ExitCode != 125 {
		t.Fatalf("completion = %+v; want self-fenced exit 125", node.completed)
	}
	select {
	case <-runner.fence.Fenced():
	default:
		t.Fatal("late renewal replaced the closed fence epoch")
	}
}

func TestAttemptRunnerCleanExitBeforeDeadlineWhileRenewalIsBlocked(t *testing.T) {
	node := &stalledRenewalNode{
		fakeNodePlane: &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Second).UnixMilli()}},
		renewing:      make(chan context.Context, 1),
		release:       make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(node.release) }) }
	defer release()

	exitFile := filepath.Join(t.TempDir(), "exit")
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", `while [ ! -f "$1" ]; do sleep 0.01; done`, "fixture", exitFile})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		code int
		err  error
	}
	finished := make(chan outcome, 1)
	go func() {
		code, err := runner.Run(ctx, "att-finished")
		finished <- outcome{code, err}
	}()
	select {
	case <-node.renewing:
	case <-time.After(2 * time.Second):
		t.Fatal("renewal did not start")
	}
	_, deadline, _ := runner.fence.Deadlines()
	if err := os.WriteFile(exitFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Hold the successful renewal until after the original deadline. The
	// clean process exit must disarm the watchdog without the I/O loop.
	<-time.After(time.Until(deadline) + 20*time.Millisecond)
	_, gotDeadline, armed := runner.fence.Deadlines()
	if armed || !gotDeadline.Equal(deadline) || fenceTriggered(runner.fence.Fenced()) {
		t.Fatal("clean exit did not disarm the watchdog before its deadline")
	}

	release()
	select {
	case got := <-finished:
		if got.err != nil || got.code != 0 {
			t.Fatalf("Run = (%d, %v); want (0, nil)", got.code, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not finish after releasing renewal")
	}
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion = %+v; want clean exit 0", node.completed)
	}
	if _, gotDeadline, _ := runner.fence.Deadlines(); !gotDeadline.Equal(deadline) {
		t.Fatal("late renewal changed the deadline after the process exited")
	}
}

func TestAttemptRunnerValidationAndFailures(t *testing.T) {
	if _, err := NewAttemptRunner(nil, RunnerConfig{}, nil, nil); err == nil {
		t.Fatal("expected nil node error")
	}
	policy := runnerTestPolicy()
	fence, _ := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	buf, _ := NewLogBuffer(policy.OfflineLogBufferBytes)
	bad := RunnerConfig{Policy: policy, Capacity: Capacity{CPUMillis: 1, MemoryBytes: 1, DiskBytes: 1}, AvailableSlots: 1}
	if _, err := NewAttemptRunner(&fakeNodePlane{}, bad, fence, buf); err == nil {
		t.Fatal("expected command error")
	}
	bad.Command = []string{"ok", "bad\x00arg"}
	if _, err := NewAttemptRunner(&fakeNodePlane{}, bad, fence, buf); err == nil {
		t.Fatal("expected NUL error")
	}

	node := &fakeNodePlane{claimErr: errors.New("claim failed")}
	bad.Command = []string{"/bin/sh", "-c", "true"}
	runner, err := NewAttemptRunner(node, bad, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Run(context.Background(), "att"); err == nil || !strings.Contains(err.Error(), "claim lease") {
		t.Fatalf("claim error %v", err)
	}
}

func TestLineWriterPartialAndEmptyLines(t *testing.T) {
	var lines []string
	w := &lineWriter{append: func(line string) { lines = append(lines, line) }}
	if n, err := w.Write([]byte("a\n\nb")); err != nil || n != 4 {
		t.Fatalf("write %d %v", n, err)
	}
	w.Flush()
	if strings.Join(lines, ",") != "a,b" {
		t.Fatalf("lines %#v", lines)
	}
}
