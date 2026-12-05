package runtime

import (
	"context"
	"errors"
	"fmt"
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
		NodeMaxResponseBytes:  65536,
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
	node := &fakeNodePlane{failFirstRenew: true, attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(80 * time.Millisecond).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 0.07; printf 'recovered\n'"})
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
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 2"})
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

func TestAttemptRunnerFlushFailurePreservesCommandExitCode(t *testing.T) {
	node := &fakeNodePlane{appendErr: errors.New("log plane unavailable"), attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'lost-in-transit\n'; exit 0"})
	code, err := runner.Run(context.Background(), "att-test")
	if err == nil || !strings.Contains(err.Error(), "flush logs") {
		t.Fatalf("flush error=%v", err)
	}
	if code != 0 {
		t.Fatalf("exit code %d, want command exit 0", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion %+v, want exit code 0", node.completed)
	}
}

func TestWaitForCommandStopsLeaseMutationsAfterFence(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "true"})
	done := make(chan error, 1)
	fenceEpoch := make(chan struct{})
	resultCh := make(chan attemptWaitResult, 1)
	go func() {
		resultCh <- runner.waitForCommand(context.Background(), func() {}, "att-test", 7, Heartbeat{Capacity: Capacity{CPUMillis: 1, MemoryBytes: 1}, AvailableSlots: 1}, done, fenceEpoch, time.Now().Add(time.Hour).UnixMilli())
	}()
	close(fenceEpoch)
	time.Sleep(3 * time.Duration(runner.cfg.Policy.HeartbeatIntervalMs) * time.Millisecond)
	done <- nil
	result := <-resultCh
	if !result.cancelledByFence {
		t.Fatal("fence cancellation not recorded")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.heartbeats != 0 || node.renews != 0 || len(node.logs) != 0 {
		t.Fatalf("post-fence mutations heartbeats=%d renews=%d logs=%d", node.heartbeats, node.renews, len(node.logs))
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
