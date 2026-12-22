package runtime

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type leaseTTLNodePlane struct {
	fakeNodePlane
	leaseTTL             time.Duration
	completeStarted      atomic.Bool
	renewAfterComplete   atomic.Bool
	renewsBeforeComplete atomic.Int64
}

func (n *leaseTTLNodePlane) ClaimLease(ctx context.Context, attemptID string) (Attempt, error) {
	att, err := n.fakeNodePlane.ClaimLease(ctx, attemptID)
	if err != nil {
		return Attempt{}, err
	}
	att.LeaseExpiresAtMs = time.Now().Add(n.leaseTTL).UnixMilli()
	return att, nil
}

func (n *leaseTTLNodePlane) RenewLease(ctx context.Context, attemptID string, fence int64) (Attempt, error) {
	if n.completeStarted.Load() {
		n.renewAfterComplete.Store(true)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.renews++
	if !n.completeStarted.Load() {
		n.renewsBeforeComplete.Add(1)
	}
	if n.disableRenew {
		return n.attempt, errors.New("renew failed")
	}
	if n.renewErr != nil {
		return n.attempt, n.renewErr
	}
	n.attempt.FenceToken = fence
	n.attempt.LeaseExpiresAtMs = time.Now().Add(n.leaseTTL).UnixMilli()
	if n.cancelAfterRenew > 0 && n.renews >= n.cancelAfterRenew {
		n.attempt.CancelRequested = true
	}
	return n.attempt, nil
}

func (n *leaseTTLNodePlane) CompleteAttempt(ctx context.Context, attemptID string, fence int64, completion Completion) (Attempt, error) {
	n.completeStarted.Store(true)
	return n.fakeNodePlane.CompleteAttempt(ctx, attemptID, fence, completion)
}

func newPrepareTestRunner(t *testing.T, node NodePlane, policy RuntimePolicy, prepare PrepareCommand, onFence func(FenceEvent)) *AttemptRunner {
	t.Helper()
	if onFence == nil {
		onFence = func(FenceEvent) {}
	}
	fence, err := NewSelfFence(policy, realClock{}, onFence)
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
		Prepare:        prepare,
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestAttemptRunnerSlowPrepareExceedingLeaseTTLRenewsAndCompletes(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   30,
		AcceptTTLMs:           200,
		RunningLeaseTTLMs:     300,
		ReaperIntervalMs:      30,
		FailoverBudgetMs:      30,
		SelfFenceMarginMs:     30,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 7}},
		leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
	}
	var fenced atomic.Bool
	var renewsAtPrepareEnd int64
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		started := time.Now()
		// Sleep longer than RunningLeaseTTLMs (300ms) so multiple renewals must occur during Prepare.
		timer := time.NewTimer(360 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-timer.C:
		}
		node.mu.Lock()
		renewsAtPrepareEnd = int64(node.renews)
		node.mu.Unlock()
		return PreparedCommand{
			Argv:                    []string{"/bin/sh", "-c", "printf 'prepared-ok\\n'"},
			WallClockUsageStartedAt: started,
		}, nil
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, func(FenceEvent) { fenced.Store(true) })
	code, err := runner.Run(context.Background(), "att-slow-prepare")
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code=%d, want 0", code)
	}
	if fenced.Load() {
		t.Fatal("self-fence fired during slow healthy preparation")
	}
	if renewsAtPrepareEnd < 3 {
		t.Fatalf("renews during prepare=%d, want >= 3", renewsAtPrepareEnd)
	}
	if node.renewAfterComplete.Load() {
		t.Fatal("RenewLease was called after CompleteAttempt started")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion=%+v, want exit 0", node.completed)
	}
}

// TestAttemptRunnerPrepareNearFenceWindowHandsOffWithoutRenewalGap verifies the
// 36-39s prepare under a 45s lease / 5s margin / 5s heartbeat ratio (scaled 100x
// to 370ms / 450ms / 50ms / 50ms): without unified supervision across prepare,
// the runner would self-fence at 400ms before the first 50ms execution tick.
func TestAttemptRunnerPrepareNearFenceWindowHandsOffWithoutRenewalGap(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   50,
		AcceptTTLMs:           200,
		RunningLeaseTTLMs:     450,
		ReaperIntervalMs:      50,
		FailoverBudgetMs:      150,
		SelfFenceMarginMs:     50,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 9}},
		leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
	}
	var fenced atomic.Bool
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		started := time.Now()
		// 375ms is 37.5s/45s (83.3% of TTL, inside the 36-39s window).
		timer := time.NewTimer(375 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-timer.C:
		}
		return PreparedCommand{
			// Run past the 400ms initial fence deadline and past the first post-start tick.
			Argv:                    []string{"/bin/sh", "-c", "sleep 0.08; printf 'handoff-ok\\n'"},
			WallClockUsageStartedAt: started,
		}, nil
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, func(FenceEvent) { fenced.Store(true) })
	code, err := runner.Run(context.Background(), "att-handoff-gap")
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code=%d, want 0", code)
	}
	if fenced.Load() {
		t.Fatal("self-fence fired across prepare-to-execution handoff")
	}
	if node.renewAfterComplete.Load() {
		t.Fatal("RenewLease was called after CompleteAttempt started")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.renews < 6 {
		t.Fatalf("renews=%d, want >= 6 across prepare and execution", node.renews)
	}
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion=%+v, want exit 0", node.completed)
	}
}

func TestAttemptRunnerCancelRequestedDuringPrepareAbortsPromptly(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     200,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     15,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt:          Attempt{FenceToken: 11},
			cancelAfterRenew: 1,
		},
		leaseTTL: time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
	}
	marker := filepath.Join(t.TempDir(), "should-not-start")
	var cleanupCalled atomic.Bool
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		started := time.Now()
		select {
		case <-ctx.Done():
			cleanupCalled.Store(true)
			return PreparedCommand{}, &measuredPreparationError{startedAt: started, err: ctx.Err()}
		case <-time.After(2 * time.Second):
			return PreparedCommand{
				Argv:                    []string{"sh", "-c", `printf started > "$1"`, "sh", marker},
				WallClockUsageStartedAt: started,
			}, nil
		}
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, nil)
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-cancel-prepare")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if code != 125 {
		t.Fatalf("exit code=%d, want 125", code)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("cancellation during prepare took %s, want prompt abort", elapsed)
	}
	if !cleanupCalled.Load() {
		t.Fatal("expected prepare context cancellation to run cleanup path")
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("workload started despite cancellation during prepare, statErr=%v", statErr)
	}
	if node.renewAfterComplete.Load() {
		t.Fatal("RenewLease was called after CompleteAttempt started")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 125 || node.completed.OutcomeClass == nil || *node.completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
		t.Fatalf("completion=%+v, want cancelled exit 125", node.completed)
	}
	if node.completed.CompletionID != "att-cancel-prepare:cancel" {
		t.Fatalf("completion_id=%q, want att-cancel-prepare:cancel", node.completed.CompletionID)
	}
}

func TestAttemptRunnerUnreachableControlPlaneDuringPrepareSelfFences(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     90,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     20,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt:      Attempt{FenceToken: 13},
			disableRenew: true,
		},
		leaseTTL: time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
	}
	marker := filepath.Join(t.TempDir(), "should-not-start")
	var fenced atomic.Bool
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-time.After(2 * time.Second):
			return PreparedCommand{Argv: []string{"sh", "-c", `printf started > "$1"`, "sh", marker}}, nil
		}
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, func(FenceEvent) { fenced.Store(true) })
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-fence-prepare")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Run error=%v, want nil on self-fence", err)
	}
	if code != 125 {
		t.Fatalf("exit code=%d, want 125", code)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("self-fence during prepare took %s, want abort near ttl-margin (70ms)", elapsed)
	}
	if !fenced.Load() {
		t.Fatal("expected SelfFence callback to fire")
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("workload started after self-fence, statErr=%v", statErr)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed != nil {
		t.Fatalf("self-fenced prepare must not call CompleteAttempt, got %+v", node.completed)
	}
}

func TestAttemptRunnerLeaseConflictDuringPrepareAbortsWithoutComplete(t *testing.T) {
	policy := runnerTestPolicy()
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt:  Attempt{FenceToken: 15},
			renewErr: &APIError{Status: http.StatusConflict},
		},
		leaseTTL: time.Hour,
	}
	var mu sync.Mutex
	var workloadStarted bool
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-time.After(2 * time.Second):
			mu.Lock()
			workloadStarted = true
			mu.Unlock()
			return PreparedCommand{Argv: []string{"/bin/sh", "-c", "true"}}, nil
		}
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, nil)
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-conflict-prepare")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Run error=%v, want nil on lease conflict", err)
	}
	if code != 125 {
		t.Fatalf("exit code=%d, want 125", code)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("lease conflict during prepare took %s, want prompt abort", elapsed)
	}
	mu.Lock()
	startedFlag := workloadStarted
	mu.Unlock()
	if startedFlag {
		t.Fatal("workload must not start after lease conflict during prepare")
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed != nil {
		t.Fatalf("lease conflict during prepare must not call CompleteAttempt, got %+v", node.completed)
	}
}

type hangingRenewNodePlane struct {
	leaseTTLNodePlane
	renewStarted   chan struct{}
	renewStartOnce sync.Once
	inFlight       atomic.Int64
	maxInFlight    atomic.Int64
	renewCancelled atomic.Bool
}

func (n *hangingRenewNodePlane) RenewLease(ctx context.Context, _ string, _ int64) (Attempt, error) {
	cur := n.inFlight.Add(1)
	for {
		prev := n.maxInFlight.Load()
		if cur <= prev || n.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer n.inFlight.Add(-1)

	n.renewStartOnce.Do(func() { close(n.renewStarted) })
	<-ctx.Done()
	n.renewCancelled.Store(true)
	return Attempt{}, ctx.Err()
}

func TestAttemptRunnerWaitForCommandHandlesExitWhileRenewLeaseHangs(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   15,
		AcceptTTLMs:           1000,
		RunningLeaseTTLMs:     3000,
		ReaperIntervalMs:      50,
		FailoverBudgetMs:      100,
		SelfFenceMarginMs:     50,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &hangingRenewNodePlane{
		leaseTTLNodePlane: leaseTTLNodePlane{
			fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 21}},
			leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
		},
		renewStarted: make(chan struct{}),
	}
	// Run a command long enough for the first lease renewal tick to enter and
	// hang, then exit cleanly well before the lease TTL.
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
		Command:        []string{"/bin/sh", "-c", "sleep 0.06; printf 'done-while-renew-hung\\n'"},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	code, err := runner.Run(context.Background(), "att-exit-hanging-renew")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code=%d, want 0", code)
	}
	select {
	case <-node.renewStarted:
	default:
		t.Fatal("expected RenewLease to have been entered while command was running")
	}
	if !node.renewCancelled.Load() {
		t.Fatal("expected hanging RenewLease context to be cancelled on command exit")
	}
	if got := node.maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent RenewLease calls=%d, want 1", got)
	}
	if elapsed > time.Second {
		t.Fatalf("command exit blocked by hanging RenewLease: took %s", elapsed)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completion=%+v, want exit 0", node.completed)
	}
}

func TestAttemptRunnerWaitForCommandHandlesTimeoutWhileRenewLeaseHangs(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   15,
		AcceptTTLMs:           1000,
		RunningLeaseTTLMs:     3000,
		ReaperIntervalMs:      50,
		FailoverBudgetMs:      100,
		SelfFenceMarginMs:     50,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &hangingRenewNodePlane{
		leaseTTLNodePlane: leaseTTLNodePlane{
			fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 22}},
			leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
		},
		renewStarted: make(chan struct{}),
	}
	prepare := func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		return PreparedCommand{
			Argv:                    []string{"/bin/sh", "-c", "sleep 5"},
			Timeout:                 60 * time.Millisecond,
			WallClockUsageStartedAt: time.Now(),
		}, nil
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, nil)
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-timeout-hanging-renew")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if code != 124 {
		t.Fatalf("exit code=%d, want 124 (timed out)", code)
	}
	select {
	case <-node.renewStarted:
	default:
		t.Fatal("expected RenewLease to have been entered while command was running")
	}
	if !node.renewCancelled.Load() {
		t.Fatal("expected hanging RenewLease context to be cancelled on execution timeout")
	}
	if got := node.maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent RenewLease calls=%d, want 1", got)
	}
	if elapsed > time.Second {
		t.Fatalf("execution timeout blocked by hanging RenewLease: took %s", elapsed)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 124 || node.completed.OutcomeClass == nil || *node.completed.OutcomeClass != string(domain.OutcomeClassTimedOut) {
		t.Fatalf("completion=%+v, want timed_out exit 124", node.completed)
	}
}
