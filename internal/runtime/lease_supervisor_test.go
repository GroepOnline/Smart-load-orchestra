package runtime

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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
	fencedCh := make(chan struct{})
	var fenceOnce sync.Once
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-time.After(2 * time.Second):
			return PreparedCommand{Argv: []string{"sh", "-c", `printf started > "$1"`, "sh", marker}}, nil
		}
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, func(FenceEvent) { fenceOnce.Do(func() { close(fencedCh) }) })
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-fence-prepare")
	elapsed := time.Since(started)
	if code != 125 || err != nil {
		t.Fatalf("Run code=%d err=%v, want 125 nil on self-fence", code, err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("self-fence during prepare took %s, want abort near ttl-margin (70ms)", elapsed)
	}
	select {
	case <-fencedCh:
	case <-time.After(time.Second):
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

func TestAttemptRunnerCancelRequestedDuringGitPrepareKillsProcessGroupAndCompletesCancel(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("requires Unix process groups")
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	fakeDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "git-child.pid")
	script := "#!/bin/sh\ncase \" $* \" in\n *' fetch '*)\n  sleep 30 &\n  printf '%s\\n' \"$!\" > '" + pidFile + "'\n  wait\n  ;;\nesac\nexit 0\n"
	if err := os.WriteFile(filepath.Join(fakeDir, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         "file://" + t.TempDir(),
		MaterializeTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("c", 40)
	impact := validPrepareImpact(sha, sha, "true")
	prepare, err := NewJobImpactPrepareCommand(&fakeAttemptJobPlane{job: AttemptJob{JobID: "job_git_cancel", Impact: impact}}, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	policy := RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     300,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     20,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &leaseTTLNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt: Attempt{ID: "att-cancel-git-prepare", JobID: "job_git_cancel", FenceToken: 17},
		},
		leaseTTL: time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, nil)
	type runResult struct {
		code int
		err  error
	}
	resCh := make(chan runResult, 1)
	go func() {
		code, runErr := runner.Run(context.Background(), "att-cancel-git-prepare")
		resCh <- runResult{code: code, err: runErr}
	}()

	childPID := waitForPIDFile(t, pidFile, 3*time.Second)
	t.Cleanup(func() { _ = syscall.Kill(childPID, syscall.SIGKILL) })

	node.mu.Lock()
	node.cancelAfterRenew = 1
	node.mu.Unlock()

	var res runResult
	select {
	case res = <-resCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Run to abort git prepare on CancelRequested")
	}
	if res.err != nil {
		t.Fatalf("Run error=%v, want nil", res.err)
	}
	if res.code != 125 {
		t.Fatalf("exit code=%d, want 125", res.code)
	}
	assertProcessGone(t, childPID)
	entries, readErr := os.ReadDir(workspaceRoot)
	if readErr != nil || len(entries) != 0 {
		t.Fatalf("cancelled git prepare leaked workspace: %v, %v", entries, readErr)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.CompletionID != "att-cancel-git-prepare:cancel" || node.completed.OutcomeClass == nil || *node.completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
		t.Fatalf("completion=%+v, want cancelled :cancel completion", node.completed)
	}
}

type scriptedCompleteNodePlane struct {
	leaseTTLNodePlane
	completeErrs  []error
	completeCalls atomic.Int64
}

func (n *scriptedCompleteNodePlane) CompleteAttempt(ctx context.Context, attemptID string, fence int64, completion Completion) (Attempt, error) {
	idx := int(n.completeCalls.Add(1) - 1)
	if idx < len(n.completeErrs) && n.completeErrs[idx] != nil {
		return Attempt{}, n.completeErrs[idx]
	}
	return n.leaseTTLNodePlane.CompleteAttempt(ctx, attemptID, fence, completion)
}

func TestCompleteStartFailureRetriesTransientAndIdempotencyConflictUntilSuccess(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   15,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     500,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     20,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	node := &scriptedCompleteNodePlane{
		leaseTTLNodePlane: leaseTTLNodePlane{
			fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 21}},
			leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
		},
		completeErrs: []error{
			errors.New("temporary transport failure"),
			&APIError{Status: http.StatusConflict, Problem: Problem{Code: "ERR_IDEMPOTENCY_CONFLICT"}},
		},
	}
	prepareErr := errors.New("freshness check failed")
	prepare := func(context.Context, Attempt) (PreparedCommand, error) {
		return PreparedCommand{}, prepareErr
	}

	runner := newPrepareTestRunner(t, node, policy, prepare, nil)
	code, err := runner.Run(context.Background(), "att-start-retry")
	if code != 126 {
		t.Fatalf("exit code=%d, want 126", code)
	}
	if !errors.Is(err, prepareErr) || strings.Contains(err.Error(), "complete attempt") {
		t.Fatalf("Run err=%v, want original prepareErr without complete attempt failure", err)
	}
	if calls := node.completeCalls.Load(); calls != 3 {
		t.Fatalf("CompleteAttempt calls=%d, want 3 (transport err + idempotency conflict + success)", calls)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.CompletionID != "att-start-retry:start" || node.completed.ExitCode != 126 {
		t.Fatalf("completion=%+v, want :start exit 126", node.completed)
	}
}

func TestCompleteStartFailureStopsOnFenceExpiryAndLeaseConflict(t *testing.T) {
	t.Run("stops on fence expiry", func(t *testing.T) {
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
		node := &scriptedCompleteNodePlane{
			leaseTTLNodePlane: leaseTTLNodePlane{
				fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 22}},
				leaseTTL:      time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
			},
			completeErrs: []error{
				errors.New("transport err 1"),
				errors.New("transport err 2"),
				errors.New("transport err 3"),
				errors.New("transport err 4"),
				errors.New("transport err 5"),
			},
		}
		var fenced atomic.Bool
		var callsAtFence atomic.Int64
		fencedCh := make(chan struct{})
		prepare := func(context.Context, Attempt) (PreparedCommand, error) {
			return PreparedCommand{}, errors.New("prepare failed")
		}
		runner := newPrepareTestRunner(t, node, policy, prepare, func(FenceEvent) {
			callsAtFence.Store(node.completeCalls.Load())
			fenced.Store(true)
			close(fencedCh)
		})
		code, err := runner.Run(context.Background(), "att-start-fence-expiry")
		if code != 125 || err != nil {
			t.Fatalf("Run code=%d err=%v, want 125 nil on fence expiry", code, err)
		}
		select {
		case <-fencedCh:
		case <-time.After(time.Second):
			t.Fatal("expected SelfFence callback to run")
		}
		if !fenced.Load() {
			t.Fatal("expected SelfFence to fire")
		}
		baseline := callsAtFence.Load()
		if baseline < 1 {
			t.Fatalf("CompleteAttempt calls=%d, want >= 1 before fence fired", baseline)
		}
		if afterRun := node.completeCalls.Load(); afterRun != baseline {
			t.Fatalf("CompleteAttempt called between SelfFence and Run return: atFence=%d afterRun=%d", baseline, afterRun)
		}
		time.Sleep(50 * time.Millisecond)
		if finalCalls := node.completeCalls.Load(); finalCalls != baseline {
			t.Fatalf("CompleteAttempt called after SelfFence fired: atFence=%d final=%d", baseline, finalCalls)
		}
	})

	t.Run("does not retry 409 lease conflict", func(t *testing.T) {
		policy := runnerTestPolicy()
		leaseErr := &APIError{Status: http.StatusConflict, Problem: Problem{Code: "ERR_FENCE_MISMATCH"}}
		node := &scriptedCompleteNodePlane{
			leaseTTLNodePlane: leaseTTLNodePlane{
				fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 23}},
				leaseTTL:      time.Hour,
			},
			completeErrs: []error{leaseErr},
		}
		prepare := func(context.Context, Attempt) (PreparedCommand, error) {
			return PreparedCommand{}, errors.New("prepare failed")
		}
		runner := newPrepareTestRunner(t, node, policy, prepare, nil)
		code, err := runner.Run(context.Background(), "att-start-lease-conflict")
		if code != 126 {
			t.Fatalf("Run code=%d, want 126", code)
		}
		if !errors.Is(err, leaseErr) {
			t.Fatalf("Run err=%v, want wrapped lease conflict", err)
		}
		if calls := node.completeCalls.Load(); calls != 1 {
			t.Fatalf("CompleteAttempt calls=%d, want 1 (no retry after 409 lease conflict)", calls)
		}
	})
}

type blockingCompleteNodePlane struct {
	fakeNodePlane
	firstCall chan struct{}
	calls     atomic.Int64
	err       error
}

func (n *blockingCompleteNodePlane) CompleteAttempt(context.Context, string, int64, Completion) (Attempt, error) {
	if n.calls.Add(1) == 1 {
		close(n.firstCall)
	}
	return Attempt{}, n.err
}

func TestCompleteBeforeStartWithRetryReturnsContextErrOnCancelDuringWait(t *testing.T) {
	transientErr := errors.New("temporary transport failure")
	node := &blockingCompleteNodePlane{
		firstCall: make(chan struct{}),
		err:       transientErr,
	}
	policy := runnerTestPolicy()
	policy.HeartbeatIntervalMs = 500
	policy.AcceptTTLMs = 600
	policy.RunningLeaseTTLMs = 2000
	prepare := func(context.Context, Attempt) (PreparedCommand, error) {
		return PreparedCommand{}, errors.New("unused")
	}
	runner := newPrepareTestRunner(t, node, policy, prepare, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fenceEpoch := make(chan struct{})

	type result struct {
		fenced bool
		err    error
	}
	resCh := make(chan result, 1)
	go func() {
		fenced, err := runner.completeBeforeStartWithRetry(ctx, "att-retry-cancel", 7, fenceEpoch, Completion{CompletionID: "att-retry-cancel:start"})
		resCh <- result{fenced: fenced, err: err}
	}()

	select {
	case <-node.firstCall:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial CompleteAttempt call")
	}
	cancel()

	var res result
	select {
	case res = <-resCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for completeBeforeStartWithRetry to return after cancellation")
	}
	if res.fenced {
		t.Fatal("expected fenced=false when cancelled by caller context")
	}
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("err=%v, want context.Canceled", res.err)
	}
	if errors.Is(res.err, transientErr) {
		t.Fatalf("err=%v, must not return earlier transient error after context cancellation", res.err)
	}
	if calls := node.calls.Load(); calls != 1 {
		t.Fatalf("CompleteAttempt calls=%d, want 1", calls)
	}
}

func TestAttemptLeaseSupervisorLeaseContextIgnoresCancelRequestedAndCancelsOnLeaseLoss(t *testing.T) {
	fenceEpoch := make(chan struct{})
	sup := &attemptLeaseSupervisor{
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state:             leaseSupervisorState{fenceEpoch: fenceEpoch},
	}

	leaseCtx, leaseCancel := sup.LeaseContext(context.Background())
	defer leaseCancel()

	sup.markCancelRequested(fenceEpoch)
	select {
	case <-leaseCtx.Done():
		t.Fatal("LeaseContext must not cancel on CancelRequested")
	case <-time.After(30 * time.Millisecond):
	}

	sup.markLeaseLost(fenceEpoch)
	select {
	case <-leaseCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("LeaseContext did not cancel on LeaseLost")
	}
}

func TestAttemptLeaseSupervisorStopClosesLeaseLostChanWhenFenceFiredAfterLoopExit(t *testing.T) {
	fenceEpoch := make(chan struct{})
	done := make(chan struct{})
	close(done)
	sup := &attemptLeaseSupervisor{
		loopCancel:        func() {},
		done:              done,
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state:             leaseSupervisorState{fenceEpoch: fenceEpoch},
	}

	leaseCtx, leaseCancel := sup.LeaseContext(context.Background())
	defer leaseCancel()

	close(fenceEpoch)

	state := sup.Stop()
	if !state.leaseLost {
		t.Fatal("Stop() must report leaseLost=true when fenceEpoch fired after loop exit")
	}

	select {
	case <-leaseCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("LeaseContext was not cancelled when Stop() observed fence firing after loop exit")
	}

	state2 := sup.Stop()
	if !state2.leaseLost {
		t.Fatal("second Stop() must still report leaseLost=true")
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
