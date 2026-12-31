package runtime

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func applyArtifactTestDefaults(cfg *RunnerConfig) domain.Clock {
	if cfg.Policy == (RuntimePolicy{}) {
		cfg.Policy = runnerTestPolicy()
	}
	if cfg.Policy.ArtifactUploadTimeoutMs == 0 && cfg.Artifacts.UploadTimeout == 0 {
		cfg.Policy.ArtifactUploadTimeoutMs = 5000
	}
	if cfg.Capacity == (Capacity{}) {
		cfg.Capacity = Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20}
	}
	if cfg.AvailableSlots == 0 {
		cfg.AvailableSlots = 1
	}
	if cfg.Clock != nil {
		return cfg.Clock
	}
	return realClock{} // flake-guard:allow fallback when caller does not inject a fake clock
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
	clk := newFakeTimerClock(time.Time{})
	node := &leaseTTLNodePlane{
		attempt:  Attempt{FenceToken: 7},
		leaseTTL: time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
		clock:    clk,
	}
	var fenced atomic.Bool
	var renewsAtPrepareEnd int64
	prepareEntered := newStageBarrier()
	releasePrepare := newStageBarrier()
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		started := clk.Now()
		prepareEntered.Signal()
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-releasePrepare.ch:
		}
		node.mu.Lock()
		renewsAtPrepareEnd = int64(node.renews)
		node.mu.Unlock()
		return PreparedCommand{
			Argv:                    []string{"/bin/sh", "-c", "printf 'prepared-ok\\n'"},
			WallClockUsageStartedAt: started,
		}, nil
	}

	runner := newPrepareTestRunnerWithClock(t, node, policy, clk, prepare, func(FenceEvent) { fenced.Store(true) })
	type runRes struct {
		code int
		err  error
	}
	done := make(chan runRes, 1)
	go func() {
		code, err := runner.Run(context.Background(), "att-slow-prepare")
		done <- runRes{code: code, err: err}
	}()

	prepareEntered.Wait(t, "prepare entered")
	clk.WaitForTickers(t, 1)
	// Advance 12 ticks of 30ms (360ms > 300ms RunningLeaseTTLMs) while Prepare is blocked.
	for range 12 {
		prevRearms := clk.AfterFuncCount()
		clk.Advance(30 * time.Millisecond)
		clk.WaitForAfterFuncCount(t, prevRearms+1, "prepare lease rearm")
	}
	releasePrepare.Signal()

	res := <-done
	if res.err != nil {
		t.Fatalf("Run error: %v", res.err)
	}
	if res.code != 0 {
		t.Fatalf("exit code=%d, want 0", res.code)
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
	clk := newFakeTimerClock(time.Time{})
	node := &leaseTTLNodePlane{
		attempt:  Attempt{FenceToken: 9},
		leaseTTL: time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond,
		clock:    clk,
	}
	workDir := t.TempDir()
	startedFile := filepath.Join(workDir, "started")
	gateFile := filepath.Join(workDir, "gate")
	var fenced atomic.Bool
	prepareEntered := newStageBarrier()
	releasePrepare := newStageBarrier()
	prepare := func(ctx context.Context, _ Attempt) (PreparedCommand, error) {
		started := clk.Now()
		prepareEntered.Signal()
		select {
		case <-ctx.Done():
			return PreparedCommand{}, ctx.Err()
		case <-releasePrepare.ch:
		}
		return PreparedCommand{
			Argv:                    []string{"/bin/sh", "-c", `touch "$1"; while [ ! -f "$2" ]; do sleep 0.01; done; printf 'handoff-ok\n'`, "sh", startedFile, gateFile},
			WallClockUsageStartedAt: started,
		}, nil
	}

	runner := newPrepareTestRunnerWithClock(t, node, policy, clk, prepare, func(FenceEvent) { fenced.Store(true) })
	type runRes struct {
		code int
		err  error
	}
	done := make(chan runRes, 1)
	go func() {
		code, err := runner.Run(context.Background(), "att-handoff-gap")
		done <- runRes{code: code, err: err}
	}()

	prepareEntered.Wait(t, "prepare entered")
	clk.WaitForTickers(t, 1)
	// Advance 7 ticks of 50ms + 25ms = 375ms (83.3% of 450ms TTL) during prepare.
	for range 7 {
		prevRearms := clk.AfterFuncCount()
		clk.Advance(50 * time.Millisecond)
		clk.WaitForAfterFuncCount(t, prevRearms+1, "prepare lease rearm")
	}
	clk.Advance(25 * time.Millisecond)
	releasePrepare.Signal()

	// Wait for the workload process to start, then advance past the 400ms initial
	// fence deadline and verify renewal continues seamlessly during execution.
	waitForCondition(t, harnessWaitTimeout, func() bool {
		_, err := os.Stat(startedFile)
		return err == nil
	}, "handoff child started")
	for range 2 {
		prevRearms := clk.AfterFuncCount()
		clk.Advance(50 * time.Millisecond)
		clk.WaitForAfterFuncCount(t, prevRearms+1, "execution lease rearm")
	}
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}

	res := <-done
	if res.err != nil {
		t.Fatalf("Run error: %v", res.err)
	}
	if res.code != 0 {
		t.Fatalf("exit code=%d, want 0", res.code)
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
