package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeNodePlane struct {
	mu                                   sync.Mutex
	attempt                              Attempt
	heartbeats, renews                   int
	logs                                 []string
	completed                            *Completion
	claimErr, appendErr, renewErr        error
	disableRenew, preserveEmptyIsolation bool
	cancelAfterRenew                     int
	cancelAfterLog                       string
}

func (f *fakeNodePlane) hasLogLocked(want string) bool {
	for _, line := range f.logs {
		if strings.Contains(line, want) {
			return true
		}
	}
	return false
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
	att := f.attempt
	if att.IsolationClass == "" && !f.preserveEmptyIsolation {
		att.IsolationClass = "process"
	}
	return att, nil
}
func (f *fakeNodePlane) RenewLease(_ context.Context, _ string, fence int64) (Attempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews++
	if f.disableRenew {
		return f.attempt, errors.New("renew failed")
	}
	if f.renewErr != nil {
		return f.attempt, f.renewErr
	}
	f.attempt.FenceToken = fence
	f.attempt.LeaseExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	if f.cancelAfterRenew > 0 && f.renews >= f.cancelAfterRenew && (f.cancelAfterLog == "" || f.hasLogLocked(f.cancelAfterLog)) {
		f.attempt.CancelRequested = true
	}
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
		OutputDrainTimeoutMs:  100,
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
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), EstimatedUnits: 3}}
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
	if node.completed == nil || node.completed.ExitCode != 0 || node.completed.MeasuredUsage != nil || node.completed.MeasuredDurationMS != nil || node.completed.LogComplete == nil || !*node.completed.LogComplete {
		t.Fatalf("completion %+v", node.completed)
	}
	wantDigest, err := digestExecutor("/bin/sh")
	if err != nil {
		t.Fatal(err)
	}
	if node.completed.ExecutorDigest == nil || *node.completed.ExecutorDigest != *wantDigest {
		t.Fatalf("executor digest=%v, want %s", node.completed.ExecutorDigest, *wantDigest)
	}
	joined := strings.Join(node.logs, "\n")
	if !strings.Contains(joined, "out-one") || !strings.Contains(joined, "err-one") {
		t.Fatalf("logs %q", joined)
	}
	if node.heartbeats < 1 || node.renews < 1 {
		t.Fatalf("heartbeats=%d renews=%d", node.heartbeats, node.renews)
	}
}

type orderedNodePlane struct {
	fakeNodePlane
	events []string
}

func (f *orderedNodePlane) Heartbeat(ctx context.Context, hb Heartbeat) error {
	f.mu.Lock()
	f.events = append(f.events, "heartbeat")
	f.mu.Unlock()
	return f.fakeNodePlane.Heartbeat(ctx, hb)
}

func (f *orderedNodePlane) RenewLease(ctx context.Context, attemptID string, fence int64) (Attempt, error) {
	f.mu.Lock()
	f.events = append(f.events, "renew")
	f.mu.Unlock()
	return f.fakeNodePlane.RenewLease(ctx, attemptID, fence)
}

func TestAttemptRunnerRenewsLeaseBeforeHeartbeatWork(t *testing.T) {
	node := &orderedNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 0.05"})
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil || code != 0 {
		t.Fatalf("run code=%d err=%v", code, err)
	}
	node.mu.Lock()
	events := append([]string(nil), node.events...)
	node.mu.Unlock()
	firstRenew, secondHeartbeat, heartbeats := -1, -1, 0
	for i, event := range events {
		if event == "renew" && firstRenew < 0 {
			firstRenew = i
		}
		if event == "heartbeat" {
			heartbeats++
			if heartbeats == 2 {
				secondHeartbeat = i
			}
		}
	}
	if firstRenew < 0 || secondHeartbeat < 0 {
		t.Fatalf("events=%v, want post-claim heartbeat and renewal", events)
	}
	if firstRenew > secondHeartbeat {
		t.Fatalf("events=%v, renewal must precede post-claim heartbeat work so heartbeat latency cannot consume the lease", events)
	}
}

func TestRetryableNodeErrTreatsOnlyIdempotencyInflightConflictAsTransient(t *testing.T) {
	inflight := &APIError{Status: http.StatusConflict, Problem: Problem{Code: "ERR_IDEMPOTENCY_CONFLICT"}}
	if !retryableNodeErr(inflight) {
		t.Fatal("idempotency inflight conflict must be retryable while the first completion response is pending")
	}
	if leaseConflict(inflight) {
		t.Fatal("idempotency inflight conflict must not be treated as a terminal lease conflict")
	}
	stateConflict := &APIError{Status: http.StatusConflict, Problem: Problem{Code: "ERR_STATE_CONFLICT"}}
	if retryableNodeErr(stateConflict) {
		t.Fatal("ordinary state conflict must remain authoritative")
	}
	if !leaseConflict(stateConflict) {
		t.Fatal("ordinary state conflict must be treated as a terminal lease conflict")
	}
}

func TestRunnerLogCompleteEvidenceRules(t *testing.T) {
	clean := LogStats{CapacityBytes: 4096}
	permanentFlush := &APIError{Status: http.StatusConflict}
	for _, tc := range []struct {
		name     string
		waitErr  error
		flushErr error
		stats    LogStats
		want     bool
	}{
		{name: "clean accepted logs", stats: clean, want: true},
		{name: "buffer drop", stats: LogStats{CapacityBytes: 4096, DroppedBytes: 1, DroppedChunks: 1}, want: false},
		{name: "permanent flush failure", flushErr: permanentFlush, stats: clean, want: false},
		{name: "copy loss", waitErr: errCommandOutputCopy, stats: clean, want: false},
		{name: "drain deadline", waitErr: errOutputDrainDeadline, stats: clean, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := runnerLogComplete(tc.waitErr, tc.flushErr, tc.stats); got != tc.want {
				t.Fatalf("runnerLogComplete=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestAttemptRunnerBufferDropReportsIncompleteLogs(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'kept\n'"})
	runner.logbuf.Append(make([]byte, runner.cfg.Policy.OfflineLogBufferBytes+1))
	code, err := runner.Run(context.Background(), "att-test")
	if err != nil || code != 0 {
		t.Fatalf("run code=%d err=%v", code, err)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.LogComplete == nil || *node.completed.LogComplete {
		t.Fatalf("completion %+v, want exact log_complete=false", node.completed)
	}
}

func TestAttemptRunnerPermanentFlushFailureReportsIncompleteLogs(t *testing.T) {
	flushErr := &APIError{Status: http.StatusUnprocessableEntity}
	node := &fakeNodePlane{appendErr: flushErr, attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'lost\n'"})
	code, err := runner.Run(context.Background(), "att-test")
	if code != 0 {
		t.Fatalf("exit code %d", code)
	}
	if err == nil || !strings.Contains(err.Error(), "flush logs") {
		t.Fatalf("run err=%v, want flush failure", err)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.LogComplete == nil || *node.completed.LogComplete {
		t.Fatalf("completion %+v, want exact log_complete=false", node.completed)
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

func TestAttemptRunnerPostStartSetupFailureCompletesAttempt(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 5"})
	runCtx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(runCtx, "/bin/sh", "-c", "sleep 5")
	configureProcessGroup(cmd)
	cmd.Cancel = func() error { return killProcessGroup(cmd) }
	pipes, err := newCommandOutputPipes()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = pipes.stdoutWriter
	cmd.Stderr = pipes.stderrWriter
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	fenceEpoch := runner.fence.Arm(time.Now().Add(time.Hour).UnixMilli())
	defer runner.fence.Disarm()

	cancel()
	_ = cmd.Wait()
	pipes.closeFiles()
	code, err := runner.completeStartFailure(context.Background(), "att-startfail", 7, fenceEpoch, fmt.Errorf("%w: close writers failed", errCommandOutputCopy), time.Time{})
	if code != 126 {
		t.Fatalf("exit code %d; want 126", code)
	}
	if err == nil || !strings.Contains(err.Error(), "close writers failed") {
		t.Fatalf("error %v; want close failure", err)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 126 || node.completed.CompletionID != "att-startfail:start" || node.completed.MeasuredUsage == nil || *node.completed.MeasuredUsage != 0 || node.completed.LogComplete == nil || *node.completed.LogComplete {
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
	if node.completed != nil {
		t.Fatalf("self-fenced completion must not be reported, got %+v", node.completed)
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

func TestAttemptRunnerSelfFenceStopsHeartbeatAndRenew(t *testing.T) {
	var heartbeats atomic.Int64
	var renews atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			heartbeats.Add(1)
			w.WriteHeader(http.StatusAccepted)
		case strings.HasSuffix(r.URL.Path, "/lease/renew"):
			renews.Add(1)
			_ = json.NewEncoder(w).Encode(Attempt{
				ID:               "att-fence",
				SchemaVersion:    "v1",
				Revision:         2,
				CreatedAt:        "2026-01-01T00:00:00Z",
				UpdatedAt:        "2026-01-01T00:00:00Z",
				JobID:            "job-1",
				SystemID:         "sys-1",
				FenceToken:       7,
				LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
				HandoffMode:      "process",
				IsolationClass:   "process",
				EstimatedUnits:   1,
				State:            "RUNNING",
			})
		case strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	policy := runnerTestPolicy()
	policy.HeartbeatIntervalMs = 200
	policy.RunningLeaseTTLMs = 610
	policy.AcceptTTLMs = 210
	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys-1",
		Token:            "test-token",
		Version:          "1.0.0",
		MaxResponseBytes: policy.OfflineLogBufferBytes,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	defer fence.Disarm()
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	cap := Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20}
	runner, err := NewAttemptRunner(client, RunnerConfig{
		Policy:         policy,
		Capacity:       cap,
		AvailableSlots: 1,
		Command:        []string{"/bin/sh", "-c", "sleep 2"},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	fenceEpoch := fence.Arm(time.Now().Add(10 * time.Millisecond).UnixMilli())
	done := make(chan commandWaitResult, 1)
	var cancelOnce sync.Once
	cancel := func() {
		cancelOnce.Do(func() {
			go func() {
				time.Sleep(90 * time.Millisecond)
				done <- commandWaitResult{err: errors.New("killed after fence")}
			}()
		})
	}
	hb := Heartbeat{Capacity: cap, AvailableSlots: 1}
	pipes, err := newCommandOutputPipes()
	if err != nil {
		t.Fatal(err)
	}
	defer pipes.closeFiles()
	supervisor := runner.startLeaseSupervisor(context.Background(), "att-fence", 7, hb, fenceEpoch)
	res := finalizeSupervisedWait(supervisor, runner.waitForSupervisedCommand(context.Background(), cancel, done, pipes, supervisor, nil, time.Time{}))
	supervisor.Stop()
	if !res.cancelledByFence {
		t.Fatalf("expected cancelledByFence=true, got %+v", res)
	}
	if got := heartbeats.Load(); got != 0 {
		t.Fatalf("expected 0 heartbeats after self-fence, got %d", got)
	}
	if got := renews.Load(); got != 0 {
		t.Fatalf("expected 0 lease renewals after self-fence, got %d", got)
	}
	if _, _, armed := fence.Deadlines(); armed {
		t.Fatal("self-fence must not be re-armed after firing")
	}
}

func TestAttemptRunnerLogFlushFailureIsReportedAndStillCompletes(t *testing.T) {
	var logAttempts atomic.Int64
	var mu sync.Mutex
	var completed *Completion

	attemptBody := func() Attempt {
		return Attempt{
			ID:               "att-logfail",
			SchemaVersion:    "v1",
			Revision:         1,
			CreatedAt:        "2026-01-01T00:00:00Z",
			UpdatedAt:        "2026-01-01T00:00:00Z",
			JobID:            "job-1",
			SystemID:         "sys-1",
			FenceToken:       7,
			LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
			HandoffMode:      "process",
			IsolationClass:   "process",
			EstimatedUnits:   1,
			State:            "CLAIMED",
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusAccepted)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"):
			_ = json.NewEncoder(w).Encode(attemptBody())
		case strings.HasSuffix(r.URL.Path, "/logs"):
			logAttempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(Problem{
				Type:   "about:blank",
				Title:  "log sink unavailable",
				Status: http.StatusServiceUnavailable,
			})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			var c Completion
			if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			completed = &c
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(attemptBody())
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	policy := runnerTestPolicy()
	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys-1",
		Token:            "test-token",
		Version:          "1.0.0",
		MaxResponseBytes: policy.OfflineLogBufferBytes,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(client, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Command:        []string{"/bin/sh", "-c", "printf 'line-one\n'; sleep 0.05"},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	code, err := runner.Run(context.Background(), "att-logfail")
	if err == nil || !strings.Contains(err.Error(), "flush logs") {
		t.Fatalf("expected flush error, got %v", err)
	}
	if code != 0 {
		t.Fatalf("expected workload exit code 0 despite log flush failure, got %d", code)
	}
	if logAttempts.Load() < 1 {
		t.Fatal("expected at least one failed log flush attempt")
	}
	mu.Lock()
	defer mu.Unlock()
	if completed == nil || completed.ExitCode != 0 {
		t.Fatalf("expected CompleteAttempt with exit_code=0, got %+v", completed)
	}
	if len(buf.Snapshot()) == 0 {
		t.Fatal("expected buffered logs to remain undrained after failed flush")
	}
}

func TestLineWriterBoundsPendingAndPreservesBytes(t *testing.T) {
	var lines []string
	w := &lineWriter{append: func(line string) { lines = append(lines, line) }, maxPending: 4}
	if n, err := w.Write([]byte("abcdefghi\nzz")); err != nil || n != len("abcdefghi\nzz") {
		t.Fatalf("write %d %v", n, err)
	}
	if len(w.pending) > 4 {
		t.Fatalf("pending length %d exceeds bound", len(w.pending))
	}
	w.Flush()
	if got := strings.Join(lines, "|"); got != "abcd|efgh|i|zz" {
		t.Fatalf("lines %q", got)
	}
}

type blockingAppendNode struct {
	fakeNodePlane
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (n *blockingAppendNode) AppendLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64, messages []string) error {
	n.once.Do(func() { close(n.started) })
	select {
	case <-n.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return n.fakeNodePlane.AppendLogs(ctx, attemptID, fenceToken, offset, messages)
}

func TestFlushLogsDoesNotDropLinesAppendedDuringNetworkCall(t *testing.T) {
	node := &blockingAppendNode{
		attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()},
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "true"})
	runner.logbuf.Append([]byte("old"))

	type flushResult struct {
		offset int64
		err    error
	}
	flushed := make(chan flushResult, 1)
	go func() {
		offset, err := runner.flushLogs(context.Background(), "att-flush", 7, 0)
		flushed <- flushResult{offset: offset, err: err}
	}()
	<-node.started
	runner.logbuf.Append([]byte("new"))
	close(node.release)

	first := <-flushed
	if first.err != nil || first.offset != 1 {
		t.Fatalf("first flush %+v", first)
	}
	node.mu.Lock()
	if got := strings.Join(node.logs, ","); got != "old" {
		node.mu.Unlock()
		t.Fatalf("first uploaded logs %q", got)
	}
	node.mu.Unlock()
	if got := runner.logbuf.Snapshot(); len(got) != 1 || string(got[0]) != "new" {
		t.Fatalf("buffer after concurrent flush %#v", got)
	}

	secondOffset, err := runner.flushLogs(context.Background(), "att-flush", 7, first.offset)
	if err != nil || secondOffset != 2 {
		t.Fatalf("second flush offset=%d err=%v", secondOffset, err)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if got := strings.Join(node.logs, ","); got != "old,new" {
		t.Fatalf("uploaded logs %q", got)
	}
}

func TestAttemptRunnerRenewConflictFencesAndStopsMutations(t *testing.T) {
	node := &fakeNodePlane{
		renewErr: &APIError{Status: http.StatusConflict},
		attempt:  Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()},
	}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'x\\n'; sleep 2"})
	code, err := runner.Run(context.Background(), "att-conflict")
	if err != nil {
		t.Fatalf("run error: %v", err)
	}
	if code != 125 {
		t.Fatalf("exit code %d; want 125", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.renews != 1 {
		t.Fatalf("renewals %d; want exactly 1", node.renews)
	}
	if len(node.logs) != 0 {
		t.Fatalf("logs mutated after lease conflict: %#v", node.logs)
	}
	if node.completed != nil {
		t.Fatalf("completion after lease conflict: %+v", node.completed)
	}
}

func TestAttemptRunnerCompletesCancellationBeforeStart(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), CancelRequested: true}}
	runner := newTestAttemptRunner(t, node, []string{"sh", "-c", `printf started > "$1"`, "sh", marker})
	code, err := runner.Run(context.Background(), "att-cancel-before-start")
	if err != nil {
		t.Fatal(err)
	}
	if code != 125 {
		t.Fatalf("exit=%d, want cancellation 125", code)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("cancelled command started, stat err=%v", err)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 125 || completed.OutcomeClass == nil || *completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
		t.Fatalf("completion=%+v, want cancelled exit 125", completed)
	}
	if completed.MeasuredUsage == nil || *completed.MeasuredUsage != 0 || completed.MeasuredDurationMS == nil || *completed.MeasuredDurationMS != 0 {
		t.Fatalf("pre-start cancellation measurements=%v/%v, want exact zero", completed.MeasuredUsage, completed.MeasuredDurationMS)
	}
	if completed.LogComplete == nil || !*completed.LogComplete {
		t.Fatalf("pre-start cancellation log_complete=%v, want exact true", completed.LogComplete)
	}
}

func TestAttemptRunnerCancelsRunningCommandFromLeaseResponse(t *testing.T) {
	node := &fakeNodePlane{
		cancelAfterRenew: 1,
		cancelAfterLog:   "before-cancel",
		attempt:          Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()},
	}
	prepare := func(context.Context, Attempt) (PreparedCommand, error) {
		return PreparedCommand{Argv: []string{"sh", "-c", "printf 'before-cancel\n'; sleep 5; printf 'after-cancel\n'"}, WallClockUsageStartedAt: time.Now()}, nil
	}
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{Policy: policy, Capacity: Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20}, AvailableSlots: 1, Prepare: prepare}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-cancel-running")
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if code != 125 {
		t.Fatalf("exit=%d, want cancellation 125", code)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cooperative cancellation took %s, want prompt process-group kill", elapsed)
	}
	node.mu.Lock()
	completed := node.completed
	logs := append([]string(nil), node.logs...)
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 125 || completed.OutcomeClass == nil || *completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
		t.Fatalf("completion=%+v, want cancelled exit 125", completed)
	}
	if completed.MeasuredUsage == nil || *completed.MeasuredUsage < 1 || completed.MeasuredDurationMS == nil || *completed.MeasuredDurationMS < 1 {
		t.Fatalf("running cancellation measurements=%v/%v, want positive measured evidence", completed.MeasuredUsage, completed.MeasuredDurationMS)
	}
	joined := strings.Join(logs, "\n")
	if !strings.Contains(joined, "before-cancel") || strings.Contains(joined, "after-cancel") {
		t.Fatalf("logs=%q, want pre-cancel output without post-cancel output", joined)
	}
	if completed.LogComplete == nil || !*completed.LogComplete {
		t.Fatalf("running cancellation log_complete=%v, want exact true", completed.LogComplete)
	}
}

type blockingHeartbeatNode struct {
	fakeNodePlane
	started chan struct{}
	once    sync.Once
}

func (n *blockingHeartbeatNode) Heartbeat(ctx context.Context, hb Heartbeat) error {
	n.once.Do(func() { close(n.started) })
	<-ctx.Done()
	return ctx.Err()
}

func TestTickLeaseUnblocksHeartbeatAtSelfFence(t *testing.T) {
	node := &blockingHeartbeatNode{disableRenew: true, started: make(chan struct{})}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "true"})
	fenceEpoch := runner.fence.Arm(time.Now().Add(25 * time.Millisecond).UnixMilli())
	defer runner.fence.Disarm()

	type tickResult struct {
		fenced  bool
		elapsed time.Duration
	}
	resultCh := make(chan tickResult, 1)
	go func() {
		start := time.Now()
		hb := Heartbeat{Capacity: runner.cfg.Capacity, AvailableSlots: runner.cfg.AvailableSlots}
		_, _, fenced, _ := runner.tickLease(context.Background(), "att-hang", 7, hb, fenceEpoch, 0)
		resultCh <- tickResult{fenced: fenced, elapsed: time.Since(start)}
	}()

	select {
	case result := <-resultCh:
		if !result.fenced {
			t.Fatal("tickLease did not report fenced state")
		}
		if result.elapsed > 500*time.Millisecond {
			t.Fatalf("tickLease blocked for %s", result.elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("tickLease stayed blocked in heartbeat past self-fence")
	}
}

func TestAttemptRunnerFenceWaitIsBoundedWithInheritedPipes(t *testing.T) {
	node := &fakeNodePlane{disableRenew: true, attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(30 * time.Millisecond).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 5 & sleep 5"})
	start := time.Now()
	code, err := runner.Run(context.Background(), "att-pipes")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("run error: %v", err)
	}
	if code != 125 {
		t.Fatalf("exit code %d; want 125", code)
	}
	if elapsed > time.Second {
		t.Fatalf("fenced command wait took %s", elapsed)
	}
}

func TestAttemptRunnerOutputDrainIsBoundedWithInheritedPipes(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 5 & exit 0"})
	start := time.Now()
	code, err := runner.Run(context.Background(), "att-drain")
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "command output drain deadline exceeded") {
		t.Fatalf("error %v; want output drain deadline", err)
	}
	if elapsed > time.Second {
		t.Fatalf("inherited-pipe drain took %s", elapsed)
	}
	if code != 1 {
		t.Fatalf("exit code %d; want fail-closed 1", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 1 || node.completed.LogComplete == nil || *node.completed.LogComplete {
		t.Fatalf("completion %+v, want exit 1 with exact log_complete=false", node.completed)
	}
}

func TestAttemptRunnerOutputDrainDoesNotUseSelfFenceMargin(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "sleep 0.05 & printf 'out-complete\\n'; exit 0"})
	runner.cfg.Policy.SelfFenceMarginMs = 1
	runner.cfg.Policy.OutputDrainTimeoutMs = 500
	code, err := runner.Run(context.Background(), "att-drain-budget")
	if err != nil {
		t.Fatalf("run error: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code %d; want 0", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 0 || node.completed.LogComplete == nil || !*node.completed.LogComplete {
		t.Fatalf("completion %+v, want exit 0 with exact log_complete=true", node.completed)
	}
}

// flakyTransportNode fails the first appendFails AppendLogs and completeFails
// CompleteAttempt calls with a transport-style error (no HTTP response), then
// delegates to the embedded fake. It reproduces the partition pattern in which
// the control plane is unreachable for a bounded window after the workload has
// already finished.
type flakyTransportNode struct {
	*fakeNodePlane
	mu            sync.Mutex
	appendFails   int
	completeFails int
}

func (n *flakyTransportNode) AppendLogs(ctx context.Context, attemptID string, fence, offset int64, messages []string) error {
	n.mu.Lock()
	if n.appendFails > 0 {
		n.appendFails--
		n.mu.Unlock()
		return errors.New("dial tcp 127.0.0.1: connect: connection refused")
	}
	n.mu.Unlock()
	return n.fakeNodePlane.AppendLogs(ctx, attemptID, fence, offset, messages)
}

func (n *flakyTransportNode) CompleteAttempt(ctx context.Context, attemptID string, fence int64, completion Completion) (Attempt, error) {
	n.mu.Lock()
	if n.completeFails > 0 {
		n.completeFails--
		n.mu.Unlock()
		return Attempt{}, errors.New("dial tcp 127.0.0.1: connect: connection refused")
	}
	n.mu.Unlock()
	return n.fakeNodePlane.CompleteAttempt(ctx, attemptID, fence, completion)
}

// TestAttemptRunnerTransientPartitionStillDrainsAndCompletes proves the
// offline-contract recovery path: transient transport failures of the final
// flush and completion are retried instead of aborting the runner, so the
// buffered logs drain and the completion lands once the partition heals.
func TestAttemptRunnerTransientPartitionStillDrainsAndCompletes(t *testing.T) {
	node := &flakyTransportNode{
		fakeNodePlane: &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}},
		appendFails:   2,
		completeFails: 1,
	}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "printf 'kept-line\\n'; sleep 0.02"})
	code, err := runner.Run(context.Background(), "att-partition")
	if err != nil {
		t.Fatalf("transient partition must not fail the run: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code %d", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.appendFails != 0 || node.completeFails != 0 {
		t.Fatalf("expected every injected failure consumed, appendFails=%d completeFails=%d", node.appendFails, node.completeFails)
	}
	if node.completed == nil || node.completed.ExitCode != 0 || node.completed.LogComplete == nil || !*node.completed.LogComplete {
		t.Fatalf("completion %+v, want exit 0 with exact log_complete=true", node.completed)
	}
	if joined := strings.Join(node.logs, "\n"); !strings.Contains(joined, "kept-line") {
		t.Fatalf("logs %q", joined)
	}
	if len(runner.logbuf.Snapshot()) != 0 {
		t.Fatal("buffered logs must be drained after a successful flush")
	}
}

func TestAttemptRunnerExecutionTimeoutCompletesTimedOut(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}}
	runner := newTestAttemptRunner(t, node, []string{"/bin/sh", "-c", "true"})
	runner.cfg.Command = nil
	runner.cfg.Prepare = func(context.Context, Attempt) (PreparedCommand, error) {
		return PreparedCommand{
			Argv:                    []string{"/bin/sh", "-c", "sleep 5"},
			Timeout:                 100 * time.Millisecond,
			WallClockUsageStartedAt: time.Now(),
		}, nil
	}
	started := time.Now()
	code, err := runner.Run(context.Background(), "att-timeout")
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		t.Fatalf("timeout did not bound execution: elapsed=%s", elapsed)
	}
	if code != 124 {
		t.Fatalf("exit code=%d, want timeout exit 124", code)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.completed == nil || node.completed.ExitCode != 124 || node.completed.OutcomeClass == nil || *node.completed.OutcomeClass != string(domain.OutcomeClassTimedOut) {
		t.Fatalf("completion %+v, want exit 124 outcome timed_out", node.completed)
	}
	if node.completed.MeasuredUsage == nil || *node.completed.MeasuredUsage < 1 || *node.completed.MeasuredUsage > 3 {
		t.Fatalf("timeout measured usage=%v, want bounded positive wall-clock seconds", node.completed.MeasuredUsage)
	}
	if node.completed.MeasuredDurationMS == nil || *node.completed.MeasuredDurationMS < 100 || *node.completed.MeasuredDurationMS > 3000 {
		t.Fatalf("timeout measured duration=%v ms, want bounded positive wall-clock milliseconds", node.completed.MeasuredDurationMS)
	}
}

func TestCeilDurationUnitsExactRounding(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		elapsed time.Duration
		want    int64
	}{
		{elapsed: -time.Nanosecond, want: 0},
		{elapsed: 0, want: 0},
		{elapsed: time.Nanosecond, want: 1},
		{elapsed: 999 * time.Millisecond, want: 1},
		{elapsed: time.Second, want: 1},
		{elapsed: time.Second + time.Nanosecond, want: 2},
	} {
		if got := ceilDurationUnits(tt.elapsed, time.Second); got != tt.want {
			t.Errorf("ceilDurationUnits(%s, time.Second)=%d, want %d", tt.elapsed, got, tt.want)
		}
	}
}

func TestCeilDurationMillisecondsExactRounding(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		elapsed time.Duration
		want    int64
	}{
		{elapsed: -time.Nanosecond, want: 0},
		{elapsed: 0, want: 0},
		{elapsed: time.Nanosecond, want: 1},
		{elapsed: 999 * time.Microsecond, want: 1},
		{elapsed: time.Millisecond, want: 1},
		{elapsed: time.Millisecond + time.Nanosecond, want: 2},
	} {
		if got := ceilDurationUnits(tt.elapsed, time.Millisecond); got != tt.want {
			t.Errorf("ceilDurationUnits(%s, time.Millisecond)=%d, want %d", tt.elapsed, got, tt.want)
		}
	}
}

func TestAttemptRunnerPostCompletionCleanupErrorPreservesSuccess(t *testing.T) {
	node := &fakeNodePlane{attempt: Attempt{
		JobID:            "job_cleanup_ok",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
	}}
	errCleanup := errors.New("remove go-mod cache: permission denied")
	prepare := func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		return PreparedCommand{
			Argv:    []string{"sh", "-c", "exit 0"},
			Cleanup: func() error { return errCleanup },
		}, nil
	}
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	var reported []error
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Prepare:        prepare,
		OnCleanupError: func(err error) { reported = append(reported, err) },
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	code, runErr := runner.Run(context.Background(), "att_cleanup_ok")
	if runErr != nil {
		t.Fatalf("post-completion cleanup error masked succeeded attempt: runErr=%v", runErr)
	}
	if code != 0 {
		t.Fatalf("exit=%d, want 0", code)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 0 {
		t.Fatalf("completed=%+v, want exit 0", completed)
	}
	if runner.CleanupFailures() != 1 {
		t.Fatalf("CleanupFailures=%d, want 1", runner.CleanupFailures())
	}
	if len(reported) != 1 || !errors.Is(reported[0], errCleanup) {
		t.Fatalf("reported cleanup errors=%v, want wrapped %v", reported, errCleanup)
	}
}

func TestAttemptRunnerPreCompletionCleanupErrorPropagatesWhenFenced(t *testing.T) {
	node := &fakeNodePlane{
		disableRenew: true,
		attempt: Attempt{
			JobID:            "job_cleanup_fenced",
			FenceToken:       9,
			LeaseExpiresAtMs: time.Now().Add(30 * time.Millisecond).UnixMilli(),
		},
	}
	errCleanup := errors.New("cleanup failed before completion")
	prepare := func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		return PreparedCommand{
			Argv:    []string{"sh", "-c", "sleep 2"},
			Cleanup: func() error { return errCleanup },
		}, nil
	}
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	var reported []error
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Prepare:        prepare,
		OnCleanupError: func(err error) { reported = append(reported, err) },
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	code, runErr := runner.Run(context.Background(), "att_cleanup_fenced")
	if code != 125 {
		t.Fatalf("exit=%d, want 125", code)
	}
	if !errors.Is(runErr, errCleanup) {
		t.Fatalf("runErr=%v, want wrapped %v when attempt never completed", runErr, errCleanup)
	}
	if runner.CleanupFailures() != 1 || len(reported) != 1 {
		t.Fatalf("CleanupFailures=%d reported=%d, want 1/1", runner.CleanupFailures(), len(reported))
	}
}

func TestAttemptRunnerCleansReadOnlyArtifactDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission enforcement test requires a non-root user")
	}

	artifactRoot := t.TempDir()
	node := &fakeNodePlane{attempt: Attempt{
		JobID:            "job_ro_artifacts",
		FenceToken:       11,
		LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
	}}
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
		Command:        []string{"sh", "-c", "mkdir -p \"$CHEF_ARTIFACT_DIR/ro\" && printf data > \"$CHEF_ARTIFACT_DIR/ro/out.txt\" && chmod 0444 \"$CHEF_ARTIFACT_DIR/ro/out.txt\" && chmod 0555 \"$CHEF_ARTIFACT_DIR/ro\""},
		Artifacts:      ArtifactConfig{Dir: artifactRoot},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	code, runErr := runner.Run(context.Background(), "att_ro_artifacts")
	if runErr != nil {
		t.Fatalf("runErr=%v", runErr)
	}
	if code != 0 {
		t.Fatalf("exit=%d, want 0", code)
	}
	if runner.CleanupFailures() != 0 {
		t.Fatalf("CleanupFailures=%d, want 0", runner.CleanupFailures())
	}
	entries, err := os.ReadDir(artifactRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("artifact root leaked entries=%v", entries)
	}
}
