package runtime

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// NodePlane is the node-plane surface the execution loop needs. It is narrow
// enough to fake in tests while *NodeClient remains the production adapter.
type NodePlane interface {
	Heartbeat(ctx context.Context, hb Heartbeat) error
	ClaimLease(ctx context.Context, attemptID string) (Attempt, error)
	RenewLease(ctx context.Context, attemptID string, fenceToken int64) (Attempt, error)
	AppendLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64, messages []string) error
	CompleteAttempt(ctx context.Context, attemptID string, fenceToken int64, completion Completion) (Attempt, error)
}

// RunnerConfig carries the Class-C runtime policy plus the capacity this
// runner reports. Command is the conservative first supported handoff: the
// operator/adapter supplies an exact argv for one explicitly assigned attempt.
type RunnerConfig struct {
	Policy         RuntimePolicy
	Capacity       Capacity
	AvailableSlots int64
	Command        []string
}

func (c RunnerConfig) validate() error {
	if err := c.Policy.Validate(); err != nil {
		return err
	}
	hb := Heartbeat{Capacity: c.Capacity, AvailableSlots: c.AvailableSlots}
	if err := hb.validate(); err != nil {
		return err
	}
	if len(c.Command) == 0 || strings.TrimSpace(c.Command[0]) == "" {
		return errors.New("runtime: execution command is required")
	}
	for _, part := range c.Command {
		if strings.ContainsRune(part, '\x00') {
			return errors.New("runtime: execution command contains NUL")
		}
	}
	return nil
}

// AttemptRunner executes exactly one leased attempt with heartbeat, lease
// renewal, monotonic self-fencing and bounded offline log buffering.
type AttemptRunner struct {
	node   NodePlane
	cfg    RunnerConfig
	fence  *SelfFence
	logbuf *LogBuffer
}

func NewAttemptRunner(node NodePlane, cfg RunnerConfig, fence *SelfFence, logbuf *LogBuffer) (*AttemptRunner, error) {
	if node == nil {
		return nil, errors.New("runtime: nil node plane")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if fence == nil {
		return nil, errors.New("runtime: nil self fence")
	}
	if logbuf == nil {
		return nil, errors.New("runtime: nil log buffer")
	}
	return &AttemptRunner{node: node, cfg: cfg, fence: fence, logbuf: logbuf}, nil
}

type lineWriter struct {
	append  func(string)
	mu      sync.Mutex
	pending []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending = append(w.pending, p...)
	for {
		i := indexByte(w.pending, '\n')
		if i < 0 {
			break
		}
		line := string(w.pending[:i])
		w.pending = append([]byte(nil), w.pending[i+1:]...)
		if line != "" {
			w.append(line)
		}
	}
	return len(p), nil
}

func (w *lineWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) > 0 {
		line := string(w.pending)
		w.pending = nil
		if line != "" {
			w.append(line)
		}
	}
}

func indexByte(b []byte, c byte) int {
	for i, v := range b {
		if v == c {
			return i
		}
	}
	return -1
}

func (r *AttemptRunner) flushLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64) (int64, error) {
	chunks := r.logbuf.Snapshot()
	if len(chunks) == 0 {
		return offset, nil
	}
	messages := make([]string, len(chunks))
	for i, chunk := range chunks {
		messages[i] = string(chunk)
	}
	if err := r.node.AppendLogs(ctx, attemptID, fenceToken, offset, messages); err != nil {
		return offset, err
	}
	r.logbuf.Drain()
	return offset + int64(len(messages)), nil
}

type attemptWaitResult struct {
	waitErr          error
	logOffset        int64
	flushErr         error
	leaseExpiresAtMs int64
}

func (r *AttemptRunner) waitForCommand(ctx context.Context, attemptID string, fenceToken int64, hb Heartbeat, done <-chan error, leaseExpiresAtMs int64) attemptWaitResult {
	ticker := time.NewTicker(msDuration(r.cfg.Policy.HeartbeatIntervalMs))
	defer ticker.Stop()
	out := attemptWaitResult{leaseExpiresAtMs: leaseExpiresAtMs}
	for {
		select {
		case out.waitErr = <-done:
			return out
		case <-ctx.Done():
			out.waitErr = <-done
			return out
		case <-ticker.C:
			// A transient control-plane or network failure must not kill the
			// workload immediately. The lease holder remains authoritative until
			// the armed self-fence deadline; if a later renewal succeeds first,
			// that deadline moves forward and buffered logs drain again.
			if ctx.Err() != nil {
				continue
			}
			_ = r.node.Heartbeat(ctx, hb)
			if ctx.Err() != nil {
				continue
			}
			renewed, err := r.node.RenewLease(ctx, attemptID, fenceToken)
			if err == nil && r.fence.renew(renewed.LeaseExpiresAtMs) {
				out.leaseExpiresAtMs = renewed.LeaseExpiresAtMs
			}
			if ctx.Err() == nil {
				out.logOffset, out.flushErr = r.flushLogs(ctx, attemptID, fenceToken, out.logOffset)
			}
		}
	}
}

func fenceTriggered(epoch <-chan struct{}) bool {
	select {
	case <-epoch:
		return true
	default:
		return false
	}
}

func commandExitCode(waitErr error, cancelled bool) int {
	code := exitCodeFor(waitErr)
	if cancelled {
		return 125
	}
	return code
}

// withBreakerRetry honors the breaker contract: ErrCircuitOpen is a local
// transient rejection, not proof that the mutation reached or missed the
// control plane. Retry it inside the remaining lease fence; all API errors
// stay authoritative and are returned immediately.
func withBreakerRetry[T any](ctx context.Context, leaseExpiresAtMs int64, call func() (T, error)) (T, error) {
	deadline := time.UnixMilli(leaseExpiresAtMs)
	for {
		out, err := call()
		if !errors.Is(err, httpclient.ErrCircuitOpen) {
			return out, err
		}
		wait := 100 * time.Millisecond
		var openErr *httpclient.CircuitOpenError
		if errors.As(err, &openErr) && openErr.RetryIn > 0 {
			wait = openErr.RetryIn + 25*time.Millisecond
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return out, err
		}
		if wait > remaining {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return out, err
		case <-timer.C:
		}
	}
}

// Run executes cfg.Command under the attempt lease. It returns the process
// exit code when completion reached the control plane; cancellation by the
// self-fence is reported as 125.
func (r *AttemptRunner) Run(ctx context.Context, attemptID string) (int, error) {
	hb := Heartbeat{Capacity: r.cfg.Capacity, AvailableSlots: r.cfg.AvailableSlots}
	if err := r.node.Heartbeat(ctx, hb); err != nil {
		return 1, fmt.Errorf("runtime: initial heartbeat: %w", err)
	}
	att, err := r.node.ClaimLease(ctx, attemptID)
	if err != nil {
		return 1, fmt.Errorf("runtime: claim lease: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Bind cancellation before starting the process. The watchdog cancels
	// both the process and ongoing lease I/O without waiting for this loop.
	fenceEpoch := r.fence.armAttempt(att.LeaseExpiresAtMs, cancel)
	defer r.fence.Disarm()
	cmd := exec.CommandContext(runCtx, r.cfg.Command[0], r.cfg.Command[1:]...)
	appendLine := func(line string) { r.logbuf.Append([]byte(line)) }
	stdout := &lineWriter{append: appendLine}
	stderr := &lineWriter{append: appendLine}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		if !fenceTriggered(fenceEpoch) {
			_, _ = r.node.CompleteAttempt(ctx, attemptID, att.FenceToken, Completion{ExitCode: 126, CompletionID: attemptID + ":start"})
			return 126, fmt.Errorf("runtime: start command: %w", err)
		}
		done <- err
	} else {
		go func() {
			err := cmd.Wait()
			r.fence.finish()
			done <- err
		}()
	}

	result := r.waitForCommand(runCtx, attemptID, att.FenceToken, hb, done, att.LeaseExpiresAtMs)
	cancelledByFence := fenceTriggered(fenceEpoch)
	stdout.Flush()
	stderr.Flush()
	_, flushErr := withBreakerRetry(ctx, result.leaseExpiresAtMs, func() (struct{}, error) {
		offset, err := r.flushLogs(ctx, attemptID, att.FenceToken, result.logOffset)
		if err == nil {
			result.logOffset = offset
		}
		return struct{}{}, err
	})
	if flushErr == nil {
		result.flushErr = nil
	}
	cancelled := cancelledByFence || flushErr != nil || result.flushErr != nil
	exitCode := commandExitCode(result.waitErr, cancelled)
	_, completeErr := withBreakerRetry(ctx, result.leaseExpiresAtMs, func() (Attempt, error) {
		return r.node.CompleteAttempt(ctx, attemptID, att.FenceToken, Completion{ExitCode: int64(exitCode), CompletionID: attemptID + ":complete"})
	})
	if completeErr != nil {
		return exitCode, fmt.Errorf("runtime: complete attempt: %w", completeErr)
	}
	if result.waitErr != nil && exitCode == 0 {
		return exitCode, fmt.Errorf("runtime: wait command: %w", result.waitErr)
	}
	return exitCode, nil
}

func exitCodeFor(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return 1
}
