package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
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
	append     func(string)
	maxPending int
	mu         sync.Mutex
	pending    []byte
}

func (w *lineWriter) limit() int {
	if w.maxPending > 0 {
		return w.maxPending
	}
	return 1
}

func (w *lineWriter) emitLocked() {
	if len(w.pending) == 0 {
		return
	}
	line := string(w.pending)
	w.pending = w.pending[:0]
	if line != "" {
		w.append(line)
	}
}

func (w *lineWriter) Write(p []byte) (int, error) {
	written := len(p)
	w.mu.Lock()
	defer w.mu.Unlock()
	limit := w.limit()
	for len(p) > 0 {
		room := limit - len(w.pending)
		newline := indexByte(p, '\n')
		if newline >= 0 && newline <= room {
			w.pending = append(w.pending, p[:newline]...)
			w.emitLocked()
			p = p[newline+1:]
			continue
		}
		if room == 0 {
			w.emitLocked()
			continue
		}
		take := len(p)
		if take > room {
			take = room
		}
		w.pending = append(w.pending, p[:take]...)
		p = p[take:]
		if len(w.pending) == limit {
			w.emitLocked()
		}
	}
	return written, nil
}

func (w *lineWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.emitLocked()
}

func indexByte(b []byte, c byte) int {
	for i, v := range b {
		if v == c {
			return i
		}
	}
	return -1
}

func byteCountForInt64(v int64) int {
	maxInt := int(^uint(0) >> 1)
	if v > int64(maxInt) {
		return maxInt
	}
	if v < 1 {
		return 1
	}
	return int(v)
}

func (r *AttemptRunner) flushLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64) (int64, error) {
	chunks := r.logbuf.Drain()
	if len(chunks) == 0 {
		return offset, nil
	}
	messages := make([]string, len(chunks))
	for i, chunk := range chunks {
		messages[i] = string(chunk)
	}
	if err := r.node.AppendLogs(ctx, attemptID, fenceToken, offset, messages); err != nil {
		r.logbuf.restore(chunks)
		return offset, err
	}
	return offset + int64(len(messages)), nil
}

type attemptWaitResult struct {
	waitErr          error
	cancelledByFence bool
	logOffset        int64
	fenceEpoch       <-chan struct{}
}

func fenceFired(fenceEpoch <-chan struct{}) bool {
	select {
	case <-fenceEpoch:
		return true
	default:
		return false
	}
}

func leaseConflict(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict
}

func contextUntilFence(ctx context.Context, fenceEpoch <-chan struct{}) (context.Context, context.CancelFunc) {
	fenceCtx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-fenceEpoch:
			cancel()
		case <-fenceCtx.Done():
		}
	}()
	return fenceCtx, cancel
}

func (r *AttemptRunner) tickLease(ctx context.Context, attemptID string, fenceToken int64, hb Heartbeat, fenceEpoch <-chan struct{}, logOffset int64) (<-chan struct{}, int64, bool) {
	if fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true
	}
	fenceCtx, cancel := contextUntilFence(ctx, fenceEpoch)
	defer cancel()
	if err := r.node.Heartbeat(fenceCtx, hb); err == nil {
		if fenceFired(fenceEpoch) {
			return fenceEpoch, logOffset, true
		}
		renewed, err := r.node.RenewLease(fenceCtx, attemptID, fenceToken)
		switch {
		case err == nil:
			if fenceFired(fenceEpoch) {
				return fenceEpoch, logOffset, true
			}
			fenceEpoch = r.fence.Arm(renewed.LeaseExpiresAtMs)
		case leaseConflict(err) || fenceFired(fenceEpoch):
			return fenceEpoch, logOffset, true
		}
	}
	if fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true
	}
	cancel()
	fenceCtx, cancel = contextUntilFence(ctx, fenceEpoch)
	defer cancel()
	nextOffset, err := r.flushLogs(fenceCtx, attemptID, fenceToken, logOffset)
	if leaseConflict(err) || fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true
	}
	return fenceEpoch, nextOffset, false
}

func (r *AttemptRunner) waitForCommand(ctx context.Context, cancel context.CancelFunc, attemptID string, fenceToken int64, hb Heartbeat, done <-chan error, fenceEpoch <-chan struct{}) attemptWaitResult {
	interval := msDuration(r.cfg.Policy.HeartbeatIntervalMs)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var out attemptWaitResult
	for {
		select {
		case out.waitErr = <-done:
			out.fenceEpoch = fenceEpoch
			return out
		case <-fenceEpoch:
			out.cancelledByFence = true
			cancel()
			out.waitErr = <-done
			out.fenceEpoch = fenceEpoch
			return out
		case <-ctx.Done():
			cancel()
			out.waitErr = <-done
			out.fenceEpoch = fenceEpoch
			return out
		case <-ticker.C:
			var fenced bool
			fenceEpoch, out.logOffset, fenced = r.tickLease(ctx, attemptID, fenceToken, hb, fenceEpoch, out.logOffset)
			if fenced {
				out.cancelledByFence = true
				cancel()
				out.waitErr = <-done
				out.fenceEpoch = fenceEpoch
				return out
			}
		}
	}
}

// retryableNodeErr reports whether a node-plane failure is transient and worth
// retrying. Only transport failures — no HTTP response at all, including an
// open circuit breaker — are retried, because the mutation may never have
// reached the control plane and every mutation carries an idempotency key. A
// status response, including 5xx, is authoritative per the node-client
// contract and must surface instead of being hidden by a retry loop.
func retryableNodeErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	return !errors.As(err, &apiErr)
}

// flushAndComplete drains the buffered logs and completes the attempt once,
// retrying transient failures once per heartbeat interval until the fence
// epoch or the context ends. Completion is only attempted when the flush
// succeeded or failed permanently, so a terminal completion cannot strand
// buffered log lines that a retry would still deliver. The retry budget is
// the lease itself: once the fence epoch fires the runner is no longer the
// lease holder and completion is intentionally abandoned.
func (r *AttemptRunner) flushAndComplete(ctx context.Context, attemptID string, fenceToken int64, result attemptWaitResult, exitCode int) (errFlush, errComplete error) {
	interval := msDuration(r.cfg.Policy.HeartbeatIntervalMs)
	logOffset := result.logOffset
	completion := Completion{ExitCode: int64(exitCode), CompletionID: attemptID + ":complete"}
	for {
		if fenceFired(result.fenceEpoch) {
			return errFlush, errComplete
		}
		var ferr error
		logOffset, ferr = r.flushLogs(ctx, attemptID, fenceToken, logOffset)
		errFlush = ferr
		var cerr error
		if ferr == nil || !retryableNodeErr(ferr) {
			_, cerr = r.node.CompleteAttempt(ctx, attemptID, fenceToken, completion)
			errComplete = cerr
		}
		if cerr == nil && !retryableNodeErr(ferr) {
			return errFlush, nil
		}
		firstErr := ferr
		if firstErr == nil {
			firstErr = cerr
		}
		if leaseConflict(firstErr) || (!retryableNodeErr(ferr) && !retryableNodeErr(cerr)) {
			return errFlush, errComplete
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errFlush, errComplete
		case <-timer.C:
		}
	}
}

// finishError composes the terminal Run error after flushAndComplete: a
// rejected completion dominates, with a flush failure joined alongside it; a
// flush failure alone is still reported even when completion succeeded.
func finishError(errFlush, errComplete error) error {
	if errComplete != nil {
		err := fmt.Errorf("runtime: complete attempt: %w", errComplete)
		if errFlush != nil {
			err = errors.Join(err, fmt.Errorf("runtime: flush logs: %w", errFlush))
		}
		return err
	}
	if errFlush != nil {
		return fmt.Errorf("runtime: flush logs: %w", errFlush)
	}
	return nil
}

func commandExitCode(waitErr error, cancelled bool) int {
	code := exitCodeFor(waitErr)
	if cancelled {
		return 125
	}
	return code
}

// Run executes cfg.Command under the attempt lease. It returns the process
// exit code when completion reached the control plane; cancellation by the
// self-fence is reported as 125 and is intentionally not completed back.
func (r *AttemptRunner) Run(ctx context.Context, attemptID string) (int, error) {
	hb := Heartbeat{Capacity: r.cfg.Capacity, AvailableSlots: r.cfg.AvailableSlots}
	if err := r.node.Heartbeat(ctx, hb); err != nil {
		return 1, fmt.Errorf("runtime: initial heartbeat: %w", err)
	}
	att, err := r.node.ClaimLease(ctx, attemptID)
	if err != nil {
		return 1, fmt.Errorf("runtime: claim lease: %w", err)
	}
	fenceEpoch := r.fence.Arm(att.LeaseExpiresAtMs)
	defer r.fence.Disarm()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(runCtx, r.cfg.Command[0], r.cfg.Command[1:]...)
	configureProcessGroup(cmd)
	cmd.Cancel = func() error { return killProcessGroup(cmd) }
	cmd.WaitDelay = msDuration(r.cfg.Policy.SelfFenceMarginMs)
	appendLine := func(line string) { r.logbuf.Append([]byte(line)) }
	pendingLimit := byteCountForInt64(r.cfg.Policy.OfflineLogBufferBytes)
	stdout := &lineWriter{append: appendLine, maxPending: pendingLimit}
	stderr := &lineWriter{append: appendLine, maxPending: pendingLimit}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		err = fmt.Errorf("runtime: start command: %w", err)
		if !fenceFired(fenceEpoch) {
			if _, errComplete := r.node.CompleteAttempt(ctx, attemptID, att.FenceToken, Completion{ExitCode: 126, CompletionID: attemptID + ":start"}); errComplete != nil {
				err = errors.Join(err, fmt.Errorf("runtime: complete attempt: %w", errComplete))
			}
		}
		return 126, err
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	result := r.waitForCommand(ctx, cancel, attemptID, att.FenceToken, hb, done, fenceEpoch)
	stdout.Flush()
	stderr.Flush()
	if result.cancelledByFence || fenceFired(result.fenceEpoch) {
		return 125, nil
	}

	finalCtx, finalCancel := contextUntilFence(ctx, result.fenceEpoch)
	defer finalCancel()
	exitCode := commandExitCode(result.waitErr, result.cancelledByFence)
	errFlush, errComplete := r.flushAndComplete(finalCtx, attemptID, att.FenceToken, result, exitCode)
	if leaseConflict(errFlush) || leaseConflict(errComplete) || fenceFired(result.fenceEpoch) {
		return 125, nil
	}
	if err := finishError(errFlush, errComplete); err != nil {
		return exitCode, err
	}
	if err := terminalWaitError(result.waitErr, exitCode); err != nil {
		return exitCode, err
	}
	return exitCode, nil
}

// terminalWaitError surfaces a wait failure that the completed attempt would
// otherwise hide. A process that exited successfully is not failed when only
// its pipes missed WaitDelay: exitCodeFor already treats that as success, and
// the completion recorded for the lease stays authoritative.
func terminalWaitError(waitErr error, exitCode int) error {
	if waitErr == nil || exitCode != 0 || errors.Is(waitErr, exec.ErrWaitDelay) {
		return nil
	}
	return fmt.Errorf("runtime: wait command: %w", waitErr)
}

func exitCodeFor(err error) int {
	if err == nil || errors.Is(err, exec.ErrWaitDelay) {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return 1
}
