package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
// runner reports. Exactly one execution input is configured: Command is the
// legacy operator-supplied exact argv for one explicitly assigned attempt,
// while Prepare derives execution from canonical job impact after the lease is
// claimed.
type RunnerConfig struct {
	Policy         RuntimePolicy
	Capacity       Capacity
	AvailableSlots int64
	Command        []string
	Prepare        PrepareCommand
}

func (c RunnerConfig) validate() error {
	if err := c.Policy.Validate(); err != nil {
		return err
	}
	hb := Heartbeat{Capacity: c.Capacity, AvailableSlots: c.AvailableSlots}
	if err := hb.validate(); err != nil {
		return err
	}
	if (len(c.Command) == 0) == (c.Prepare == nil) {
		return errors.New("runtime: exactly one execution input is required")
	}
	if len(c.Command) > 0 {
		if strings.TrimSpace(c.Command[0]) == "" {
			return errors.New("runtime: execution command is required")
		}
		for _, part := range c.Command {
			if strings.ContainsRune(part, '\x00') {
				return errors.New("runtime: execution command contains NUL")
			}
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

type commandWaitResult struct {
	err               error
	processFinishedAt time.Time
}

type attemptWaitResult struct {
	waitErr           error
	cancelledByFence  bool
	cancelRequested   bool
	timedOut          bool
	logOffset         int64
	processFinishedAt time.Time
	fenceEpoch        <-chan struct{}
}

type commandOutputPipes struct {
	stdoutReader *os.File
	stdoutWriter *os.File
	stderrReader *os.File
	stderrWriter *os.File
	done         chan error
}

// Direct pipe files keep output draining outside os/exec.Wait: WaitDelay also
// applies after a normally successful exit, which can truncate complete logs on
// a slow scheduler.
func newCommandOutputPipes() (*commandOutputPipes, error) {
	stdoutReader, stdoutWriter, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	stderrReader, stderrWriter, err := os.Pipe()
	if err != nil {
		_ = stdoutReader.Close()
		_ = stdoutWriter.Close()
		return nil, err
	}
	return &commandOutputPipes{
		stdoutReader: stdoutReader,
		stdoutWriter: stdoutWriter,
		stderrReader: stderrReader,
		stderrWriter: stderrWriter,
		done:         make(chan error, 2),
	}, nil
}

func (p *commandOutputPipes) closeFiles() {
	_ = p.stdoutReader.Close()
	_ = p.stdoutWriter.Close()
	_ = p.stderrReader.Close()
	_ = p.stderrWriter.Close()
}

func (p *commandOutputPipes) closeWriters() error {
	return errors.Join(p.stdoutWriter.Close(), p.stderrWriter.Close())
}

func (p *commandOutputPipes) closeReaders() {
	_ = p.stdoutReader.Close()
	_ = p.stderrReader.Close()
}

var errCommandOutputCopy = errors.New("command output copy incomplete")

func copyCommandOutput(dst io.Writer, src *os.File, done chan<- error) {
	_, err := io.Copy(dst, src)
	if closeErr := src.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		err = errors.Join(errCommandOutputCopy, err)
	}
	done <- err
}

func (p *commandOutputPipes) startCopies(stdout, stderr io.Writer) {
	go copyCommandOutput(stdout, p.stdoutReader, p.done)
	go copyCommandOutput(stderr, p.stderrReader, p.done)
}

func (p *commandOutputPipes) waitForCopies() error {
	errs := make([]error, 0, 2)
	for range 2 {
		if err := <-p.done; err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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

func (r *AttemptRunner) tickLease(ctx context.Context, attemptID string, fenceToken int64, hb Heartbeat, fenceEpoch <-chan struct{}, logOffset int64) (<-chan struct{}, int64, bool, bool) {
	if fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true, false
	}
	fenceCtx, cancel := contextUntilFence(ctx, fenceEpoch)
	defer cancel()
	cancelRequested := false
	// Renewal is lease-critical; heartbeat and log work may be slow under load.
	renewed, renewErr := r.node.RenewLease(fenceCtx, attemptID, fenceToken)
	switch {
	case renewErr == nil:
		if fenceFired(fenceEpoch) {
			return fenceEpoch, logOffset, true, false
		}
		fenceEpoch = r.fence.Arm(renewed.LeaseExpiresAtMs)
		cancelRequested = renewed.CancelRequested
	case leaseConflict(renewErr) || fenceFired(fenceEpoch):
		return fenceEpoch, logOffset, true, false
	}
	if cancelRequested || ctx.Err() != nil {
		return fenceEpoch, logOffset, fenceFired(fenceEpoch), cancelRequested
	}
	if err := r.node.Heartbeat(fenceCtx, hb); err == nil && fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true, false
	}
	if fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true, false
	}
	if ctx.Err() != nil {
		return fenceEpoch, logOffset, false, cancelRequested
	}
	cancel()
	fenceCtx, cancel = contextUntilFence(ctx, fenceEpoch)
	defer cancel()
	nextOffset, err := r.flushLogs(fenceCtx, attemptID, fenceToken, logOffset)
	if leaseConflict(err) || fenceFired(fenceEpoch) {
		return fenceEpoch, logOffset, true, false
	}
	return fenceEpoch, nextOffset, false, cancelRequested
}

func (r *AttemptRunner) waitForCommand(ctx context.Context, cancel context.CancelFunc, attemptID string, fenceToken int64, hb Heartbeat, done <-chan commandWaitResult, pipes *commandOutputPipes, fenceEpoch <-chan struct{}, timeout <-chan time.Time, timeoutDeadline time.Time) attemptWaitResult {
	supervisor := r.startLeaseSupervisor(ctx, attemptID, fenceToken, hb, fenceEpoch)
	defer supervisor.Stop()
	return r.waitForSupervisedCommand(ctx, cancel, done, pipes, supervisor, timeout, timeoutDeadline)
}

func (r *AttemptRunner) waitForSupervisedCommand(ctx context.Context, cancel context.CancelFunc, done <-chan commandWaitResult, pipes *commandOutputPipes, supervisor *attemptLeaseSupervisor, timeout <-chan time.Time, timeoutDeadline time.Time) attemptWaitResult {
	var out attemptWaitResult
	select {
	case result := <-done:
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-supervisor.LeaseLostChan():
		out.cancelledByFence = true
		cancel()
		pipes.closeReaders()
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-supervisor.CancelRequestedChan():
		cancel()
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-timeout:
		cancel()
		pipes.closeReaders()
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
		out.timedOut = timeoutDeadline.IsZero() || result.processFinishedAt.IsZero() || result.processFinishedAt.After(timeoutDeadline)
	case <-ctx.Done():
		cancel()
		pipes.closeReaders()
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	}
	state := supervisor.Stop()
	out.cancelRequested = state.cancelRequested
	out.logOffset = state.logOffset
	out.fenceEpoch = state.fenceEpoch
	if state.leaseLost || fenceFired(state.fenceEpoch) {
		out.cancelledByFence = true
	}
	return out
}

// retryableNodeErr reports whether a node-plane failure is transient and worth
// retrying. Transport failures are retried because the mutation may never have
// reached the control plane and every mutation carries an idempotency key. The
// idempotency-inflight conflict is also transient: the first mutation may still
// be finishing after its response was lost. Other status responses, including
// 5xx, are authoritative per the node-client contract.
func retryableNodeErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return true
	}
	return apiErr.Status == http.StatusConflict && apiErr.Problem.Code == "ERR_IDEMPOTENCY_CONFLICT"
}

func ptrZeroInt64() *int64 {
	zero := int64(0)
	return &zero
}

func ceilDurationUnits(elapsed, unit time.Duration) int64 {
	if elapsed <= 0 {
		return 0
	}
	units := int64(elapsed / unit)
	if elapsed%unit != 0 {
		units++
	}
	return units
}

func measuredWallClockUsage(startedAt, finishedAt time.Time) *int64 {
	if startedAt.IsZero() || finishedAt.IsZero() {
		return nil
	}
	usage := ceilDurationUnits(finishedAt.Sub(startedAt), time.Second)
	return &usage
}

func measuredWallClockDurationMS(startedAt, finishedAt time.Time) *int64 {
	if startedAt.IsZero() || finishedAt.IsZero() {
		return nil
	}
	duration := ceilDurationUnits(finishedAt.Sub(startedAt), time.Millisecond)
	return &duration
}

func ptrOutcomeClass(class domain.OutcomeClass) *string {
	value := string(class)
	return &value
}

func ptrBool(value bool) *bool {
	return &value
}

func runnerLogComplete(waitErr, flushErr error, stats LogStats) bool {
	if flushErr != nil || stats.DroppedBytes != 0 || stats.DroppedChunks != 0 {
		return false
	}
	return !errors.Is(waitErr, errOutputDrainDeadline) && !errors.Is(waitErr, errCommandOutputCopy)
}

func shouldAttemptCompletionAfterFlush(flushErr error) bool {
	return flushErr == nil || !retryableNodeErr(flushErr)
}

func stopFlushCompleteRetry(flushErr, completeErr error) bool {
	firstErr := flushErr
	if firstErr == nil {
		firstErr = completeErr
	}
	return leaseConflict(firstErr) || (!retryableNodeErr(flushErr) && !retryableNodeErr(completeErr))
}

// flushAndComplete drains the buffered logs and completes the attempt once,
// retrying transient failures once per heartbeat interval until the fence
// epoch or the context ends. Completion is only attempted when the flush
// succeeded or failed permanently, so a terminal completion cannot strand
// buffered log lines that a retry would still deliver. The retry budget is
// the lease itself: once the fence epoch fires the runner is no longer the
// lease holder and completion is intentionally abandoned.
func (r *AttemptRunner) flushAndComplete(ctx context.Context, attemptID string, fenceToken int64, result attemptWaitResult, exitCode int, executorDigest *string, usageStartedAt time.Time) (errFlush, errComplete error) {
	interval := msDuration(r.cfg.Policy.HeartbeatIntervalMs)
	logOffset := result.logOffset
	var permanentFlushErr error
	completion := Completion{ExitCode: int64(exitCode), CompletionID: attemptID + ":complete", ExecutorDigest: executorDigest}
	// CI-03 impact-derived execution measures integer wall-clock seconds from
	// job preparation through direct workload process exit. Legacy argv execution
	// has no trustworthy unit evidence and keeps the node API's estimate fallback.
	completion.MeasuredUsage = measuredWallClockUsage(usageStartedAt, result.processFinishedAt)
	completion.MeasuredDurationMS = measuredWallClockDurationMS(usageStartedAt, result.processFinishedAt)
	if result.cancelRequested {
		completion.OutcomeClass = ptrOutcomeClass(domain.OutcomeClassCancelled)
	} else if result.timedOut {
		completion.OutcomeClass = ptrOutcomeClass(domain.OutcomeClassTimedOut)
	}
	for {
		if fenceFired(result.fenceEpoch) {
			return errFlush, errComplete
		}
		var ferr error
		logOffset, ferr = r.flushLogs(ctx, attemptID, fenceToken, logOffset)
		if ferr != nil && !retryableNodeErr(ferr) && permanentFlushErr == nil {
			permanentFlushErr = ferr
		}
		errFlush = permanentFlushErr
		if errFlush == nil {
			errFlush = ferr
		}
		var cerr error
		if shouldAttemptCompletionAfterFlush(ferr) {
			attemptCompletion := completion
			attemptCompletion.LogComplete = ptrBool(runnerLogComplete(result.waitErr, errFlush, r.logbuf.Stats()))
			_, cerr = r.node.CompleteAttempt(ctx, attemptID, fenceToken, attemptCompletion)
			errComplete = cerr
		}
		if cerr == nil && !retryableNodeErr(ferr) {
			return errFlush, nil
		}
		if stopFlushCompleteRetry(ferr, cerr) {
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

func (r *AttemptRunner) completeCancellationBeforeStart(ctx context.Context, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, usageStartedAt time.Time) (int, error) {
	if fenceFired(fenceEpoch) {
		return 125, nil
	}
	finishedAt := time.Now()
	measuredUsage := ptrZeroInt64()
	measuredDurationMS := ptrZeroInt64()
	if measured := measuredWallClockUsage(usageStartedAt, finishedAt); measured != nil {
		measuredUsage = measured
		measuredDurationMS = measuredWallClockDurationMS(usageStartedAt, finishedAt)
	}
	logStats := r.logbuf.Stats()
	logComplete := logStats.DroppedBytes == 0 && logStats.DroppedChunks == 0
	completion := Completion{ExitCode: 125, CompletionID: attemptID + ":cancel", MeasuredUsage: measuredUsage, MeasuredDurationMS: measuredDurationMS, LogComplete: ptrBool(logComplete), OutcomeClass: ptrOutcomeClass(domain.OutcomeClassCancelled)}
	interval := msDuration(r.cfg.Policy.HeartbeatIntervalMs)
	for {
		if fenceFired(fenceEpoch) {
			return 125, nil
		}
		_, errComplete := r.node.CompleteAttempt(ctx, attemptID, fenceToken, completion)
		if errComplete == nil {
			return 125, nil
		}
		if leaseConflict(errComplete) || !retryableNodeErr(errComplete) {
			return 125, fmt.Errorf("runtime: complete cancellation: %w", errComplete)
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 125, fmt.Errorf("runtime: complete cancellation: %w", errComplete)
		case <-fenceEpoch:
			timer.Stop()
			return 125, nil
		case <-timer.C:
		}
	}
}

func (r *AttemptRunner) completeStartFailure(ctx context.Context, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, err error, usageStartedAt time.Time) (int, error) {
	if fenceFired(fenceEpoch) {
		return 125, nil
	}
	exitCode := 126
	outcome := domain.OutcomeClassInfraError
	if errors.Is(err, errImpactExecutionTimeout) {
		exitCode = 124
		outcome = domain.OutcomeClassTimedOut
	}
	measuredUsage := ptrZeroInt64()
	var measuredDurationMS *int64
	finishedAt := time.Now()
	if measured := measuredWallClockUsage(usageStartedAt, finishedAt); measured != nil {
		measuredUsage = measured
		measuredDurationMS = measuredWallClockDurationMS(usageStartedAt, finishedAt)
	}
	logStats := r.logbuf.Stats()
	logComplete := logStats.DroppedBytes == 0 && logStats.DroppedChunks == 0 && !errors.Is(err, errCommandOutputCopy)
	if _, errComplete := r.node.CompleteAttempt(ctx, attemptID, fenceToken, Completion{ExitCode: int64(exitCode), CompletionID: attemptID + ":start", MeasuredUsage: measuredUsage, MeasuredDurationMS: measuredDurationMS, LogComplete: ptrBool(logComplete), OutcomeClass: ptrOutcomeClass(outcome)}); errComplete != nil {
		err = errors.Join(err, fmt.Errorf("runtime: complete attempt: %w", errComplete))
	}
	return exitCode, err
}

func (r *AttemptRunner) finishStartedCommandFailure(ctx context.Context, cancel context.CancelFunc, cmd *exec.Cmd, pipes *commandOutputPipes, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, err error) (int, error) {
	cancel()
	_ = cmd.Wait()
	pipes.closeFiles()
	return r.completeStartFailure(ctx, attemptID, fenceToken, fenceEpoch, err, time.Time{})
}

var errOutputDrainDeadline = errors.New("command output drain deadline exceeded")

func joinCommandErrors(waitErr, copyErr error) error {
	if copyErr == nil {
		return waitErr
	}
	if waitErr == nil {
		return copyErr
	}
	return errors.Join(waitErr, copyErr)
}

// waitForProcessAndCopies bounds only the post-exit output drain. A descendant
// that inherits the command pipes must not keep renewing the attempt lease
// after the direct workload process has exited.
func (r *AttemptRunner) waitForProcessAndCopies(processDone <-chan error, cmd *exec.Cmd, pipes *commandOutputPipes) commandWaitResult {
	waitErr := <-processDone
	processFinishedAt := time.Now()
	copiesDone := make(chan error, 1)
	go func() { copiesDone <- pipes.waitForCopies() }()
	timer := time.NewTimer(msDuration(r.cfg.Policy.OutputDrainTimeoutMs))
	defer timer.Stop()
	select {
	case copyErr := <-copiesDone:
		return commandWaitResult{err: joinCommandErrors(waitErr, copyErr), processFinishedAt: processFinishedAt}
	case <-timer.C:
		select {
		case copyErr := <-copiesDone:
			return commandWaitResult{err: joinCommandErrors(waitErr, copyErr), processFinishedAt: processFinishedAt}
		default:
		}
	}

	drainErr := errOutputDrainDeadline
	if err := killProcessGroup(cmd); err != nil && !errors.Is(err, os.ErrProcessDone) {
		drainErr = errors.Join(drainErr, fmt.Errorf("kill command process group: %w", err))
	}
	pipes.closeReaders()
	copyErr := <-copiesDone
	if copyErr != nil {
		drainErr = errors.Join(drainErr, copyErr)
	}
	return commandWaitResult{err: joinCommandErrors(waitErr, drainErr), processFinishedAt: processFinishedAt}
}

func newExecutionTimeoutTimer(prepared PreparedCommand) (<-chan time.Time, *time.Timer, time.Time, bool) {
	timeoutDeadline := prepared.TimeoutDeadline
	timeoutDuration := prepared.Timeout
	if !timeoutDeadline.IsZero() {
		timeoutDuration = time.Until(timeoutDeadline)
		if timeoutDuration <= 0 {
			return nil, nil, time.Time{}, true
		}
	}
	if timeoutDuration <= 0 {
		return nil, nil, time.Time{}, false
	}
	if timeoutDeadline.IsZero() {
		timerStarted := time.Now()
		timer := time.NewTimer(timeoutDuration)
		return timer.C, timer, timerStarted.Add(timeoutDuration), false
	}
	timer := time.NewTimer(timeoutDuration)
	return timer.C, timer, timeoutDeadline, false
}

func stopExecutionTimeoutTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func commandExitCode(waitErr error, cancelled, timedOut bool) int {
	code := exitCodeFor(waitErr)
	if cancelled {
		return 125
	}
	if timedOut {
		return 124
	}
	return code
}

func (r *AttemptRunner) prepareExecutionCommand(ctx context.Context, att Attempt, supervisor *attemptLeaseSupervisor) (PreparedCommand, error) {
	prepared := PreparedCommand{Argv: append([]string(nil), r.cfg.Command...)}
	if r.cfg.Prepare != nil {
		prepareCtx, prepareCancel := supervisor.Context(ctx)
		derived, err := r.cfg.Prepare(prepareCtx, att)
		prepareCancel()
		if err != nil {
			return PreparedCommand{}, fmt.Errorf("runtime: prepare command: %w", err)
		}
		prepared = derived
	}
	if len(prepared.Argv) == 0 || strings.TrimSpace(prepared.Argv[0]) == "" {
		return PreparedCommand{}, errors.New("runtime: prepared execution command is empty")
	}
	return prepared, nil
}

type preparedProcess struct {
	cmd            *exec.Cmd
	pipes          *commandOutputPipes
	stdout         *lineWriter
	stderr         *lineWriter
	executorDigest *string
}

func digestExecutor(path string) (*string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	sum := sha256.New()
	if _, err := io.Copy(sum, file); err != nil {
		return nil, err
	}
	digest := "sha256:" + hex.EncodeToString(sum.Sum(nil))
	return &digest, nil
}

func (r *AttemptRunner) newPreparedProcess(ctx context.Context, prepared PreparedCommand) (*preparedProcess, error) {
	cmd := exec.CommandContext(ctx, prepared.Argv[0], prepared.Argv[1:]...)
	cmd.Dir = prepared.Dir
	if prepared.Env != nil {
		cmd.Env = append([]string(nil), prepared.Env...)
	}
	configureProcessGroup(cmd)
	cmd.Cancel = func() error { return killProcessGroup(cmd) }
	pipes, err := newCommandOutputPipes()
	if err != nil {
		return nil, fmt.Errorf("runtime: create command output pipes: %w", err)
	}
	cmd.Stdout = pipes.stdoutWriter
	cmd.Stderr = pipes.stderrWriter
	digest, err := digestExecutor(cmd.Path)
	if err != nil {
		pipes.closeFiles()
		return nil, fmt.Errorf("runtime: digest executor: %w", err)
	}
	appendLine := func(line string) { r.logbuf.Append([]byte(line)) }
	pendingLimit := byteCountForInt64(r.cfg.Policy.OfflineLogBufferBytes)
	return &preparedProcess{
		cmd:            cmd,
		pipes:          pipes,
		stdout:         &lineWriter{append: appendLine, maxPending: pendingLimit},
		stderr:         &lineWriter{append: appendLine, maxPending: pendingLimit},
		executorDigest: digest,
	}, nil
}

func (p *preparedProcess) start(cancel context.CancelFunc) error {
	if err := p.cmd.Start(); err != nil {
		p.pipes.closeFiles()
		return fmt.Errorf("runtime: start command: %w", err)
	}
	if err := p.pipes.closeWriters(); err != nil {
		cancel()
		_ = p.cmd.Wait()
		p.pipes.closeFiles()
		return fmt.Errorf("runtime: close command output pipes: %w", errors.Join(errCommandOutputCopy, err))
	}
	p.pipes.startCopies(p.stdout, p.stderr)
	return nil
}

// Run executes cfg.Command under the attempt lease. It returns the process
// exit code when completion reached the control plane; cancellation by the
// self-fence is reported as 125 and is intentionally not completed back.
func (r *AttemptRunner) Run(ctx context.Context, attemptID string) (exitCode int, runErr error) {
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
	if att.CancelRequested {
		return r.completeCancellationBeforeStart(ctx, attemptID, att.FenceToken, fenceEpoch, time.Time{})
	}

	supervisor := r.startLeaseSupervisor(ctx, attemptID, att.FenceToken, hb, fenceEpoch)
	defer supervisor.Stop()

	prepared, err := r.prepareExecutionCommand(ctx, att, supervisor)
	if err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, wallClockUsageStartedAtFromError(err))
	}
	defer cleanupPreparedCommand(prepared.Cleanup, &runErr)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timeout, timeoutTimer, timeoutDeadline, timeoutExpired := newExecutionTimeoutTimer(prepared)
	if timeoutExpired {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, errImpactExecutionTimeout, prepared.WallClockUsageStartedAt)
	}
	defer stopExecutionTimeoutTimer(timeoutTimer)
	if code, aborted, err := r.abortBeforeStart(ctx, attemptID, att.FenceToken, supervisor, prepared.WallClockUsageStartedAt); aborted {
		return code, err
	}
	process, err := r.newPreparedProcess(runCtx, prepared)
	if err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, prepared.WallClockUsageStartedAt)
	}
	if code, aborted, err := r.abortBeforeStart(ctx, attemptID, att.FenceToken, supervisor, prepared.WallClockUsageStartedAt); aborted {
		process.pipes.closeFiles()
		return code, err
	}
	if err := process.start(cancel); err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, prepared.WallClockUsageStartedAt)
	}
	processDone := make(chan error, 1)
	go func() { processDone <- process.cmd.Wait() }()
	done := make(chan commandWaitResult, 1)
	go func() { done <- r.waitForProcessAndCopies(processDone, process.cmd, process.pipes) }()
	result := r.waitForSupervisedCommand(ctx, cancel, done, process.pipes, supervisor, timeout, timeoutDeadline)
	process.stdout.Flush()
	process.stderr.Flush()
	if result.cancelledByFence || fenceFired(result.fenceEpoch) {
		return 125, nil
	}

	return r.completeCommandResult(ctx, attemptID, att.FenceToken, result, process.executorDigest, prepared.WallClockUsageStartedAt)
}

func cleanupPreparedCommand(cleanup func() error, runErr *error) {
	if cleanup == nil {
		return
	}
	if err := cleanup(); err != nil && *runErr == nil {
		*runErr = fmt.Errorf("runtime: cleanup execution workspace: %w", err)
	}
}

func (r *AttemptRunner) completeCommandResult(ctx context.Context, attemptID string, fenceToken int64, result attemptWaitResult, executorDigest *string, usageStartedAt time.Time) (int, error) {
	finalCtx, finalCancel := contextUntilFence(ctx, result.fenceEpoch)
	defer finalCancel()
	exitCode := commandExitCode(result.waitErr, result.cancelRequested, result.timedOut)
	errFlush, errComplete := r.flushAndComplete(finalCtx, attemptID, fenceToken, result, exitCode, executorDigest, usageStartedAt)
	if leaseConflict(errFlush) || leaseConflict(errComplete) || fenceFired(result.fenceEpoch) {
		return 125, nil
	}
	if err := finishError(errFlush, errComplete); err != nil {
		return exitCode, err
	}
	if errors.Is(result.waitErr, errOutputDrainDeadline) || (result.waitErr != nil && exitCode == 0) {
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
