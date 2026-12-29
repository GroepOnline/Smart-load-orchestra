package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"time"
)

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
	artifactFailed    bool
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
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict && apiErr.Problem.Code != "ERR_IDEMPOTENCY_CONFLICT"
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
		var ok bool
		fenceEpoch, ok = r.fence.Rearm(fenceEpoch, renewed.LeaseExpiresAtMs)
		if !ok {
			return fenceEpoch, logOffset, true, false
		}
		cancelRequested = renewed.CancelRequested
	case leaseConflict(renewErr) || fenceFired(fenceEpoch):
		return fenceEpoch, logOffset, true, false
	}
	if ctx.Err() != nil {
		return fenceEpoch, logOffset, fenceFired(fenceEpoch), cancelRequested
	}
	if !r.cfg.DisableHeartbeats {
		freshHB := hb
		_ = attachHeartbeatPSI(&freshHB, r.cfg.PSI, r.cfg.Clock)
		if err := r.node.Heartbeat(fenceCtx, freshHB); err == nil && fenceFired(fenceEpoch) {
			return fenceEpoch, logOffset, true, false
		}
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
	return finalizeSupervisedWait(supervisor, r.waitForSupervisedCommand(ctx, cancel, done, pipes, supervisor, timeout, timeoutDeadline))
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
		out.cancelRequested = true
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
	return out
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
