package runtime

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type commandWaitResult struct {
	err               error
	processFinishedAt time.Time
}

type attemptWaitResult struct {
	waitErr           error
	cancelledByFence  bool
	cancelRequested   bool
	evictRequested    bool
	timedOut          bool
	logOffset         int64
	processFinishedAt time.Time
	fenceEpoch        <-chan struct{}
	artifactFailed    bool
	cacheTelemetry    *domain.AttemptCacheTelemetry
	outputFailed      bool
	outputs           map[string]string
	summary           string
	annotations       []domain.AttemptAnnotation
}

type commandOutputPipes struct {
	stdoutReader     *os.File
	stdoutWriter     *os.File
	stderrReader     *os.File
	stderrWriter     *os.File
	closeReadersOnce sync.Once
	copiesDone       chan error
	copyErrs         [2]error
	remaining        atomic.Int32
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
		copiesDone:   make(chan error, 1),
	}, nil
}

func (p *commandOutputPipes) closeFiles() {
	p.closeReaders()
	_ = p.stdoutWriter.Close()
	_ = p.stderrWriter.Close()
}

func (p *commandOutputPipes) closeWriters() error {
	return errors.Join(p.stdoutWriter.Close(), p.stderrWriter.Close())
}

func (p *commandOutputPipes) closeReaders() {
	p.closeReadersOnce.Do(func() {
		_ = p.stdoutReader.Close()
		_ = p.stderrReader.Close()
	})
}

var errCommandOutputCopy = errors.New("command output copy incomplete")

func copyCommandOutput(dst io.Writer, src *os.File) error {
	_, err := io.Copy(dst, src)
	closeErr := src.Close()
	if err == nil && closeErr != nil && !errors.Is(closeErr, os.ErrClosed) {
		err = closeErr
	}
	if err != nil {
		return errors.Join(errCommandOutputCopy, err)
	}
	return nil
}

func (p *commandOutputPipes) copyStream(idx int, dst io.Writer, src *os.File) {
	p.copyErrs[idx] = copyCommandOutput(dst, src)
	if p.remaining.Add(-1) == 0 {
		p.copiesDone <- errors.Join(p.copyErrs[0], p.copyErrs[1])
	}
}

func (p *commandOutputPipes) startCopies(stdout, stderr io.Writer) {
	p.remaining.Store(2)
	go p.copyStream(0, stdout, p.stdoutReader)
	go p.copyStream(1, stderr, p.stderrReader)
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

func (r *AttemptRunner) waitForSupervisedCommand(ctx context.Context, cancel context.CancelFunc, done <-chan commandWaitResult, pipes *commandOutputPipes, supervisor *attemptLeaseSupervisor, timeout <-chan time.Time, timeoutDeadline time.Time, onLeaseLost ...func()) attemptWaitResult {
	var out attemptWaitResult
	select {
	case result := <-done:
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-supervisor.LeaseLostChan():
		out.cancelledByFence = true
		cancel()
		pipes.closeReaders()
		for _, fn := range onLeaseLost {
			if fn != nil {
				fn()
			}
		}
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-supervisor.CancelRequestedChan():
		out.cancelRequested = true
		cancel()
		result := <-done
		out.waitErr = result.err
		out.processFinishedAt = result.processFinishedAt
	case <-supervisor.EvictRequestedChan():
		out.evictRequested = true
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

func killCommandProcess(cmd *exec.Cmd) error {
	if cmd.Cancel != nil {
		return cmd.Cancel()
	}
	return killProcessGroup(cmd)
}

// waitForProcessAndCopies bounds only the post-exit output drain. A descendant
// that inherits the command pipes must not keep renewing the attempt lease
// after the direct workload process has exited.
func (r *AttemptRunner) waitForProcessAndCopies(runCtx context.Context, processDone <-chan error, cmd *exec.Cmd, pipes *commandOutputPipes) commandWaitResult {
	waitErr := <-processDone
	processFinishedAt := clock.Now()
	if runCtx.Err() != nil {
		_ = killCommandProcess(cmd)
	}
	select {
	case copyErr := <-pipes.copiesDone:
		return commandWaitResult{err: joinCommandErrors(waitErr, copyErr), processFinishedAt: processFinishedAt}
	default:
	}
	timer := time.NewTimer(msDuration(r.cfg.Policy.OutputDrainTimeoutMs))
	defer timer.Stop()
	select {
	case copyErr := <-pipes.copiesDone:
		return commandWaitResult{err: joinCommandErrors(waitErr, copyErr), processFinishedAt: processFinishedAt}
	case <-timer.C:
		select {
		case copyErr := <-pipes.copiesDone:
			return commandWaitResult{err: joinCommandErrors(waitErr, copyErr), processFinishedAt: processFinishedAt}
		default:
		}
	}

	drainErr := errOutputDrainDeadline
	if err := killCommandProcess(cmd); err != nil && !errors.Is(err, os.ErrProcessDone) {
		drainErr = errors.Join(drainErr, fmt.Errorf("kill command process group: %w", err))
	}
	pipes.closeReaders()
	copyErr := <-pipes.copiesDone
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
		timerStarted := clock.Now()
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
