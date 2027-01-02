package runtime

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"os/exec"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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

// completeAttemptAndDisarm retires the watchdog only after the control plane
// acknowledges the terminal mutation. Rejected or uncertain completion must
// remain fenced, and Disarm never clears an epoch that has already fired.
func (r *AttemptRunner) completeAttemptAndDisarm(ctx context.Context, attemptID string, fenceToken int64, completion Completion) error {
	_, err := r.node.CompleteAttempt(ctx, attemptID, fenceToken, completion)
	if err == nil {
		r.fence.Disarm()
	}
	return err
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
	completion := Completion{
		ExitCode:       int64(exitCode),
		CompletionID:   attemptID + ":complete",
		ExecutorDigest: executorDigest,
		CacheTelemetry: result.cacheTelemetry,
		Outputs:        result.outputs,
		Summary:        result.summary,
		Annotations:    result.annotations,
	}
	// CI-03 impact-derived execution measures integer wall-clock seconds from
	// job preparation through direct workload process exit. Legacy argv execution
	// has no trustworthy unit evidence and keeps the node API's estimate fallback.
	completion.MeasuredUsage = measuredWallClockUsage(usageStartedAt, result.processFinishedAt)
	completion.MeasuredDurationMS = measuredWallClockDurationMS(usageStartedAt, result.processFinishedAt)
	completion.OutcomeClass = outcomeClassForWaitResult(result)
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
			attemptCompletion.LogComplete = new(runnerLogComplete(result.waitErr, errFlush, r.logbuf.Stats()))
			cerr = r.completeAttemptAndDisarm(ctx, attemptID, fenceToken, attemptCompletion)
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

func outcomeClassForWaitResult(result attemptWaitResult) *string {
	switch {
	case result.cancelRequested:
		return ptrOutcomeClass(domain.OutcomeClassCancelled)
	case result.evictRequested:
		return ptrOutcomeClass(domain.OutcomeClassEvicted)
	case result.timedOut:
		return ptrOutcomeClass(domain.OutcomeClassTimedOut)
	default:
		return nil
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
	return completeOutcomeBeforeStart(ctx, r, attemptID, fenceToken, fenceEpoch, usageStartedAt, domain.OutcomeClassCancelled, ":cancel", "cancellation")
}

func completeEvictionBeforeStart(ctx context.Context, r *AttemptRunner, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, usageStartedAt time.Time) (int, error) {
	return completeOutcomeBeforeStart(ctx, r, attemptID, fenceToken, fenceEpoch, usageStartedAt, domain.OutcomeClassEvicted, ":evict", "eviction")
}

func completeOutcomeBeforeStart(ctx context.Context, r *AttemptRunner, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, usageStartedAt time.Time, class domain.OutcomeClass, suffix, label string) (int, error) {
	if fenceFired(fenceEpoch) {
		return 125, nil
	}
	finishedAt := clock.Now()
	measuredUsage := ptrZeroInt64()
	measuredDurationMS := ptrZeroInt64()
	if measured := measuredWallClockUsage(usageStartedAt, finishedAt); measured != nil {
		measuredUsage = measured
		measuredDurationMS = measuredWallClockDurationMS(usageStartedAt, finishedAt)
	}
	logStats := r.logbuf.Stats()
	logComplete := logStats.DroppedBytes == 0 && logStats.DroppedChunks == 0
	completion := Completion{ExitCode: 125, CompletionID: attemptID + suffix, MeasuredUsage: measuredUsage, MeasuredDurationMS: measuredDurationMS, LogComplete: new(logComplete), OutcomeClass: ptrOutcomeClass(class)}
	if fenced, errComplete := r.completeBeforeStartWithRetry(ctx, attemptID, fenceToken, fenceEpoch, completion); fenced {
		return 125, nil
	} else if errComplete != nil {
		return 125, fmt.Errorf("runtime: complete %s: %w", label, errComplete)
	}
	return 125, nil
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
	finishedAt := clock.Now()
	if measured := measuredWallClockUsage(usageStartedAt, finishedAt); measured != nil {
		measuredUsage = measured
		measuredDurationMS = measuredWallClockDurationMS(usageStartedAt, finishedAt)
	}
	logStats := r.logbuf.Stats()
	logComplete := logStats.DroppedBytes == 0 && logStats.DroppedChunks == 0 && !errors.Is(err, errCommandOutputCopy)
	completion := Completion{ExitCode: int64(exitCode), CompletionID: attemptID + ":start", MeasuredUsage: measuredUsage, MeasuredDurationMS: measuredDurationMS, LogComplete: new(logComplete), OutcomeClass: ptrOutcomeClass(outcome)}
	if fenced, errComplete := r.completeBeforeStartWithRetry(ctx, attemptID, fenceToken, fenceEpoch, completion); fenced {
		return 125, nil
	} else if errComplete != nil {
		err = errors.Join(err, fmt.Errorf("runtime: complete attempt: %w", errComplete))
	}
	return exitCode, err
}

func (r *AttemptRunner) completeCommandResult(ctx context.Context, attemptID string, fenceToken int64, result attemptWaitResult, executorDigest *string, usageStartedAt time.Time) (int, bool, error) {
	finalCtx, finalCancel := contextUntilFence(ctx, result.fenceEpoch)
	defer finalCancel()
	exitCode := commandExitCode(result.waitErr, result.cancelRequested || result.evictRequested, result.timedOut)
	if (result.artifactFailed || result.outputFailed) && exitCode == 0 {
		exitCode = 1
	}
	errFlush, errComplete := r.flushAndComplete(finalCtx, attemptID, fenceToken, result, exitCode, executorDigest, usageStartedAt)
	if leaseConflict(errFlush) || leaseConflict(errComplete) || fenceFired(result.fenceEpoch) {
		return 125, false, nil
	}
	if err := finishError(errFlush, errComplete); err != nil {
		return exitCode, errComplete == nil, err
	}
	if errors.Is(result.waitErr, errOutputDrainDeadline) || (result.waitErr != nil && exitCode == 0) {
		return exitCode, true, fmt.Errorf("runtime: wait command: %w", result.waitErr)
	}
	return exitCode, true, nil
}

func exitCodeFor(err error) int {
	if err == nil {
		return 0
	}
	if cErr, ok := errors.AsType[*containerExitError](err); ok {
		return cErr.code
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return exitErr.ExitCode()
	}
	return 1
}
