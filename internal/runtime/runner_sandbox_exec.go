package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
)

// Class A maximum cached OCI image digests advertised per node heartbeat,
// matching node-v1.yaml Heartbeat.cached_image_digests.maxItems.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/api/openapi/node-v1.yaml
// checked: 2026-12-31
const heartbeatMaxCachedImages = 64

func (h Heartbeat) validateCachedImages() error {
	if len(h.CachedImageDigests) > heartbeatMaxCachedImages {
		return fmt.Errorf("runtime: heartbeat cached_image_digests count %d exceeds maximum %d", len(h.CachedImageDigests), heartbeatMaxCachedImages)
	}
	for _, digest := range h.CachedImageDigests {
		if !sigstoreverify.IsValidSHA256Digest(digest) {
			return fmt.Errorf("runtime: heartbeat cached image digest %q must be canonical sha256", digest)
		}
	}
	return nil
}

type containerExitError struct {
	code int
	err  error
}

func (e *containerExitError) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return fmt.Sprintf("container exited with status %d", e.code)
}

func (e *containerExitError) Unwrap() error { return e.err }

func attachHeartbeatCachedImages(ctx context.Context, hb *Heartbeat, provider func(context.Context) ([]string, error), timeout time.Duration) error {
	if hb == nil || provider == nil {
		return nil
	}
	queryCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		queryCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	rawDigests, err := provider(queryCtx)
	if len(rawDigests) == 0 {
		return err
	}
	seen := make(map[string]struct{}, len(rawDigests))
	out := make([]string, 0, min(len(rawDigests), heartbeatMaxCachedImages))
	for _, raw := range rawDigests {
		d := strings.ToLower(strings.TrimSpace(raw))
		if !sigstoreverify.IsValidSHA256Digest(d) {
			continue
		}
		if _, dup := seen[d]; dup {
			continue
		}
		seen[d] = struct{}{}
		out = append(out, d)
	}
	slices.Sort(out)
	if len(out) > heartbeatMaxCachedImages {
		out = out[:heartbeatMaxCachedImages]
	}
	if len(out) > 0 {
		hb.CachedImageDigests = out
	}
	return err
}

func runDirectSandbox(
	ctx context.Context,
	runCtx context.Context,
	r *AttemptRunner,
	cancel context.CancelFunc,
	attemptID string,
	fenceToken int64,
	prepared PreparedCommand,
	supervisor *attemptLeaseSupervisor,
	timeout <-chan time.Time,
	timeoutDeadline time.Time,
) (int, bool, error) {
	annotations := &runtimeoutputs.AnnotationCollector{}
	appendLine := func(line string) {
		annotations.ObserveLine(line)
		r.logbuf.Append([]byte(line))
	}
	pendingLimit := byteCountForInt64(r.cfg.Policy.OfflineLogBufferBytes)
	stdout := &lineWriter{append: appendLine, maxPending: pendingLimit}
	stderr := &lineWriter{append: appendLine, maxPending: pendingLimit}

	done := make(chan commandWaitResult, 1)
	go func() {
		code, err := prepared.Sandbox.Execute(runCtx, stdout, stderr)
		done <- commandWaitResult{err: sandboxWaitErr(code, err), processFinishedAt: clock.Now()}
	}()

	var waitRes attemptWaitResult
	select {
	case finished := <-done:
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-supervisor.LeaseLostChan():
		waitRes.cancelledByFence = true
		cancel()
		cleanupPreparedSecrets(prepared, r.reportCleanupError)
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-supervisor.CancelRequestedChan():
		waitRes.cancelRequested = true
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-r.cfg.ExternalCancel:
		waitRes.cancelRequested = true
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-supervisor.EvictRequestedChan():
		waitRes.evictRequested = true
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-r.cfg.ExternalEvict:
		waitRes.evictRequested = true
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-timeout:
		waitRes.timedOut = true
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	case <-ctx.Done():
		cancel()
		finished := <-done
		waitRes.waitErr = finished.err
		waitRes.processFinishedAt = finished.processFinishedAt
	}
	if !timeoutDeadline.IsZero() && !waitRes.processFinishedAt.IsZero() && waitRes.processFinishedAt.After(timeoutDeadline) && waitRes.waitErr != nil {
		waitRes.timedOut = true
	}

	proc := &preparedProcess{
		stdout:         stdout,
		stderr:         stderr,
		annotations:    annotations,
		executorDigest: prepared.Sandbox.ExecutorDigest,
	}
	return r.finishSupervisedExecution(ctx, attemptID, fenceToken, prepared, proc, supervisor, waitRes)
}

func sandboxWaitErr(code int, err error) error {
	if err != nil {
		if code != 0 {
			return &containerExitError{code: code, err: err}
		}
		return err
	}
	if code != 0 {
		return &containerExitError{code: code}
	}
	return nil
}
