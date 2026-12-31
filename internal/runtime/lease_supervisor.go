package runtime

import (
	"context"
	"errors"
	"sync"
	"time"
)

type leaseSupervisorState struct {
	fenceEpoch      <-chan struct{}
	logOffset       int64
	leaseLost       bool
	cancelRequested bool
}

type supervisorLifecycle struct {
	done     chan struct{}
	stopOnce sync.Once
}

type supervisorSignals struct {
	leaseLostCh       chan struct{}
	cancelRequestedCh chan struct{}
}

// attemptLeaseSupervisor maintains a single attempt-scoped renewal, heartbeat,
// self-fence observation, and log-flush loop across preparation, process
// startup, and workload execution.
type attemptLeaseSupervisor struct {
	runner         *AttemptRunner
	attemptID      string
	fenceToken     int64
	hb             Heartbeat
	externalCancel <-chan struct{}

	loopCtx    context.Context
	loopCancel context.CancelFunc
	supervisorLifecycle
	supervisorSignals

	mu    sync.Mutex
	state leaseSupervisorState
}

func (r *AttemptRunner) startLeaseSupervisor(ctx context.Context, attemptID string, fenceToken int64, hb Heartbeat, fenceEpoch <-chan struct{}) *attemptLeaseSupervisor {
	loopCtx, loopCancel := context.WithCancel(ctx)
	s := &attemptLeaseSupervisor{
		runner:            r,
		attemptID:         attemptID,
		fenceToken:        fenceToken,
		hb:                hb,
		externalCancel:    r.cfg.ExternalCancel,
		loopCtx:           loopCtx,
		loopCancel:        loopCancel,
		done:              make(chan struct{}),
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state: leaseSupervisorState{
			fenceEpoch: fenceEpoch,
		},
	}
	go s.run(fenceEpoch)
	return s
}

func (s *attemptLeaseSupervisor) run(fenceEpoch <-chan struct{}) {
	defer close(s.done)

	if fenceFired(fenceEpoch) {
		s.markLeaseLost(fenceEpoch)
		return
	}

	extCancel := s.externalCancel
	if extCancel != nil {
		select {
		case <-extCancel:
			s.markCancelRequested(fenceEpoch)
			extCancel = nil
		default:
		}
	}

	interval := msDuration(s.runner.cfg.Policy.HeartbeatIntervalMs)
	ticker := newTicker(runnerClock(s.runner), interval)
	defer ticker.Stop()

	var logOffset int64
	for {
		select {
		case <-s.loopCtx.Done():
			if fenceFired(fenceEpoch) {
				s.markLeaseLost(fenceEpoch)
			}
			return
		case <-fenceEpoch:
			s.markLeaseLost(fenceEpoch)
			return
		case <-extCancel:
			s.markCancelRequested(fenceEpoch)
			extCancel = nil
		case <-ticker.Chan():
			nextEpoch, nextOffset, fenced, cancelRequested := s.runner.tickLease(s.loopCtx, s.attemptID, s.fenceToken, s.hb, fenceEpoch, logOffset)
			fenceEpoch = nextEpoch
			logOffset = nextOffset
			s.updateProgress(fenceEpoch, logOffset)
			if fenced || fenceFired(fenceEpoch) {
				s.markLeaseLost(fenceEpoch)
				return
			}
			if cancelRequested {
				s.markCancelRequested(fenceEpoch)
			}
		}
	}
}

func (s *attemptLeaseSupervisor) updateProgress(fenceEpoch <-chan struct{}, logOffset int64) {
	s.mu.Lock()
	s.state.fenceEpoch = fenceEpoch
	s.state.logOffset = logOffset
	s.mu.Unlock()
}

func (s *attemptLeaseSupervisor) markLeaseLost(fenceEpoch <-chan struct{}) {
	s.mu.Lock()
	s.state.fenceEpoch = fenceEpoch
	if !s.state.leaseLost {
		s.state.leaseLost = true
		close(s.leaseLostCh)
	}
	s.mu.Unlock()
}

func (s *attemptLeaseSupervisor) markCancelRequested(fenceEpoch <-chan struct{}) {
	s.mu.Lock()
	s.state.fenceEpoch = fenceEpoch
	if !s.state.cancelRequested {
		s.state.cancelRequested = true
		close(s.cancelRequestedCh)
	}
	s.mu.Unlock()
}

// Stop cancels the supervisor loop, waits for its goroutine to exit, and
// returns the final observed lease state and flushed log offset.
func (s *attemptLeaseSupervisor) Stop() leaseSupervisorState {
	s.stopOnce.Do(func() {
		s.loopCancel()
	})
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if fenceFired(s.state.fenceEpoch) && !s.state.leaseLost {
		s.state.leaseLost = true
		close(s.leaseLostCh)
	}
	return s.state
}

func (s *attemptLeaseSupervisor) LeaseLostChan() <-chan struct{} {
	return s.leaseLostCh
}

func (s *attemptLeaseSupervisor) CancelRequestedChan() <-chan struct{} {
	return s.cancelRequestedCh
}

func (s *attemptLeaseSupervisor) LeaseLost() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.leaseLost || fenceFired(s.state.fenceEpoch)
}

func (s *attemptLeaseSupervisor) CancelRequested() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.cancelRequested
}

// Context derives a child context that is cancelled immediately when the
// supervisor observes lease loss (self-fence or conflict) or canonical
// cancellation.
func (s *attemptLeaseSupervisor) Context(ctx context.Context) (context.Context, context.CancelFunc) {
	childCtx, cancel := context.WithCancel(ctx)
	if s.LeaseLost() || s.CancelRequested() {
		cancel()
		return childCtx, cancel
	}
	go func() {
		select {
		case <-s.leaseLostCh:
			cancel()
		case <-s.cancelRequestedCh:
			cancel()
		case <-childCtx.Done():
		}
	}()
	return childCtx, cancel
}

// LeaseContext derives a child context that is cancelled immediately when the
// supervisor observes lease loss (self-fence or conflict), without conflating
// post-exit canonical cancellation with lease loss.
func (s *attemptLeaseSupervisor) LeaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	childCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	lost := s.state.leaseLost || fenceFired(s.state.fenceEpoch)
	fenceEpoch := s.state.fenceEpoch
	s.mu.Unlock()
	if lost {
		cancel()
		return childCtx, cancel
	}
	go func() {
		select {
		case <-s.leaseLostCh:
			cancel()
		case <-fenceEpoch:
			cancel()
		case <-childCtx.Done():
		}
	}()
	return childCtx, cancel
}

func mergeLeaseSupervisorState(result attemptWaitResult, state leaseSupervisorState) attemptWaitResult {
	result.logOffset = state.logOffset
	result.fenceEpoch = state.fenceEpoch
	if state.leaseLost || fenceFired(state.fenceEpoch) {
		result.cancelledByFence = true
	}
	if state.cancelRequested {
		result.cancelRequested = true
	}
	return result
}

func finalizeSupervisedWait(supervisor *attemptLeaseSupervisor, out attemptWaitResult) attemptWaitResult {
	return mergeLeaseSupervisorState(out, supervisor.Stop())
}

func (r *AttemptRunner) completeBeforeStartWithRetry(ctx context.Context, attemptID string, fenceToken int64, fenceEpoch <-chan struct{}, completion Completion) (bool, error) {
	interval := msDuration(r.cfg.Policy.HeartbeatIntervalMs)
	fenceCtx, cancel := contextUntilFence(ctx, fenceEpoch)
	defer cancel()
	for {
		if fenceFired(fenceEpoch) {
			return true, nil
		}
		errComplete := r.completeAttemptAndDisarm(fenceCtx, attemptID, fenceToken, completion)
		if errComplete == nil {
			return false, nil
		}
		if fenceFired(fenceEpoch) {
			return true, nil
		}
		if leaseConflict(errComplete) || !retryableNodeErr(errComplete) {
			return false, errComplete
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			if fenceFired(fenceEpoch) {
				return true, nil
			}
			return false, ctx.Err()
		case <-fenceEpoch:
			timer.Stop()
			return true, nil
		case <-timer.C:
		}
	}
}

func (r *AttemptRunner) handlePreStartFailure(ctx context.Context, attemptID string, fenceToken int64, supervisor *attemptLeaseSupervisor, err error, usageStartedAt time.Time) (int, error) {
	state := supervisor.Stop()
	if state.leaseLost || fenceFired(state.fenceEpoch) {
		return 125, nil
	}
	if errors.Is(err, errCancellationRequested) || state.cancelRequested {
		return r.completeCancellationBeforeStart(ctx, attemptID, fenceToken, state.fenceEpoch, usageStartedAt)
	}
	return r.completeStartFailure(ctx, attemptID, fenceToken, state.fenceEpoch, err, usageStartedAt)
}

func (r *AttemptRunner) abortBeforeStart(ctx context.Context, attemptID string, fenceToken int64, supervisor *attemptLeaseSupervisor, usageStartedAt time.Time) (int, bool, error) {
	if !supervisor.LeaseLost() && !supervisor.CancelRequested() {
		return 0, false, nil
	}
	state := supervisor.Stop()
	if state.leaseLost || fenceFired(state.fenceEpoch) {
		return 125, true, nil
	}
	code, err := r.completeCancellationBeforeStart(ctx, attemptID, fenceToken, state.fenceEpoch, usageStartedAt)
	return code, true, err
}
