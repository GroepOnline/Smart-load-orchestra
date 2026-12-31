package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (d *Daemon) tryRegisterInFlight(attemptID string) (<-chan struct{}, bool) {
	d.inFlightMu.Lock()
	defer d.inFlightMu.Unlock()
	if _, exists := d.inFlight[attemptID]; exists {
		return nil, false
	}
	entry := &inFlightAttempt{
		cancelCh: make(chan struct{}),
	}
	d.inFlight[attemptID] = entry
	return entry.cancelCh, true
}

func (d *Daemon) signalInFlightCancel(attemptID string) bool {
	d.inFlightMu.Lock()
	entry, exists := d.inFlight[attemptID]
	d.inFlightMu.Unlock()
	if !exists || entry == nil {
		return false
	}
	entry.cancel()
	return true
}

func (f *daemonInFlight) cancelAll() {
	f.inFlightMu.Lock()
	entries := make([]*inFlightAttempt, 0, len(f.inFlight))
	for _, entry := range f.inFlight {
		if entry != nil {
			entries = append(entries, entry)
		}
	}
	f.inFlightMu.Unlock()
	for _, entry := range entries {
		entry.cancel()
	}
}

func enforceDrainDeadline(attemptCtx context.Context, clock domain.Clock, inFlight *daemonInFlight, frame NodeFrame) func() {
	if frame.Type != "drain" {
		return func() {}
	}
	if frame.Force {
		inFlight.cancelAll()
		return func() {}
	}
	if frame.DrainDeadlineAt == nil {
		return func() {}
	}
	remaining := frame.DrainDeadlineAt.Sub(clock.Now())
	if remaining <= 0 {
		inFlight.cancelAll()
		return func() {}
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-stop:
		case <-attemptCtx.Done():
		case <-timer.C:
			inFlight.cancelAll()
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

func (d *Daemon) releaseSlot(sem chan struct{}, attemptID string) {
	d.inFlightMu.Lock()
	delete(d.inFlight, attemptID)
	d.inFlightMu.Unlock()
	d.activeSlots.Add(-1)
	<-sem
	d.notifyHeartbeat()
}

func (d *Daemon) recordFatalErr(err error) {
	if err == nil {
		return
	}
	d.fatalErrMu.Lock()
	if d.fatalErr == nil {
		d.fatalErr = err
	}
	d.fatalErrMu.Unlock()
}

func (d *Daemon) fatalError() error {
	d.fatalErrMu.Lock()
	defer d.fatalErrMu.Unlock()
	return d.fatalErr
}

func (d *Daemon) runWorkerSlot(attemptCtx context.Context, cancelWait context.CancelFunc, sem chan struct{}, wg *sync.WaitGroup, attemptID string, cancelCh <-chan struct{}) {
	defer func() {
		d.releaseSlot(sem, attemptID)
		wg.Done()
	}()
	if err := d.executeAttempt(attemptCtx, attemptID, cancelCh); err != nil {
		d.recordFatalErr(err)
		if cancelWait != nil {
			cancelWait()
		}
	}
}

func (d *Daemon) buildAttemptRunner(cancelCh <-chan struct{}) (*AttemptRunner, error) {
	fence, err := NewSelfFence(d.cfg.Runner.Policy, d.cfg.Clock, d.onFence)
	if err != nil {
		return nil, fmt.Errorf("runtime: self fence: %w", err)
	}
	logbuf, err := NewLogBuffer(d.cfg.Runner.Policy.OfflineLogBufferBytes)
	if err != nil {
		return nil, fmt.Errorf("runtime: log buffer: %w", err)
	}
	attemptCfg := d.cfg.Runner
	attemptCfg.AvailableSlots = 0
	attemptCfg.DisableHeartbeats = true
	attemptCfg.ExternalCancel = cancelCh
	if attemptCfg.Clock == nil {
		attemptCfg.Clock = d.cfg.Clock
	}
	if attemptCfg.OnCleanupError == nil {
		attemptCfg.OnCleanupError = func(err error) {
			d.logErr("chef-runner: %v\n", err)
		}
	}
	if attemptCfg.OnPSIError == nil {
		attemptCfg.OnPSIError = func(err error) {
			d.logErr("chef-runner: read psi: %v\n", err)
		}
	}
	return NewAttemptRunner(d.node, attemptCfg, fence, logbuf)
}

func (d *Daemon) executeAttempt(attemptCtx context.Context, attemptID string, cancelCh <-chan struct{}) error {
	runner, err := d.buildAttemptRunner(cancelCh)
	if err != nil {
		return err
	}
	code, runErr := runner.Run(attemptCtx, attemptID)
	if runErr != nil {
		d.logErr("chef-runner: attempt %q: %v\n", attemptID, runErr)
	}
	summary := AttemptSummary{
		AttemptID: attemptID,
		ExitCode:  code,
		OK:        runErr == nil && code == 0,
	}
	d.stdoutMu.Lock()
	encErr := json.NewEncoder(d.stdout).Encode(summary)
	d.stdoutMu.Unlock()
	if encErr != nil {
		d.logErr("chef-runner: encode result: %v\n", encErr)
		return fmt.Errorf("runtime: encode attempt summary: %w", encErr)
	}
	return nil
}
