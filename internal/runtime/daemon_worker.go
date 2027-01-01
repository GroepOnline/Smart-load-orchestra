package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

func (d *Daemon) tryRegisterInFlight(attemptID string) (inFlightSignals, bool) {
	d.inFlightMu.Lock()
	defer d.inFlightMu.Unlock()
	if _, exists := d.inFlight[attemptID]; exists {
		return inFlightSignals{}, false
	}
	entry := &inFlightAttempt{
		cancelSig: newOnceSignal(),
		evictSig:  newOnceSignal(),
	}
	if d.evicted {
		entry.evict()
	}
	d.inFlight[attemptID] = entry
	return inFlightSignals{cancelCh: entry.cancelSig.ch, evictCh: entry.evictSig.ch}, true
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

func (d *Daemon) runWorkerSlot(attemptCtx context.Context, cancelWait context.CancelFunc, sem chan struct{}, wg *sync.WaitGroup, attemptID string, sigs inFlightSignals) {
	defer func() {
		d.releaseSlot(sem, attemptID)
		wg.Done()
	}()
	if err := d.executeAttempt(attemptCtx, attemptID, sigs); err != nil {
		d.recordFatalErr(err)
		if cancelWait != nil {
			cancelWait()
		}
	}
}

func (d *Daemon) buildAttemptRunner(sigs inFlightSignals) (*AttemptRunner, error) {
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
	attemptCfg.ExternalCancel = sigs.cancelCh
	attemptCfg.ExternalEvict = sigs.evictCh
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

func (d *Daemon) executeAttempt(attemptCtx context.Context, attemptID string, sigs inFlightSignals) error {
	runner, err := d.buildAttemptRunner(sigs)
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
