package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/coder/websocket"
)

// DaemonNodePlane extends NodePlane with offer-channel discovery so the
// continuous daemon loop can run against *NodeClient or a test double.
type DaemonNodePlane interface {
	NodePlane
	OpenOfferChannel(ctx context.Context) (*websocket.Conn, error)
}

// AttemptSummary is written as one newline-delimited JSON record to stdout for
// each finished attempt processed by the daemon loop.
type AttemptSummary struct {
	AttemptID string `json:"attempt_id"`
	ExitCode  int    `json:"exit_code"`
	OK        bool   `json:"ok"`
}

// DaemonConfig configures a bounded multi-slot background worker daemon.
type DaemonConfig struct {
	Runner  RunnerConfig
	Clock   domain.Clock
	Stdout  io.Writer
	Stderr  io.Writer
	OnFence func(FenceEvent)
}

func (c DaemonConfig) validate() error {
	if err := c.Runner.validate(); err != nil {
		return err
	}
	if c.Clock == nil {
		return errors.New("runtime: clock is required")
	}
	return nil
}

type daemonWriters struct {
	logMu    sync.Mutex
	stdoutMu sync.Mutex
}

type daemonSlotState struct {
	activeSlots atomic.Int64
	draining    atomic.Bool
}

type inFlightAttempt struct {
	cancelCh   chan struct{}
	cancelOnce sync.Once
}

func (a *inFlightAttempt) cancel() {
	a.cancelOnce.Do(func() {
		close(a.cancelCh)
	})
}

type daemonInFlight struct {
	inFlightMu sync.Mutex
	inFlight   map[string]*inFlightAttempt
}

type daemonFatalErr struct {
	fatalErrMu sync.Mutex
	fatalErr   error
}

// Daemon runs a persistent multi-slot worker loop: it maintains one daemon
// heartbeat loop reporting remaining slots and fresh PSI samples, keeps the
// offer WebSocket open across offers with bounded exponential reconnect
// backoff, runs up to AvailableSlots concurrent attempts with isolated
// self-fencing and log buffers, and drains cleanly on shutdown signals.
type Daemon struct {
	node    DaemonNodePlane
	cfg     DaemonConfig
	stdout  io.Writer
	stderr  io.Writer
	onFence func(FenceEvent)

	daemonWriters
	daemonSlotState
	hbNotify chan struct{}
	daemonInFlight
	daemonFatalErr
}

// NewDaemon validates cfg and returns a multi-slot continuous daemon runner.
func NewDaemon(node DaemonNodePlane, cfg DaemonConfig) (*Daemon, error) {
	if node == nil {
		return nil, errors.New("runtime: nil node plane")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	stdout := cfg.Stdout
	if stdout == nil {
		stdout = io.Discard
	}
	stderr := cfg.Stderr
	if stderr == nil {
		stderr = io.Discard
	}
	onFence := cfg.OnFence
	if onFence == nil {
		onFence = func(FenceEvent) {}
	}
	return &Daemon{
		node:     node,
		cfg:      cfg,
		stdout:   stdout,
		stderr:   stderr,
		onFence:  onFence,
		hbNotify: make(chan struct{}, 1),
		inFlight: make(map[string]*inFlightAttempt),
	}, nil
}

func (d *Daemon) logErr(format string, args ...any) {
	d.logMu.Lock()
	defer d.logMu.Unlock()
	_, _ = fmt.Fprintf(d.stderr, format, args...)
}

// Run executes the persistent multi-slot daemon loop until intakeCtx is
// cancelled (graceful drain) or attemptCtx is cancelled (immediate abort).
func (d *Daemon) Run(intakeCtx, attemptCtx context.Context) error {
	if intakeCtx == nil {
		return errors.New("runtime: intake context is required")
	}
	if attemptCtx == nil {
		return errors.New("runtime: attempt context is required")
	}

	d.resetRunState()
	if intakeCtx.Err() != nil || attemptCtx.Err() != nil {
		d.draining.Store(true)
		d.sendDrainHeartbeat(attemptCtx)
		return d.drainResult(attemptCtx)
	}

	hbCtx, stopHB := context.WithCancel(attemptCtx)
	hbDone := d.startHeartbeatLoop(hbCtx)

	stopDrainWatch := d.watchIntakeCancel(intakeCtx)
	var wg sync.WaitGroup
	d.dispatchOfferStream(intakeCtx, attemptCtx, &wg)
	stopDrainWatch()

	d.draining.Store(true)
	d.notifyHeartbeat()
	wg.Wait()

	stopHB()
	<-hbDone
	d.sendDrainHeartbeat(attemptCtx)
	return d.finishRun(attemptCtx)
}

func (d *Daemon) resetRunState() {
	d.draining.Store(false)
	d.activeSlots.Store(0)
	d.inFlightMu.Lock()
	clear(d.inFlight)
	d.inFlightMu.Unlock()
	d.fatalErrMu.Lock()
	d.fatalErr = nil
	d.fatalErrMu.Unlock()
}

func (d *Daemon) watchIntakeCancel(intakeCtx context.Context) func() {
	stopWatch := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-stopWatch:
			return
		case <-intakeCtx.Done():
			d.draining.Store(true)
			d.logErr("chef-runner: shutdown signal received; draining active attempts\n")
			d.notifyHeartbeat()
		}
	}()
	return func() {
		close(stopWatch)
		<-done
	}
}

func (d *Daemon) dispatchOfferStream(intakeCtx, attemptCtx context.Context, wg *sync.WaitGroup) {
	waitCtx, cancelWait := context.WithCancel(intakeCtx)
	stopAfter := context.AfterFunc(attemptCtx, cancelWait)
	defer func() {
		stopAfter()
		cancelWait()
	}()

	totalSlots := d.cfg.Runner.AvailableSlots
	if totalSlots <= 0 {
		<-waitCtx.Done()
		return
	}
	sem := make(chan struct{}, totalSlots)
	backoff := d.initialBackoff()
	maxDelay := d.maxBackoff()

	for waitCtx.Err() == nil && d.fatalError() == nil && !d.draining.Load() {
		conn, err := d.node.OpenOfferChannel(waitCtx)
		if err != nil {
			if waitCtx.Err() != nil || d.draining.Load() {
				return
			}
			d.logErr("chef-runner: open offer channel: %v\n", err)
			if !waitBackoff(waitCtx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, maxDelay)
			continue
		}
		receivedFrame, connErr := d.pumpOfferConn(waitCtx, intakeCtx, attemptCtx, cancelWait, conn, sem, wg)
		_ = conn.CloseNow()
		if receivedFrame {
			backoff = d.initialBackoff()
		}
		if waitCtx.Err() != nil || d.fatalError() != nil || d.draining.Load() {
			return
		}
		if connErr != nil {
			d.logErr("chef-runner: offer channel disconnected: %v\n", connErr)
		}
		if !waitBackoff(waitCtx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, maxDelay)
	}
}

func (d *Daemon) pumpOfferConn(
	waitCtx, intakeCtx, attemptCtx context.Context,
	cancelWait context.CancelFunc,
	conn *websocket.Conn,
	sem chan struct{},
	wg *sync.WaitGroup,
) (bool, error) {
	receivedFrame := false
	for {
		if waitCtx.Err() != nil || d.fatalError() != nil || d.draining.Load() {
			return receivedFrame, nil //nolint:nilerr // clean shutdown on wait context cancellation, drain, or fatal error
		}
		frame, err := ReadNodeFrame(waitCtx, conn)
		if err != nil {
			return receivedFrame, err
		}
		receivedFrame = true
		switch frame.Type {
		case "drain":
			_ = WriteNodeAck(waitCtx, conn, frame.Sequence, frame.Type, d.initialBackoff())
			d.draining.Store(true)
			d.logErr("chef-runner: remote drain requested; draining active attempts\n")
			d.notifyHeartbeat()
			if cancelWait != nil {
				cancelWait()
			}
			return receivedFrame, nil
		case "cancel":
			_ = WriteNodeAck(waitCtx, conn, frame.Sequence, frame.Type, d.initialBackoff())
			d.signalInFlightCancel(frame.AttemptID)
			continue
		case "offer":
			if !d.dispatchOfferFrame(waitCtx, intakeCtx, attemptCtx, cancelWait, sem, wg, frame.AttemptID) {
				return receivedFrame, nil
			}
		}
	}
}

func (d *Daemon) dispatchOfferFrame(
	waitCtx, intakeCtx, attemptCtx context.Context,
	cancelWait context.CancelFunc,
	sem chan struct{},
	wg *sync.WaitGroup,
	attemptID string,
) bool {
	if intakeCtx.Err() != nil || attemptCtx.Err() != nil || d.fatalError() != nil || d.draining.Load() {
		return false
	}
	select {
	case <-waitCtx.Done():
		return false
	case sem <- struct{}{}:
	}
	cancelCh, ok := d.tryRegisterInFlight(attemptID)
	if !ok {
		<-sem
		return true
	}
	d.activeSlots.Add(1)
	d.notifyHeartbeat()
	wg.Add(1)
	go d.runWorkerSlot(attemptCtx, cancelWait, sem, wg, attemptID, cancelCh)
	return true
}

func (d *Daemon) drainResult(attemptCtx context.Context) error {
	if attemptCtx.Err() != nil {
		return attemptCtx.Err()
	}
	return nil
}

func (d *Daemon) finishRun(attemptCtx context.Context) error {
	if err := d.drainResult(attemptCtx); err != nil {
		return err
	}
	return d.fatalError()
}

func (d *Daemon) initialBackoff() time.Duration {
	return msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs)
}

func (d *Daemon) maxBackoff() time.Duration {
	return msDuration(d.cfg.Runner.Policy.RunningLeaseTTLMs)
}

func nextBackoff(current, limit time.Duration) time.Duration {
	if current >= limit || current > limit/2 {
		return limit
	}
	return current * 2
}

func waitBackoff(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// CloseWebSocketBounded closes conn with a normal close frame, but returns as
// soon as ctx is done so a peer that never reads or replies cannot stall
// shutdown for coder/websocket's fixed 5-second close handshake timeout.
func CloseWebSocketBounded(ctx context.Context, conn *websocket.Conn, reason string) {
	if conn == nil {
		return
	}
	if ctx.Err() != nil {
		_ = conn.CloseNow()
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = conn.Close(websocket.StatusNormalClosure, reason)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}
