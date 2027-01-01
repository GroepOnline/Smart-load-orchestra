package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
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
	cancelSig onceSignal
	evictSig  onceSignal
}

func (a *inFlightAttempt) cancel() {
	a.cancelSig.trigger()
}

type daemonInFlight struct {
	inFlightMu sync.Mutex
	inFlight   map[string]*inFlightAttempt
	evicted    bool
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
	drainCtrl := newDrainController(attemptCtx, d.cfg.Clock, &d.daemonInFlight)
	defer drainCtrl.Stop()
	d.dispatchOfferStream(intakeCtx, attemptCtx, &wg, drainCtrl)
	stopDrainWatch()

	d.draining.Store(true)
	d.notifyHeartbeat()
	wg.Wait()
	drainCtrl.Stop()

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
	d.evicted = false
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

func (d *Daemon) dispatchOfferStream(intakeCtx, attemptCtx context.Context, wg *sync.WaitGroup, drainCtrl *drainController) {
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
	intake := newOfferIntakeQueue(offerIntakeCapacity(totalSlots))
	dispatchDone := make(chan struct{})
	go func() {
		defer close(dispatchDone)
		d.runOfferDispatcher(waitCtx, intakeCtx, attemptCtx, cancelWait, sem, intake, wg)
	}()
	drainDoneCtx, cancelDrainDone := context.WithCancel(attemptCtx)
	drainWatcherDone := make(chan struct{})
	go func() {
		defer close(drainWatcherDone)
		<-dispatchDone
		wg.Wait()
		cancelDrainDone()
	}()
	defer func() {
		cancelWait()
		<-dispatchDone
		cancelDrainDone()
		<-drainWatcherDone
	}()

	backoff := d.initialBackoff()
	maxDelay := d.maxBackoff()

	for drainDoneCtx.Err() == nil && d.fatalError() == nil {
		connCtx := waitCtx
		if d.draining.Load() {
			connCtx = drainDoneCtx
		}
		if connCtx.Err() != nil {
			return
		}
		conn, err := d.node.OpenOfferChannel(connCtx)
		if err != nil {
			if connCtx.Err() != nil || d.fatalError() != nil {
				return
			}
			d.logErr("chef-runner: open offer channel: %v\n", err)
			if !waitBackoff(connCtx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, maxDelay)
			continue
		}
		receivedFrame, connErr := d.pumpOfferConn(waitCtx, drainDoneCtx, intakeCtx, attemptCtx, cancelWait, conn, intake, drainCtrl)
		_ = conn.CloseNow()
		if receivedFrame {
			backoff = d.initialBackoff()
		}
		if drainDoneCtx.Err() != nil || d.fatalError() != nil {
			return
		}
		if waitCtx.Err() != nil && !d.draining.Load() {
			return
		}
		if connErr != nil {
			d.logErr("chef-runner: offer channel disconnected: %v\n", connErr)
		}
		sleepCtx := waitCtx
		if d.draining.Load() {
			sleepCtx = drainDoneCtx
		}
		if !waitBackoff(sleepCtx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, maxDelay)
	}
}

func (d *Daemon) pumpOfferConn(
	waitCtx, drainDoneCtx, intakeCtx, attemptCtx context.Context,
	cancelWait context.CancelFunc,
	conn *websocket.Conn,
	intake *offerIntakeQueue,
	drainCtrl *drainController,
) (bool, error) {
	receivedFrame := false
	readCtx, cancelRead := context.WithCancel(attemptCtx)
	defer cancelRead()
	stopReadWatch := watchDrainReadGrace(drainDoneCtx, readCtx, cancelRead, d.initialBackoff())
	defer stopReadWatch()

	for {
		if d.fatalError() != nil || attemptCtx.Err() != nil {
			return receivedFrame, nil
		}
		frame, err := ReadNodeFrame(readCtx, conn)
		if err != nil {
			if isCleanDrainReadStop(drainDoneCtx, attemptCtx, d.fatalError()) {
				return receivedFrame, nil
			}
			return receivedFrame, err
		}
		receivedFrame = true
		switch frame.Type {
		case "drain":
			_ = WriteNodeAck(attemptCtx, conn, frame.Sequence, frame.Type, d.initialBackoff())
			handleDrainFrame(d, attemptCtx, cancelWait, drainCtrl, frame)
			if drainDoneCtx.Err() != nil {
				return receivedFrame, nil
			}
		case "cancel":
			_ = WriteNodeAck(attemptCtx, conn, frame.Sequence, frame.Type, d.initialBackoff())
			d.cancelAttempt(intake, frame.AttemptID)
		case "offer":
			if waitCtx.Err() == nil && !d.draining.Load() {
				_ = d.enqueueOfferFrame(intakeCtx, attemptCtx, intake, frame.AttemptID)
			}
		}
	}
}

func isCleanDrainReadStop(drainDoneCtx, attemptCtx context.Context, fatalErr error) bool {
	return drainDoneCtx.Err() != nil || fatalErr != nil || attemptCtx.Err() != nil
}

func watchDrainReadGrace(waitCtx, readCtx context.Context, cancelRead context.CancelFunc, initialBackoff time.Duration) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-readCtx.Done():
			return
		case <-waitCtx.Done():
		}
		timer := time.NewTimer(drainReadGrace(initialBackoff))
		defer timer.Stop()
		select {
		case <-readCtx.Done():
		case <-timer.C:
			cancelRead()
		}
	}()
	return func() {
		cancelRead()
		<-done
	}
}

func drainReadGrace(initialBackoff time.Duration) time.Duration {
	limit := 50 * time.Millisecond
	if initialBackoff <= 0 || initialBackoff > limit {
		return limit
	}
	return initialBackoff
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

// DiscoverAttempt opens the node offer channel, waits for a single attempt
// offer, and closes the WebSocket cleanly. When ctx is cancelled before
// completion, it returns an empty attempt ID alongside the error so callers
// never report an unstarted attempt.
func DiscoverAttempt(ctx context.Context, client DaemonNodePlane) (string, error) {
	conn, err := client.OpenOfferChannel(ctx)
	if err != nil {
		return "", fmt.Errorf("discover attempt: %w", err)
	}
	attemptID, err := WaitOffer(ctx, conn)
	if err = cmp.Or(err, ctx.Err()); err != nil {
		_ = conn.CloseNow()
		return "", fmt.Errorf("discover attempt: %w", err)
	}
	CloseWebSocketBounded(ctx, conn, "attempt discovered")
	if ctx.Err() != nil {
		return "", fmt.Errorf("discover attempt: %w", ctx.Err())
	}
	return attemptID, nil
}

// DaemonSignalContexts returns two-phase shutdown contexts for the runner
// daemon: the first SIGINT/SIGTERM cancels intakeCtx (draining in-flight work),
// and a second signal cancels attemptCtx immediately.
func DaemonSignalContexts(parent context.Context) (intakeCtx, attemptCtx context.Context, stop func()) {
	intakeCtx, cancelIntake := context.WithCancel(parent)
	attemptCtx, cancelAttempt := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(sigCh)
		select {
		case <-parent.Done():
			cancelIntake()
			cancelAttempt()
			return
		case <-attemptCtx.Done():
			cancelIntake()
			return
		case <-sigCh:
			cancelIntake()
		}
		select {
		case <-parent.Done():
			cancelAttempt()
		case <-attemptCtx.Done():
		case <-sigCh:
			cancelAttempt()
		}
	}()
	return intakeCtx, attemptCtx, func() {
		signal.Stop(sigCh)
		cancelIntake()
		cancelAttempt()
		<-done
	}
}
