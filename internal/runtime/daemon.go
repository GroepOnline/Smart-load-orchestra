package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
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

// DaemonConfig configures a sequential single-slot background worker loop.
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

// Daemon runs a continuous single-slot worker loop: it emits periodic idle
// heartbeats, maintains the offer WebSocket with bounded exponential backoff,
// executes one claimed attempt at a time with fresh per-attempt state, and
// drains cleanly on shutdown signals.
type Daemon struct {
	node    DaemonNodePlane
	cfg     DaemonConfig
	stdout  io.Writer
	stderr  io.Writer
	onFence func(FenceEvent)
	logMu   sync.Mutex
}

// NewDaemon validates cfg and returns a continuous single-slot daemon runner.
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
		node:    node,
		cfg:     cfg,
		stdout:  stdout,
		stderr:  stderr,
		onFence: onFence,
	}, nil
}

func (d *Daemon) logErr(format string, args ...any) {
	d.logMu.Lock()
	defer d.logMu.Unlock()
	_, _ = fmt.Fprintf(d.stderr, format, args...)
}

// Run executes the continuous daemon loop until intakeCtx is cancelled
// (graceful drain) or attemptCtx is cancelled (immediate abort).
func (d *Daemon) Run(intakeCtx, attemptCtx context.Context) error {
	if intakeCtx == nil {
		return errors.New("runtime: intake context is required")
	}
	if attemptCtx == nil {
		return errors.New("runtime: attempt context is required")
	}

	backoff := d.initialBackoff()
	for {
		if intakeCtx.Err() != nil || attemptCtx.Err() != nil {
			d.sendDrainHeartbeat(attemptCtx)
			return d.drainResult(attemptCtx)
		}

		attemptID, nextDelay, ok := d.awaitOffer(intakeCtx, attemptCtx, backoff)
		backoff = nextDelay
		if !ok {
			d.sendDrainHeartbeat(attemptCtx)
			return d.drainResult(attemptCtx)
		}

		if err := d.executeAttempt(intakeCtx, attemptCtx, attemptID); err != nil {
			return err
		}
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		if intakeCtx.Err() != nil {
			return nil
		}
	}
}

func (d *Daemon) drainResult(attemptCtx context.Context) error {
	if attemptCtx.Err() != nil {
		return attemptCtx.Err()
	}
	return nil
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

// awaitOffer runs the idle heartbeat loop while maintaining the offer channel
// until one offer arrives or either intakeCtx or attemptCtx is cancelled. The
// WebSocket is closed before returning so single-slot execution never leaves an
// unread channel.
func (d *Daemon) awaitOffer(intakeCtx, attemptCtx context.Context, backoff time.Duration) (string, time.Duration, bool) {
	waitCtx, cancelWait := context.WithCancel(intakeCtx)
	stopAfter := context.AfterFunc(attemptCtx, cancelWait)
	defer func() {
		stopAfter()
		cancelWait()
	}()

	idleCtx, stopIdle := context.WithCancel(waitCtx)
	idleDone := d.startIdleHeartbeats(idleCtx)
	defer func() {
		stopIdle()
		<-idleDone
	}()

	maxDelay := d.maxBackoff()
	for {
		if waitCtx.Err() != nil {
			return "", backoff, false
		}
		conn, err := d.node.OpenOfferChannel(waitCtx)
		if err != nil {
			if waitCtx.Err() != nil {
				return "", backoff, false
			}
			d.logErr("chef-runner: open offer channel: %v\n", err)
			if !waitBackoff(waitCtx, backoff) {
				return "", backoff, false
			}
			backoff = nextBackoff(backoff, maxDelay)
			continue
		}

		attemptID, err := WaitOffer(waitCtx, conn)
		shuttingDown := intakeCtx.Err() != nil || attemptCtx.Err() != nil
		if shuttingDown || err != nil {
			_ = conn.CloseNow()
		} else {
			CloseWebSocketBounded(waitCtx, conn, "attempt claimed")
			shuttingDown = intakeCtx.Err() != nil || attemptCtx.Err() != nil
		}
		if shuttingDown {
			return "", backoff, false
		}
		if err == nil {
			return attemptID, d.initialBackoff(), true
		}
		d.logErr("chef-runner: offer channel disconnected: %v\n", err)
		if !waitBackoff(waitCtx, backoff) {
			return "", backoff, false
		}
		backoff = nextBackoff(backoff, maxDelay)
	}
}

func (d *Daemon) startIdleHeartbeats(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	interval := msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs)
	hb := Heartbeat{
		Capacity:       d.cfg.Runner.Capacity,
		AvailableSlots: d.cfg.Runner.AvailableSlots,
	}
	go func() {
		defer close(done)
		d.sendHeartbeat(ctx, hb, "idle")
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				d.sendHeartbeat(ctx, hb, "idle")
			}
		}
	}()
	return done
}

func (d *Daemon) sendHeartbeat(ctx context.Context, hb Heartbeat, phase string) {
	if ctx.Err() != nil {
		return
	}
	if err := d.node.Heartbeat(ctx, hb); err != nil && ctx.Err() == nil {
		d.logErr("chef-runner: %s heartbeat: %v\n", phase, err)
	}
}

func (d *Daemon) sendDrainHeartbeat(attemptCtx context.Context) {
	if attemptCtx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(attemptCtx, msDuration(d.cfg.Runner.Policy.HeartbeatIntervalMs))
	defer cancel()
	hb := Heartbeat{
		Capacity:       d.cfg.Runner.Capacity,
		AvailableSlots: 0,
	}
	d.sendHeartbeat(ctx, hb, "draining")
}

func (d *Daemon) buildAttemptRunner() (*AttemptRunner, error) {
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
	if attemptCfg.OnCleanupError == nil {
		attemptCfg.OnCleanupError = func(err error) {
			d.logErr("chef-runner: %v\n", err)
		}
	}
	return NewAttemptRunner(d.node, attemptCfg, fence, logbuf)
}

func (d *Daemon) watchDrainDuringAttempt(intakeCtx, attemptCtx context.Context) func() {
	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-stopWatch:
			return
		case <-intakeCtx.Done():
			d.logErr("chef-runner: shutdown signal received; draining active attempt\n")
			d.sendDrainHeartbeat(attemptCtx)
		}
	}()
	return func() {
		close(stopWatch)
		<-watchDone
	}
}

func (d *Daemon) executeAttempt(intakeCtx, attemptCtx context.Context, attemptID string) error {
	runner, err := d.buildAttemptRunner()
	if err != nil {
		return err
	}
	stopDrainWatch := d.watchDrainDuringAttempt(intakeCtx, attemptCtx)
	code, runErr := runner.Run(attemptCtx, attemptID)
	stopDrainWatch()

	if runErr != nil {
		d.logErr("chef-runner: attempt %q: %v\n", attemptID, runErr)
	}
	summary := AttemptSummary{
		AttemptID: attemptID,
		ExitCode:  code,
		OK:        runErr == nil && code == 0,
	}
	if err := json.NewEncoder(d.stdout).Encode(summary); err != nil {
		d.logErr("chef-runner: encode result: %v\n", err)
		return fmt.Errorf("runtime: encode attempt summary: %w", err)
	}
	return nil
}
