package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type terminalLogEvent struct {
	AttemptID string `json:"attempt_id"`
	State     string `json:"state"`
}

func resolveLogStreamCursor(params telemetryhttp.StreamAttemptLogsParams) (int64, error) {
	raw := ""
	if params.Cursor != nil && strings.TrimSpace(*params.Cursor) != "" {
		raw = strings.TrimSpace(*params.Cursor)
	} else if params.LastEventID != nil && strings.TrimSpace(*params.LastEventID) != "" {
		raw = strings.TrimSpace(*params.LastEventID)
	}
	if raw == "" {
		return -1, nil
	}
	offset, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || offset < 0 {
		return 0, fmt.Errorf("%w: invalid log cursor", ErrBadRequest)
	}
	return offset, nil
}

type attemptLogStreamer struct {
	svc *Service
	sse *telemetry.SSEFormatter
}

func (s *attemptLogStreamer) resolveTarget(ctx context.Context, attemptID string) (string, error) {
	att, err := s.svc.loadAttempt(ctx, attemptID)
	if err != nil {
		return "", err
	}
	_, poolID, err := s.svc.loadJobPool(ctx, att.JobID)
	if err != nil {
		return "", err
	}
	return poolID, nil
}

func (s *attemptLogStreamer) terminalState(ctx context.Context, poolID, attemptID string) (domain.AttemptState, bool, error) {
	fields, err := s.svc.deps.Logs.AttemptRuntime(ctx, poolID, attemptID)
	if err != nil {
		return "", false, err
	}
	state := domain.AttemptState(fields["state"])
	if isTerminalAttemptState(state) {
		return state, true, nil
	}
	return state, false, nil
}

func writeLogRecordSSE(w http.ResponseWriter, rc *http.ResponseController, sse *telemetry.SSEFormatter, rec telemetryhttp.LogRecord, timeout time.Duration) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return writeSSEWithDeadline(rc, timeout, func() error {
		return sse.WriteFrame(w, telemetry.Frame{
			ID:    strconv.Itoa(rec.Offset),
			Event: "log",
			Data:  raw,
		})
	})
}

func writeTerminalLogSSE(w http.ResponseWriter, rc *http.ResponseController, sse *telemetry.SSEFormatter, attemptID string, state domain.AttemptState, timeout time.Duration) error {
	raw, err := json.Marshal(terminalLogEvent{AttemptID: attemptID, State: string(state)})
	if err != nil {
		return err
	}
	return writeSSEWithDeadline(rc, timeout, func() error {
		return sse.WriteFrame(w, telemetry.Frame{
			Event: "terminal",
			Data:  raw,
		})
	})
}

func (s *attemptLogStreamer) drainPages(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	poolID, attemptID string,
	after int64,
	ioTimeout time.Duration,
) (int64, error) {
	cursor := after
	for {
		if err := ctx.Err(); err != nil {
			return cursor, err
		}
		items, hasMore, err := s.svc.deps.Logs.AttemptLogsPage(ctx, poolID, attemptID, cursor, s.svc.cfg.PageLimit)
		if err != nil {
			return cursor, err
		}
		for _, rec := range items {
			if int64(rec.Offset) <= cursor {
				continue
			}
			if err := writeLogRecordSSE(w, rc, s.sse, rec, ioTimeout); err != nil {
				return cursor, err
			}
			cursor = int64(rec.Offset)
		}
		if !hasMore || len(items) == 0 {
			return cursor, nil
		}
	}
}

type logStreamWakeup struct {
	overflow bool
	terminal bool
	state    domain.AttemptState
	subErr   bool
}

func decodeLogWakeup(payload string) logStreamWakeup {
	var w logStreamWakeup
	sig, err := redisstore.DecodeAttemptLogPushSignal(payload)
	if err != nil || sig.Type != "terminal" {
		return w
	}
	st := domain.AttemptState(sig.State)
	if isTerminalAttemptState(st) {
		w.terminal = true
		w.state = st
	}
	return w
}

func trySendLogWakeup(out chan<- logStreamWakeup, w logStreamWakeup) {
	select {
	case out <- w:
	default:
	}
}

func enqueueBoundedLogWakeup(out chan logStreamWakeup, w logStreamWakeup) bool {
	select {
	case out <- w:
		return true
	default:
		// Bounded queue overflow: signal explicit reconnect to client.
		select {
		case <-out:
		default:
		}
		trySendLogWakeup(out, logStreamWakeup{overflow: true})
		return false
	}
}

func startBoundedLogPushPump(ctx context.Context, sub redisstore.PushSubscription, queueSize int) (<-chan logStreamWakeup, func()) {
	if queueSize < 1 {
		queueSize = 1
	}
	out := make(chan logStreamWakeup, queueSize)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-sub.Channel():
				if !ok {
					trySendLogWakeup(out, logStreamWakeup{subErr: true})
					return
				}
				if !enqueueBoundedLogWakeup(out, decodeLogWakeup(msg.Payload)) {
					return
				}
			case err, ok := <-sub.Err():
				if err != nil || !ok {
					trySendLogWakeup(out, logStreamWakeup{subErr: true})
				}
				return
			}
		}
	}()
	return out, func() {
		_ = sub.Close()
		<-done
	}
}

func (t *transport) StreamAttemptLogs(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.StreamAttemptLogsParams) {
	(&attemptLogStreamer{svc: t.svc, sse: t.sse}).stream(w, r, attId, params)
}

func (s *attemptLogStreamer) stream(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.StreamAttemptLogsParams) {
	after, err := resolveLogStreamCursor(params)
	if err != nil {
		writeProblem(w, err)
		return
	}
	poolID, err := s.resolveTarget(r.Context(), attId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	rc := http.NewResponseController(w)
	if err := setStreamWriteDeadline(rc, time.Time{}); err != nil {
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	pollInterval := s.svc.StreamPollInterval()
	ioTimeout := telemetryWSIOTimeout(pollInterval)
	if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
		return s.sse.WriteRetry(w)
	}); err != nil {
		return
	}
	if r.Context().Err() != nil {
		return
	}

	var (
		wakeCh    <-chan logStreamWakeup
		stopPush  func()
		reconcile time.Duration
	)
	if s.svc.deps.Push != nil {
		if chName, chErr := redisstore.PoolAttemptLogChannel(poolID, attId); chErr == nil {
			if sub, subErr := s.svc.deps.Push.Subscribe(r.Context(), chName); subErr == nil {
				wakeCh, stopPush = startBoundedLogPushPump(r.Context(), sub, s.sse.SubscriberQueueSize())
				reconcile = pushReconcileInterval(pollInterval)
			}
		}
	}
	if stopPush != nil {
		defer stopPush()
	}
	if reconcile <= 0 {
		reconcile = pollInterval
	}

	after, err = s.drainPages(r.Context(), w, rc, poolID, attId, after, ioTimeout)
	if err != nil {
		s.writeReadFailureComment(r.Context(), w, rc, ioTimeout)
		return
	}
	if s.finishIfTerminal(r.Context(), w, rc, poolID, attId, after, ioTimeout) {
		return
	}

	s.streamLive(r.Context(), w, rc, poolID, attId, after, wakeCh, reconcile, ioTimeout)
}

func (s *attemptLogStreamer) writeReadFailureComment(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, ioTimeout time.Duration) {
	if ctx.Err() == nil {
		_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
			return s.sse.WriteComment(w, "log read failed")
		})
	}
}

func (s *attemptLogStreamer) finishIfTerminal(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	poolID, attId string,
	after int64,
	ioTimeout time.Duration,
) bool {
	state, done, err := s.terminalState(ctx, poolID, attId)
	if err != nil || !done {
		return false
	}
	if _, err := s.drainPages(ctx, w, rc, poolID, attId, after, ioTimeout); err != nil {
		if !errors.Is(err, context.Canceled) {
			s.writeReadFailureComment(ctx, w, rc, ioTimeout)
		}
		return true
	}
	_ = writeTerminalLogSSE(w, rc, s.sse, attId, state, ioTimeout)
	return true
}

func (s *attemptLogStreamer) handleWakeup(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	poolID, attId string,
	after int64,
	wake logStreamWakeup,
	ioTimeout time.Duration,
) (int64, bool) {
	if wake.overflow {
		_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
			return s.sse.WriteComment(w, "overflow; reconnect from last id")
		})
		return after, true
	}
	nextAfter, err := s.drainPages(ctx, w, rc, poolID, attId, after, ioTimeout)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.writeReadFailureComment(ctx, w, rc, ioTimeout)
		}
		return nextAfter, true
	}
	if wake.terminal {
		_ = writeTerminalLogSSE(w, rc, s.sse, attId, wake.state, ioTimeout)
		return nextAfter, true
	}
	return nextAfter, s.finishIfTerminal(ctx, w, rc, poolID, attId, nextAfter, ioTimeout)
}

func (s *attemptLogStreamer) streamLive(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	poolID, attId string,
	after int64,
	wakeCh <-chan logStreamWakeup,
	reconcile time.Duration,
	ioTimeout time.Duration,
) {
	ticker := time.NewTicker(reconcile)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case wake, ok := <-wakeCh:
			if !ok {
				wakeCh = nil
				continue
			}
			var done bool
			after, done = s.handleWakeup(ctx, w, rc, poolID, attId, after, wake, ioTimeout)
			if done {
				return
			}
		case <-ticker.C:
			var err error
			after, err = s.drainPages(ctx, w, rc, poolID, attId, after, ioTimeout)
			if err != nil {
				s.writeReadFailureComment(ctx, w, rc, ioTimeout)
				return
			}
			if s.finishIfTerminal(ctx, w, rc, poolID, attId, after, ioTimeout) {
				return
			}
			if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
				return s.sse.WriteComment(w, "keepalive")
			}); err != nil {
				return
			}
		}
	}
}
