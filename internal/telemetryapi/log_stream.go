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

func (s *Service) resolveAttemptLogStreamTarget(ctx context.Context, attemptID string) (string, error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return "", err
	}
	_, poolID, err := s.loadJobPool(ctx, att.JobID)
	if err != nil {
		return "", err
	}
	return poolID, nil
}

func (s *Service) attemptTerminalState(ctx context.Context, poolID, attemptID string) (domain.AttemptState, bool, error) {
	fields, err := s.deps.Logs.AttemptRuntime(ctx, poolID, attemptID)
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

func (t *transport) drainAttemptLogPages(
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
		items, hasMore, err := t.svc.deps.Logs.AttemptLogsPage(ctx, poolID, attemptID, cursor, t.svc.cfg.PageLimit)
		if err != nil {
			return cursor, err
		}
		for _, rec := range items {
			if int64(rec.Offset) <= cursor {
				continue
			}
			if err := writeLogRecordSSE(w, rc, t.sse, rec, ioTimeout); err != nil {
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
	after, err := resolveLogStreamCursor(params)
	if err != nil {
		writeProblem(w, err)
		return
	}
	poolID, err := t.svc.resolveAttemptLogStreamTarget(r.Context(), attId)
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

	pollInterval := t.svc.StreamPollInterval()
	ioTimeout := telemetryWSIOTimeout(pollInterval)
	if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
		return t.sse.WriteRetry(w)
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
	if t.svc.deps.Push != nil {
		if chName, chErr := redisstore.PoolAttemptLogChannel(poolID, attId); chErr == nil {
			if sub, subErr := t.svc.deps.Push.Subscribe(r.Context(), chName); subErr == nil {
				wakeCh, stopPush = startBoundedLogPushPump(r.Context(), sub, t.sse.SubscriberQueueSize())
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

	after, err = t.drainAttemptLogPages(r.Context(), w, rc, poolID, attId, after, ioTimeout)
	if err != nil {
		t.writeLogReadFailureComment(r.Context(), w, rc, ioTimeout)
		return
	}
	if t.finishIfTerminalAttempt(r.Context(), w, rc, poolID, attId, after, ioTimeout) {
		return
	}

	t.streamLiveAttemptLogs(r.Context(), w, rc, poolID, attId, after, wakeCh, reconcile, ioTimeout)
}

func (t *transport) writeLogReadFailureComment(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, ioTimeout time.Duration) {
	if ctx.Err() == nil {
		_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
			return t.sse.WriteComment(w, "log read failed")
		})
	}
}

func (t *transport) finishIfTerminalAttempt(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	poolID, attId string,
	after int64,
	ioTimeout time.Duration,
) bool {
	state, done, err := t.svc.attemptTerminalState(ctx, poolID, attId)
	if err != nil || !done {
		return false
	}
	_, _ = t.drainAttemptLogPages(ctx, w, rc, poolID, attId, after, ioTimeout)
	_ = writeTerminalLogSSE(w, rc, t.sse, attId, state, ioTimeout)
	return true
}

func (t *transport) handleLogWakeup(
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
			return t.sse.WriteComment(w, "overflow; reconnect from last id")
		})
		return after, true
	}
	nextAfter, err := t.drainAttemptLogPages(ctx, w, rc, poolID, attId, after, ioTimeout)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			t.writeLogReadFailureComment(ctx, w, rc, ioTimeout)
		}
		return nextAfter, true
	}
	if wake.terminal {
		_ = writeTerminalLogSSE(w, rc, t.sse, attId, wake.state, ioTimeout)
		return nextAfter, true
	}
	return nextAfter, t.finishIfTerminalAttempt(ctx, w, rc, poolID, attId, nextAfter, ioTimeout)
}

func (t *transport) streamLiveAttemptLogs(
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
			after, done = t.handleLogWakeup(ctx, w, rc, poolID, attId, after, wake, ioTimeout)
			if done {
				return
			}
		case <-ticker.C:
			var err error
			after, err = t.drainAttemptLogPages(ctx, w, rc, poolID, attId, after, ioTimeout)
			if err != nil {
				t.writeLogReadFailureComment(ctx, w, rc, ioTimeout)
				return
			}
			if t.finishIfTerminalAttempt(ctx, w, rc, poolID, attId, after, ioTimeout) {
				return
			}
			if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
				return t.sse.WriteComment(w, "keepalive")
			}); err != nil {
				return
			}
		}
	}
}
