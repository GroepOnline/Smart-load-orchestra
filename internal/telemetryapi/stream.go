package telemetryapi

import (
	"context"
	"errors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"math"
	"net/http"
	"time"

	"github.com/coder/websocket"

	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

func writeEventSSE(w http.ResponseWriter, sse *telemetry.SSEFormatter, ev rawEvent) error {
	return sse.WriteFrame(w, telemetry.Frame{ID: ev.ID, Event: ev.Type, Data: ev.Raw})
}

func setStreamWriteDeadline(rc *http.ResponseController, deadline time.Time) error {
	if err := rc.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}
func writeSSEWithDeadline(rc *http.ResponseController, timeout time.Duration, writeFn func() error) error {
	if err := setStreamWriteDeadline(rc, clock.Now().Add(timeout)); err != nil {
		return err
	}
	if err := writeFn(); err != nil {
		return err
	}
	if err := setStreamWriteDeadline(rc, clock.Now().Add(timeout)); err != nil {
		return err
	}
	if err := rc.Flush(); err != nil {
		return err
	}
	return setStreamWriteDeadline(rc, time.Time{})
}

var errStreamLimitReached = errors.New("telemetryapi: stream limit reached")

const maxCatchUpAttachAttempts = 8

func writeSSEBatch(w http.ResponseWriter, sse *telemetry.SSEFormatter, items []rawEvent, lastSentID string, filter *sseStreamFilter, checkOrder bool) (string, error) {
	for _, ev := range items {
		if checkOrder && ev.ID != "" && lastSentID != "" && compareEventIDs(ev.ID, lastSentID) <= 0 {
			continue
		}
		if ev.ID != "" {
			lastSentID = ev.ID
		}
		if !filter.matches(ev) {
			continue
		}
		if err := writeEventSSE(w, sse, ev); err != nil {
			return lastSentID, err
		}
		if filter.consume() {
			return lastSentID, nil
		}
	}
	return lastSentID, nil
}

func writeSSEEvents(w http.ResponseWriter, rc *http.ResponseController, sse *telemetry.SSEFormatter, items []rawEvent, lastSentID string, filter *sseStreamFilter, timeout time.Duration, checkOrder bool) (string, error) {
	if len(items) == 0 {
		return lastSentID, nil
	}
	var updated string
	err := writeSSEWithDeadline(rc, timeout, func() error {
		var writeErr error
		updated, writeErr = writeSSEBatch(w, sse, items, lastSentID, filter, checkOrder)
		return writeErr
	})
	if err != nil {
		return lastSentID, err
	}
	if filter.done() {
		return updated, errStreamLimitReached
	}
	return updated, nil
}

func (t *transport) tryAttachFromRing(
	cursor string,
	writeBatch func(items []rawEvent, lastID string, checkOrder bool) (string, error),
) (*eventSubscriber, string, bool, bool) {
	sub, missed, ok, err := t.hub.trySubscribeFromRing(cursor)
	if err != nil {
		return nil, cursor, true, false
	}
	if !ok {
		return nil, cursor, false, false
	}
	lastID, err := writeBatch(missed, cursor, false)
	if err != nil {
		sub.Unsubscribe()
		return nil, cursor, true, false
	}
	return sub, lastID, true, true
}

func notifyStreamReadErr(ctx context.Context, onReadErr func()) {
	if ctx.Err() == nil && onReadErr != nil {
		onReadErr()
	}
}

func (t *transport) scanCatchUpPage(ctx context.Context, lastID string, filter *validatedEventFilter, onReadErr func()) (rawEventPage, bool) {
	if ctx.Err() != nil {
		return rawEventPage{}, false
	}
	var page rawEventPage
	var err error
	if filter != nil {
		page, err = t.svc.scanFilteredRawEvents(ctx, lastID, *filter)
	} else {
		page, err = t.svc.scanRawEvents(ctx, lastID)
	}
	if err != nil {
		notifyStreamReadErr(ctx, onReadErr)
		return rawEventPage{}, false
	}
	return page, true
}

func (t *transport) primeForExplicitCursor(ctx context.Context, cursor string, onReadErr func()) bool {
	if cursor == "" {
		return true
	}
	if err := t.hub.ensurePrimed(ctx); err != nil {
		if !errors.Is(err, errEventHubClosed) {
			notifyStreamReadErr(ctx, onReadErr)
		}
		return false
	}
	return true
}

func (t *transport) initCatchUpState(ctx context.Context, cursor string, filtered bool, onReadErr func()) (catchUpState, bool) {
	state := newCatchUpState(cursor, t.hub.ringCapacity(), t.hub.maxSeenCapacity(), t.hub.maxSkipCapacity(), filtered, t.hub.currentNextSeq())
	arrivalSeq, hasArrival, err := t.hub.snapshotArrivalSeq(ctx)
	if err != nil {
		notifyStreamReadErr(ctx, onReadErr)
		return catchUpState{}, false
	}
	state.arrivalSeq = arrivalSeq
	state.hasArrival = hasArrival
	return state, true
}

func (t *transport) snapshotCatchUpEndArrival(ctx context.Context, state *catchUpState, onReadErr func()) bool {
	if len(state.sentIDs) == 0 {
		return true
	}
	endSeq, hasEnd, err := t.hub.snapshotArrivalSeq(ctx)
	if err != nil {
		notifyStreamReadErr(ctx, onReadErr)
		return false
	}
	state.endArrivalSeq = endSeq
	state.hasEndArrival = hasEnd
	return true
}

func (t *transport) catchUpAndAttach(
	ctx context.Context,
	cursor string,
	filter *validatedEventFilter,
	writeBatch func(items []rawEvent, lastID string, checkOrder bool) (string, error),
	onReadErr func(),
) (*eventSubscriber, string, bool) {
	if sub, lastID, handled, ok := t.tryAttachFromRing(cursor, writeBatch); handled {
		return sub, lastID, ok
	}
	if !t.primeForExplicitCursor(ctx, cursor, onReadErr) {
		return nil, cursor, false
	}

	lastID := cursor
	state, ok := t.initCatchUpState(ctx, cursor, filter != nil, onReadErr)
	if !ok {
		return nil, cursor, false
	}
	attachAttempts := 0
	for {
		page, ok := t.scanCatchUpPage(ctx, lastID, filter, onReadErr)
		if !ok {
			return nil, lastID, false
		}
		state.recordPage(page.Items)
		if page.Next != "" {
			var err error
			if lastID, err = flushCatchUpItems(page.Items, lastID, writeBatch); err != nil {
				return nil, lastID, false
			}
			lastID = page.Next
			continue
		}
		candidateLastID := maxCatchUpEventID(lastID, page.Items)
		if !t.snapshotCatchUpEndArrival(ctx, &state, onReadErr) {
			return nil, lastID, false
		}
		sub, bridge, needsMore, err := t.hub.attachAfterCatchup(candidateLastID, &state)
		if err != nil {
			return nil, lastID, false
		}
		if needsMore {
			if lastID, err = flushCatchUpItems(page.Items, lastID, writeBatch); err != nil {
				return nil, lastID, false
			}
			attachAttempts++
			if attachAttempts >= maxCatchUpAttachAttempts {
				notifyStreamReadErr(ctx, onReadErr)
				return nil, lastID, false
			}
			state.startRingSeq = t.hub.currentNextSeq()
			continue
		}
		if lastID, err = flushCatchUpItems(page.Items, lastID, writeBatch); err != nil {
			sub.Unsubscribe()
			return nil, lastID, false
		}
		if lastID, err = writeBatch(bridge, lastID, false); err != nil {
			sub.Unsubscribe()
			return nil, lastID, false
		}
		return sub, lastID, true
	}
}

func (t *transport) StreamEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.StreamEventsParams) {
	var provenance *string
	if params.Provenance != nil {
		raw := string(*params.Provenance)
		provenance = &raw
	}
	eventFilter := EventFilter{Type: params.Type, JobID: params.JobId, Provenance: provenance, Limit: params.Limit}
	validated, err := t.svc.validateEventFilter(eventFilter)
	if err != nil {
		writeProblem(w, err)
		return
	}
	var catchUpFilter *validatedEventFilter
	if validated.eventType != "" || validated.jobID != "" || validated.provenance != "" {
		catchUpFilter = &validated
	}
	rc := http.NewResponseController(w)
	if err := setStreamWriteDeadline(rc, time.Time{}); err != nil {
		return
	}
	cursor := ""
	if params.Cursor != nil {
		cursor = *params.Cursor
	}
	// Prime the shared hub before sending HTTP 200 so events persisted
	// immediately after the client observes the open SSE stream are never
	// absorbed into the preexisting snapshot as historical records.
	var primeErr error
	if cursor != "" {
		primeErr = t.hub.ensurePrimed(r.Context())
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
	onReadErr := func() {
		_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
			return t.sse.WriteComment(w, "event read failed")
		})
	}
	if primeErr != nil {
		if !errors.Is(primeErr, errEventHubClosed) {
			onReadErr()
		}
		return
	}

	filter := newSSEStreamFilter(params)
	sub, _, ok := t.catchUpAndAttach(
		r.Context(),
		cursor,
		catchUpFilter,
		func(items []rawEvent, last string, checkOrder bool) (string, error) {
			return writeSSEEvents(w, rc, t.sse, items, last, &filter, ioTimeout, checkOrder)
		},
		onReadErr,
	)
	if !ok {
		return
	}
	defer sub.Unsubscribe()

	t.streamLiveSSE(r.Context(), w, rc, sub, &filter, pollInterval, ioTimeout)
}

func (t *transport) streamLiveSSE(
	ctx context.Context,
	w http.ResponseWriter,
	rc *http.ResponseController,
	sub *eventSubscriber,
	filter *sseStreamFilter,
	pollInterval time.Duration,
	ioTimeout time.Duration,
) {
	keepalive := time.NewTicker(pollInterval)
	defer keepalive.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, open := <-sub.ch:
			if !open {
				return
			}
			if msg.err != nil {
				_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
					return t.sse.WriteComment(w, "event read failed")
				})
				return
			}
			if !filter.matches(msg.event) {
				continue
			}
			if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
				return writeEventSSE(w, t.sse, msg.event)
			}); err != nil {
				return
			}
			if filter.consume() {
				return
			}
		case <-keepalive.C:
			if err := writeSSEWithDeadline(rc, ioTimeout, func() error {
				return t.sse.WriteComment(w, "keepalive")
			}); err != nil {
				return
			}
		}
	}
}

func websocketTicket(r *http.Request) (string, string, bool) {
	return wsticket.FromSubprotocols(r)
}

func telemetryWSIOTimeout(pollInterval time.Duration) time.Duration {
	const multiplier = 5
	if pollInterval > math.MaxInt64/multiplier {
		return pollInterval
	}
	return pollInterval * multiplier
}

func writeTelemetryEvent(ctx context.Context, conn *websocket.Conn, ev rawEvent, timeout time.Duration) error {
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Write(writeCtx, websocket.MessageText, ev.Raw)
}

func writeTelemetryBatch(ctx context.Context, conn *websocket.Conn, items []rawEvent, lastSentID string, timeout time.Duration, checkOrder bool) (string, error) {
	for _, ev := range items {
		if checkOrder && ev.ID != "" && lastSentID != "" && compareEventIDs(ev.ID, lastSentID) <= 0 {
			continue
		}
		if err := writeTelemetryEvent(ctx, conn, ev, timeout); err != nil {
			return lastSentID, err
		}
		if ev.ID != "" {
			lastSentID = ev.ID
		}
	}
	return lastSentID, nil
}

func pingTelemetryConn(ctx context.Context, conn *websocket.Conn, timeout time.Duration) error {
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Ping(pingCtx)
}

func (t *transport) subscribeWSWithCursor(ctx context.Context, conn *websocket.Conn, cursor string, ioTimeout time.Duration) (*eventSubscriber, string, bool) {
	return t.catchUpAndAttach(
		ctx,
		cursor,
		nil,
		func(items []rawEvent, last string, checkOrder bool) (string, error) {
			updated, err := writeTelemetryBatch(ctx, conn, items, last, ioTimeout, checkOrder)
			if err != nil {
				_ = conn.CloseNow()
			}
			return updated, err
		},
		func() {
			_ = conn.Close(websocket.StatusInternalError, "event read failed")
		},
	)
}

func (t *transport) OpenTelemetryChannel(w http.ResponseWriter, r *http.Request, params telemetryhttp.OpenTelemetryChannelParams) {
	protocol, token, ok := websocketTicket(r)
	if !ok {
		writeProblem(w, ErrUnauthorized)
		return
	}
	// Validate and consume the one-time ticket before completing the WebSocket
	// upgrade so unauthenticated clients cannot hold upgraded connections.
	if err := t.svc.ConsumeTicket(r.Context(), token); err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrBadRequest) {
			writeProblem(w, ErrUnauthorized)
			return
		}
		writeProblem(w, err)
		return
	}
	var sub *eventSubscriber
	var subErr error
	if params.Cursor == nil {
		sub, _, subErr = t.hub.subscribeLiveAtArrival(r.Context())
	} else if *params.Cursor != "" {
		subErr = t.hub.ensurePrimed(r.Context())
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		sub.Unsubscribe()
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "telemetry stream closed") }()
	ctx := conn.CloseRead(r.Context())
	pollInterval := t.svc.StreamPollInterval()
	ioTimeout := telemetryWSIOTimeout(pollInterval)

	if subErr != nil {
		if ctx.Err() == nil && !errors.Is(subErr, errEventHubClosed) {
			_ = conn.Close(websocket.StatusInternalError, "event read failed")
		}
		return
	}
	if params.Cursor != nil {
		var subscribed bool
		sub, _, subscribed = t.subscribeWSWithCursor(ctx, conn, *params.Cursor, ioTimeout)
		if !subscribed {
			return
		}
	}
	defer sub.Unsubscribe()

	t.streamLiveWS(ctx, conn, sub, pollInterval, ioTimeout)
}

func (t *transport) streamLiveWS(ctx context.Context, conn *websocket.Conn, sub *eventSubscriber, pollInterval, ioTimeout time.Duration) {
	ping := time.NewTicker(pollInterval)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, open := <-sub.ch:
			if !open {
				if sub.dropped.Load() {
					_ = conn.Close(websocket.StatusGoingAway, "slow consumer")
				}
				return
			}
			if msg.err != nil {
				if ctx.Err() == nil {
					_ = conn.Close(websocket.StatusInternalError, "event read failed")
				}
				return
			}
			if err := writeTelemetryEvent(ctx, conn, msg.event, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
			ping.Reset(pollInterval)
		case <-ping.C:
			if err := pingTelemetryConn(ctx, conn, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
		}
	}
}
