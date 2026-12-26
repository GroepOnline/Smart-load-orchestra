package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

// HandlerOption customizes optional telemetry HTTP routes mounted by NewHandler.
type HandlerOption func(*handlerOptions)

type handlerOptions struct {
	eventIngest http.Handler
}

// WithEventIngest mounts an authenticated external event-ingestion handler at
// POST /v1/telemetry/events/ingest behind telemetry authentication and write scopes.
func WithEventIngest(h http.Handler) HandlerOption {
	return func(o *handlerOptions) {
		o.eventIngest = h
	}
}

func NewHandler(service *Service, authenticator auth.Authenticator, streamCfg telemetry.Config, scopes controlhttp.ScopePolicy, opts ...HandlerOption) (http.Handler, error) {
	if service == nil {
		return nil, fmt.Errorf("telemetryapi: nil service")
	}
	if authenticator == nil {
		return nil, fmt.Errorf("telemetryapi: nil authenticator")
	}
	if len(scopes.Read) == 0 || len(scopes.Write) == 0 || len(scopes.Approve) == 0 {
		return nil, fmt.Errorf("telemetryapi: read, write, and approval scopes are required")
	}
	for _, family := range [][]string{scopes.Read, scopes.Write, scopes.Approve} {
		for _, scope := range family {
			if scope == "" {
				return nil, fmt.Errorf("telemetryapi: scopes must not be empty")
			}
		}
	}
	var hOpts handlerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&hOpts)
		}
	}
	formatter, err := telemetry.NewSSEFormatter(streamCfg)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	tr := &transport{svc: service, sse: formatter}
	core := telemetryhttp.HandlerFromMux(tr, mux)
	scoped := http.NewServeMux()
	// Replay can redeliver to external systems. Use the configured operator
	// approval scope instead of granting replay to ordinary control writers.
	scoped.Handle("POST /v1/telemetry/dlq/{subId}/replay", controlhttp.RequireScopeAuthorization(controlhttp.ScopePolicy{Write: scopes.Approve}, core))
	authorized := controlhttp.RequireScopeAuthorization(scopes, core)
	// A ticket grants read access to the stream. Issuing it also requires
	// the write scope used for telemetry mutations.
	scoped.Handle("POST /v1/telemetry/ws-tickets", controlhttp.RequireScopeAuthorization(controlhttp.ScopePolicy{Write: scopes.Read}, authorized))
	if hOpts.eventIngest != nil {
		scoped.Handle("POST /v1/telemetry/events/ingest", controlhttp.RequireScopeAuthorization(controlhttp.ScopePolicy{Write: scopes.Write}, hOpts.eventIngest))
	}
	scoped.Handle("/", authorized)
	authed := auth.RequireAuthentication(authenticator, scoped)
	root := http.NewServeMux()
	// Browser WebSocket clients authenticate with the single-use ticket
	// issued by the scoped endpoint above.
	root.HandleFunc("GET /v1/telemetry/ws", tr.OpenTelemetryChannel)
	root.Handle("/", authed)
	return root, nil
}

type transport struct {
	svc *Service
	sse *telemetry.SSEFormatter
}

func writeProblem(w http.ResponseWriter, err error) {
	if idem, ok := redisstore.ClassifyIdempotencyError(err); ok {
		problem.Write(w, problem.Problem{
			Status: idem.Status,
			Title:  idem.Title,
			Detail: idem.Detail,
			Code:   idem.Code,
		})
		return
	}
	status := http.StatusInternalServerError
	code := "ERR_INTERNAL"
	title := "Internal Server Error"
	detail := ""
	var maxBytes *http.MaxBytesError
	switch {
	case errors.As(err, &maxBytes):
		status, code, title, detail = http.StatusRequestEntityTooLarge, "ERR_BAD_REQUEST", http.StatusText(http.StatusRequestEntityTooLarge), "request body exceeds configured limit"
	case errors.Is(err, ErrUnauthorized):
		status, code, title, detail = http.StatusUnauthorized, "ERR_UNAUTHORIZED", "Unauthorized", "unauthorized"
	case errors.Is(err, ErrNotFound):
		status, code, title, detail = http.StatusNotFound, "ERR_NOT_FOUND", "Not Found", "not found"
	case errors.Is(err, ErrBadRequest), errors.Is(err, redisstore.ErrBadInput):
		status, code, title, detail = http.StatusBadRequest, "ERR_BAD_REQUEST", "Bad Request", "bad request"
	case errors.Is(err, ErrNotImplemented):
		status, code, title, detail = http.StatusNotImplemented, "ERR_NOT_IMPLEMENTED", "Not Implemented", "backing service unavailable"
	}
	problem.Write(w, problem.Problem{
		Title:  title,
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

func (t *transport) GetAttempt(w http.ResponseWriter, r *http.Request, attId string) {
	attempt, err := t.svc.GetAttempt(r.Context(), attId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, attempt)
}

func (t *transport) GetAttemptLogs(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.GetAttemptLogsParams) {
	page, err := t.svc.GetAttemptLogs(r.Context(), attId, params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.GetAttemptLogs200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListAttemptArtifacts(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.ListAttemptArtifactsParams) {
	page, err := t.svc.ListAttemptArtifacts(r.Context(), attId, params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListAttemptArtifacts200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) DownloadAttemptArtifact(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.DownloadAttemptArtifactParams) {
	dl, err := t.svc.DownloadAttemptArtifact(r.Context(), attId, params.Path)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, dl)
}

func (t *transport) ListAudit(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListAuditParams) {
	page, err := t.svc.ListAudit(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListAudit200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListEventsParams) {
	filter := EventFilter{
		Type:  params.Type,
		JobID: params.JobId,
		Limit: params.Limit,
	}
	page, err := t.svc.ListEvents(r.Context(), params.Cursor, filter)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListEvents200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListILBInsights(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListILBInsightsParams) {
	page, err := t.svc.ListILBInsights(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListILBInsights200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListLedger(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListLedgerParams) {
	page, err := t.svc.ListLedger(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListLedger200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) GetOverview(w http.ResponseWriter, r *http.Request) {
	overview, err := t.svc.Overview(r.Context())
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, overview)
}

func writeEventSSE(w http.ResponseWriter, sse *telemetry.SSEFormatter, ev telemetryhttp.Event) error {
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return sse.WriteFrame(w, telemetry.Frame{ID: ev.Id, Event: ev.Type, Data: raw})
}

func nextStreamCursor(p page[telemetryhttp.Event], watermark, current string) string {
	if len(p.Items) != 0 {
		return p.Items[len(p.Items)-1].Id
	}
	if p.Next != nil && *p.Next != "" {
		return *p.Next
	}
	if watermark != "" {
		return watermark
	}
	return current
}

func emitSSEEventBatch(w http.ResponseWriter, sse *telemetry.SSEFormatter, items []telemetryhttp.Event, hasLimit bool, remaining *int) (bool, error) {
	for _, ev := range items {
		if err := writeEventSSE(w, sse, ev); err != nil {
			return false, err
		}
		if hasLimit {
			*remaining--
			if *remaining == 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

func setStreamWriteDeadline(rc *http.ResponseController, deadline time.Time) error {
	if err := rc.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func writeSSEWithDeadline(rc *http.ResponseController, timeout time.Duration, writeFn func() error) error {
	if err := setStreamWriteDeadline(rc, time.Now().Add(timeout)); err != nil {
		return err
	}
	if err := writeFn(); err != nil {
		return err
	}
	if err := setStreamWriteDeadline(rc, time.Now().Add(timeout)); err != nil {
		return err
	}
	if err := rc.Flush(); err != nil {
		return err
	}
	return setStreamWriteDeadline(rc, time.Time{})
}

func writeSSEPollResult(w http.ResponseWriter, rc *http.ResponseController, sse *telemetry.SSEFormatter, items []telemetryhttp.Event, hasLimit bool, remaining *int, sendKeepalive bool, timeout time.Duration) (bool, error) {
	if len(items) > 0 {
		var done bool
		err := writeSSEWithDeadline(rc, timeout, func() error {
			var batchErr error
			done, batchErr = emitSSEEventBatch(w, sse, items, hasLimit, remaining)
			return batchErr
		})
		return done, err
	}
	if !sendKeepalive {
		return false, nil
	}
	return false, writeSSEWithDeadline(rc, timeout, func() error {
		return sse.WriteComment(w, "keepalive")
	})
}

func (t *transport) StreamEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.StreamEventsParams) {
	baseFilter := EventFilter{
		Type:  params.Type,
		JobID: params.JobId,
		Limit: params.Limit,
	}
	if err := t.svc.ValidateEventFilter(baseFilter); err != nil {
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

	cursor := ""
	if params.Cursor != nil {
		cursor = *params.Cursor
	}
	hasLimit := params.Limit != nil
	remaining := 0
	if hasLimit {
		remaining = *params.Limit
	}
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	sendKeepalive := false
	for {
		pollFilter := EventFilter{Type: params.Type, JobID: params.JobId}
		if hasLimit {
			lim := remaining
			pollFilter.Limit = &lim
		}
		page, watermark, err := t.svc.listEventsWithWatermark(r.Context(), &cursor, pollFilter)
		if err != nil {
			_ = writeSSEWithDeadline(rc, ioTimeout, func() error {
				return t.sse.WriteComment(w, "event read failed")
			})
			return
		}
		done, err := writeSSEPollResult(w, rc, t.sse, page.Items, hasLimit, &remaining, sendKeepalive, ioTimeout)
		if err != nil || done {
			return
		}
		cursor = nextStreamCursor(page, watermark, cursor)
		if err := setStreamWriteDeadline(rc, time.Time{}); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-poll.C:
			sendKeepalive = true
		}
	}
}

func (t *transport) ListDeadLetters(w http.ResponseWriter, r *http.Request, subId string, params telemetryhttp.ListDeadLettersParams) {
	page, err := t.svc.ListDeadLetters(r.Context(), subId, params.Cursor, params.Limit)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListDeadLetters200JSONResponse{
		Items:      page.Items,
		NextCursor: page.Next,
		TotalDepth: page.TotalDepth,
	})
}

func (t *transport) ReplayDeadLetter(w http.ResponseWriter, r *http.Request, subId string, params telemetryhttp.ReplayDeadLetterParams) {
	defer func() { _ = r.Body.Close() }()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, t.svc.MaxBodyBytes()))
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body telemetryhttp.ReplayDeadLetterJSONBody
	if err := json.Unmarshal(raw, &body); err != nil || body.EventId == "" {
		writeProblem(w, ErrBadRequest)
		return
	}
	status, out, err := t.svc.ReplayDeadLetter(r.Context(), subId, body.EventId, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSONStatus(w, status, out)
}
func websocketTicket(r *http.Request) (string, string, bool) {
	return wsticket.FromSubprotocols(r)
}

func writeJSONStatus(w http.ResponseWriter, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func telemetryWSIOTimeout(pollInterval time.Duration) time.Duration {
	const multiplier = 5
	if pollInterval > math.MaxInt64/multiplier {
		return pollInterval
	}
	return pollInterval * multiplier
}

func writeTelemetryEvent(ctx context.Context, conn *websocket.Conn, ev telemetryhttp.Event, timeout time.Duration) error {
	raw, err := json.Marshal(ev)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "event encode failed")
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Write(writeCtx, websocket.MessageText, raw)
}

func pingTelemetryConn(ctx context.Context, conn *websocket.Conn, timeout time.Duration) error {
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return conn.Ping(pingCtx)
}

func (t *transport) OpenTelemetryChannel(w http.ResponseWriter, r *http.Request) {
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
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "telemetry stream closed") }()
	ctx := conn.CloseRead(r.Context())
	pollInterval := t.svc.StreamPollInterval()
	ioTimeout := telemetryWSIOTimeout(pollInterval)
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	cursor := ""
	for {
		page, err := t.svc.ListEvents(ctx, &cursor, EventFilter{})
		if err != nil {
			if ctx.Err() == nil {
				_ = conn.Close(websocket.StatusInternalError, "event read failed")
			}
			return
		}
		for _, ev := range page.Items {
			if err := writeTelemetryEvent(ctx, conn, ev, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
		}
		cursor = eventCursor(page.Items, &cursor)
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			if err := pingTelemetryConn(ctx, conn, ioTimeout); err != nil {
				_ = conn.CloseNow()
				return
			}
		}
	}
}

func (t *transport) IssueTelemetryTicket(w http.ResponseWriter, r *http.Request, params telemetryhttp.IssueTelemetryTicketParams) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok || principal.Subject == "" {
		writeProblem(w, ErrBadRequest)
		return
	}
	_, status, body, err := t.svc.IssueTicket(r.Context(), principal.Subject, params.IdempotencyKey)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSONStatus(w, status, body)
}
