package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

func NewHandler(service *Service, authenticator auth.Authenticator, streamCfg telemetry.Config) (http.Handler, error) {
	if service == nil {
		return nil, fmt.Errorf("telemetryapi: nil service")
	}
	if authenticator == nil {
		return nil, fmt.Errorf("telemetryapi: nil authenticator")
	}
	formatter, err := telemetry.NewSSEFormatter(streamCfg)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	tr := &transport{svc: service, sse: formatter}
	core := telemetryhttp.HandlerFromMux(tr, mux)
	authed := auth.RequireAuthentication(authenticator, core)
	root := http.NewServeMux()
	root.HandleFunc("GET /v1/telemetry/ws", tr.OpenTelemetryChannel)
	root.Handle("/", authed)
	return root, nil
}

type transport struct {
	svc *Service
	sse *telemetry.SSEFormatter
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeProblem(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "ERR_INTERNAL"
	title := "Internal Server Error"
	switch {
	case errors.Is(err, ErrNotFound):
		status, code, title = http.StatusNotFound, "ERR_NOT_FOUND", "Not Found"
	case errors.Is(err, ErrBadRequest):
		status, code, title = http.StatusBadRequest, "ERR_BAD_REQUEST", "Bad Request"
	case errors.Is(err, ErrNotImplemented):
		status, code, title = http.StatusNotImplemented, "ERR_NOT_IMPLEMENTED", "Not Implemented"
	}
	writeJSON(w, status, telemetryhttp.Problem{Type: "about:blank", Title: title, Status: status, Detail: ptr(err.Error()), Code: ptr(telemetryhttp.ProblemCode(code))})
}

func ptr[T any](v T) *T { return &v }

func (t *transport) GetAttemptLogs(w http.ResponseWriter, r *http.Request, attId string, params telemetryhttp.GetAttemptLogsParams) {
	page, err := t.svc.GetAttemptLogs(r.Context(), attId, params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, telemetryhttp.GetAttemptLogs200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListAudit(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListAuditParams) {
	page, err := t.svc.ListAudit(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, telemetryhttp.ListAudit200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListEventsParams) {
	page, err := t.svc.ListEvents(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, telemetryhttp.ListEvents200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListILBInsights(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListILBInsightsParams) {
	page, err := t.svc.ListILBInsights(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, telemetryhttp.ListILBInsights200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) ListLedger(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListLedgerParams) {
	page, err := t.svc.ListLedger(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, telemetryhttp.ListLedger200JSONResponse{Items: page.Items, NextCursor: page.Next})
}

func (t *transport) GetOverview(w http.ResponseWriter, r *http.Request) {
	overview, err := t.svc.Overview(r.Context())
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

func (t *transport) StreamEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.StreamEventsParams) {
	page, err := t.svc.ListEvents(r.Context(), params.Cursor)
	if err != nil {
		writeProblem(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_ = t.sse.WriteRetry(w)
	for _, ev := range page.Items {
		raw, err := json.Marshal(ev)
		if err != nil {
			return
		}
		id := ev.Id
		if err := t.sse.WriteFrame(w, telemetry.Frame{ID: id, Event: ev.Type, Data: raw}); err != nil {
			return
		}
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func unavailable(w http.ResponseWriter) { writeProblem(w, ErrNotImplemented) }

func (t *transport) ReplayDeadLetter(w http.ResponseWriter, r *http.Request, subId string, params telemetryhttp.ReplayDeadLetterParams) {
	unavailable(w)
}
func websocketTicket(r *http.Request) (string, string, bool) {
	for _, header := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(header, ",") {
			protocol := strings.TrimSpace(part)
			if token, ok := strings.CutPrefix(protocol, "ticket."); ok && token != "" {
				return protocol, token, true
			}
		}
	}
	return "", "", false
}

func writeJSONStatus(w http.ResponseWriter, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func (t *transport) OpenTelemetryChannel(w http.ResponseWriter, r *http.Request) {
	protocol, token, ok := websocketTicket(r)
	if !ok {
		writeProblem(w, ErrBadRequest)
		return
	}
	if err := t.svc.ConsumeTicket(r.Context(), token); err != nil {
		writeProblem(w, err)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "telemetry page complete") }()
	page, err := t.svc.ListEvents(context.Background(), nil)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "event read failed")
		return
	}
	for _, ev := range page.Items {
		raw, err := json.Marshal(ev)
		if err != nil {
			_ = conn.Close(websocket.StatusInternalError, "event encode failed")
			return
		}
		if err := conn.Write(r.Context(), websocket.MessageText, raw); err != nil {
			return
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
