package telemetryapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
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

func NewHandler(service *Service, authenticator auth.Authenticator, streamCfg telemetry.Config, scopes authz.ScopePolicy, opts ...HandlerOption) (http.Handler, error) {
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
		if slices.Contains(family, "") {
			return nil, fmt.Errorf("telemetryapi: scopes must not be empty")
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
	hub := newEventHub(service, formatter.RingCapacity(), formatter.SubscriberQueueSize())
	tr := &transport{svc: service, sse: formatter, hub: hub}
	core := telemetryhttp.HandlerFromMux(tr, mux)
	scoped := http.NewServeMux()
	// Replay can redeliver to external systems. Use the configured operator
	// approval scope instead of granting replay to ordinary control writers.
	scoped.Handle("POST /v1/telemetry/dlq/{subId}/replay", authz.RequireScopeAuthorization(authz.ScopePolicy{Write: scopes.Approve}, core))
	authorized := authz.RequireScopeAuthorization(scopes, core)
	// A ticket grants read-only access to the telemetry WebSocket stream, so
	// issuing one requires scopes.Read without widening write permissions.
	scoped.Handle("POST /v1/telemetry/ws-tickets", authz.RequireScopeAuthorization(authz.ScopePolicy{Write: scopes.Read}, core))
	if hOpts.eventIngest != nil {
		scoped.Handle("POST /v1/telemetry/events/ingest", authz.RequireScopeAuthorization(authz.ScopePolicy{Write: scopes.Write}, hOpts.eventIngest))
	}
	scoped.Handle("GET /v1/telemetry/replay-bundle", authz.RequireScopeAuthorization(scopes, http.HandlerFunc(tr.handleExportReplayBundle)))
	scoped.Handle("/", authorized)
	authed := auth.RequireAuthentication(authenticator, scoped)
	root := http.NewServeMux()
	// Browser WebSocket clients authenticate with the single-use ticket
	// issued by the scoped endpoint above.
	root.HandleFunc("GET /v1/telemetry/ws", func(w http.ResponseWriter, r *http.Request) {
		var params telemetryhttp.OpenTelemetryChannelParams
		if q := r.URL.Query(); q.Has("cursor") {
			cursor := q.Get("cursor")
			params.Cursor = &cursor
		}
		tr.OpenTelemetryChannel(w, r, params)
	})
	root.Handle("/", authed)
	return handlerWithCloser{Handler: root, scoped: scoped, closer: hub}, nil
}

// ScopedHandlerProvider exposes the post-authentication scope-enforced
// telemetry handler for in-process callers that have already verified OAuth 2.1
// and DPoP proofs at an outer HTTP boundary.
type ScopedHandlerProvider interface {
	ScopedHandler() http.Handler
}

type handlerWithCloser struct {
	http.Handler
	scoped http.Handler
	closer io.Closer
}

func (h handlerWithCloser) ScopedHandler() http.Handler {
	return h.scoped
}

func (h handlerWithCloser) Close() error {
	if h.closer == nil {
		return nil
	}
	return h.closer.Close()
}

type transport struct {
	svc *Service
	sse *telemetry.SSEFormatter
	hub *eventHub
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
		var badReq badRequestDetailError
		if errors.As(err, &badReq) && badReq.detail != "" {
			detail = badReq.detail
		}
	case errors.Is(err, ErrCursorExpired):
		status, code, title, detail = http.StatusGone, "ERR_CURSOR_EXPIRED", "Gone", "cursor predates retained event history"
	case errors.Is(err, ErrBadGateway):
		status, code, title, detail = http.StatusBadGateway, "ERR_BAD_GATEWAY", "Bad Gateway", "downstream delivery failed"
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

func (t *transport) IngestTelemetryEvent(w http.ResponseWriter, _ *http.Request, _ telemetryhttp.IngestTelemetryEventParams) {
	writeProblem(w, ErrNotImplemented)
}

func (t *transport) ListEvents(w http.ResponseWriter, r *http.Request, params telemetryhttp.ListEventsParams) {
	var order *string
	if params.Order != nil {
		raw := string(*params.Order)
		order = &raw
	}
	var provenance *string
	if params.Provenance != nil {
		raw := string(*params.Provenance)
		provenance = &raw
	}
	filter := EventFilter{
		Type:       params.Type,
		JobID:      params.JobId,
		Provenance: provenance,
		Limit:      params.Limit,
		Order:      order,
	}
	page, err := t.svc.ListEvents(r.Context(), params.Cursor, filter)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, telemetryhttp.ListEvents200JSONResponse{Items: page.Items, NextCursor: page.Next, SequenceCursor: page.SequenceCursor})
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
func writeJSONStatus(w http.ResponseWriter, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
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
