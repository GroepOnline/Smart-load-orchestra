package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

// Handler composes plane-2 bearer authentication with the generated OpenAPI
// router. The JWT verifier is plane-wide; this adapter performs the exact
// sysId path binding for routes that carry sysId and the attempt-holder
// binding for attempt mutation routes.
func NewHandler(service *Service, authenticator auth.Authenticator) (http.Handler, error) {
	if service == nil {
		return nil, errors.New("nodeapi: service is required")
	}
	if authenticator == nil {
		return nil, errors.New("nodeapi: authenticator is required")
	}
	mux := http.NewServeMux()
	tr := &transport{svc: service}
	core := nodehttp.HandlerFromMux(tr, mux)
	authed := auth.RequireAuthentication(authenticator, core)
	root := http.NewServeMux()
	root.HandleFunc("GET /v1/node/{sysId}/channel", func(w http.ResponseWriter, r *http.Request) {
		tr.OpenNodeChannel(w, r, r.PathValue("sysId"))
	})
	root.Handle("/", authed)
	return root, nil
}

type transport struct{ svc *Service }

type problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
	Code   string `json:"code,omitempty"`
}

func writeProblem(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "ERR_INTERNAL"
	title := "Internal Server Error"
	detail := ""
	var maxBytes *http.MaxBytesError
	switch {
	case errors.As(err, &maxBytes):
		status, code, title, detail = http.StatusRequestEntityTooLarge, "ERR_BAD_REQUEST", http.StatusText(http.StatusRequestEntityTooLarge), "request body exceeds configured limit"
	case errors.Is(err, redisstore.ErrIdempotencyInflight):
		status, code, title, detail = http.StatusConflict, "ERR_IDEMPOTENCY_CONFLICT", "Conflict", "idempotency key request in progress"
	case errors.Is(err, redisstore.ErrIdempotencyMismatch):
		status, code, title, detail = http.StatusUnprocessableEntity, "ERR_IDEMPOTENCY_MISMATCH", "Unprocessable Entity", "idempotency key payload mismatch"
	case errors.Is(err, ErrBadRequest):
		status, code, title, detail = http.StatusBadRequest, "ERR_BAD_REQUEST", "Bad Request", "bad request"
	case errors.Is(err, ErrUnprocessable):
		status, code, title, detail = http.StatusUnprocessableEntity, "ERR_UNPROCESSABLE", "Unprocessable Entity", "request does not satisfy the operation contract"
	case errors.Is(err, ErrForbidden):
		status, code, title, detail = http.StatusForbidden, "ERR_SUBJECT_MISMATCH", "Forbidden", "forbidden"
	case errors.Is(err, ErrNotFound):
		status, code, title, detail = http.StatusNotFound, "ERR_NOT_FOUND", "Not Found", "not found"
	case errors.Is(err, ErrConflict):
		status, code, title, detail = http.StatusConflict, "ERR_STATE_CONFLICT", "Conflict", "state conflict"
		if strings.Contains(err.Error(), "ERR_FENCE_MISMATCH") {
			code = "ERR_FENCE_MISMATCH"
		}
	case errors.Is(err, ErrNotImplemented):
		status, code, title, detail = http.StatusNotImplemented, "ERR_NOT_IMPLEMENTED", "Not Implemented", "backing service unavailable"
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem{Type: "about:blank", Title: title, Status: status, Detail: detail, Code: code})
}

func writeRaw(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, body)
}

func readBody(r *http.Request, maxBytes int64) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	readCap := maxBytes
	if readCap < math.MaxInt64 {
		readCap++
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, readCap))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, ErrBadRequest
	}
	return raw, nil
}

func decodeRaw[T any](raw []byte, out *T) error {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return ErrUnprocessable
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return ErrUnprocessable
	}
	if dec.More() {
		return ErrUnprocessable
	}
	return nil
}

func principalSubject(r *http.Request) (string, error) {
	p, ok := auth.PrincipalFromContext(r.Context())
	if !ok || p == nil || p.Subject == "" {
		return "", ErrForbidden
	}
	return p.Subject, nil
}

func requireSubject(r *http.Request, sysID string) error {
	sub, err := principalSubject(r)
	if err != nil {
		return err
	}
	if sub != sysID {
		return ErrForbidden
	}
	return nil
}

func intResources(cpu, mem int, disk *int) domain.Resources {
	return domain.Resources{CPUMillis: int64(cpu), MemoryBytes: int64(mem), DiskBytes: func() *int64 {
		if disk == nil {
			return nil
		}
		v := int64(*disk)
		return &v
	}()}
}

func enrollmentHTTP(e Enrollment) nodehttp.Registration {
	out := nodehttp.Registration{
		Id: e.ID, Capabilities: e.Capabilities, CreatedAt: e.CreatedAt, UpdatedAt: e.UpdatedAt,
		Revision: int(e.Revision), SchemaVersion: nodehttp.RegistrationSchemaVersion(domain.SchemaV1),
		Status: nodehttp.RegistrationStatus(e.Status), SystemId: e.SystemID,
	}
	out.Resources.CpuMillis = int(e.Resources.CPUMillis)
	out.Resources.MemoryBytes = int(e.Resources.MemoryBytes)
	if e.Resources.DiskBytes != nil {
		v := int(*e.Resources.DiskBytes)
		out.Resources.DiskBytes = &v
	}
	return out
}

func (t *transport) EnrollNode(w http.ResponseWriter, r *http.Request, params nodehttp.EnrollNodeParams) {
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.Enrollment
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	enr, status, out, err := t.svc.EnrollNode(r.Context(), params.IdempotencyKey, raw, body.Capabilities, intResources(body.Resources.CpuMillis, body.Resources.MemoryBytes, body.Resources.DiskBytes))
	if err != nil {
		writeProblem(w, err)
		return
	}
	if status == 201 {
		writeJSON(w, status, enrollmentHTTP(enr))
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) GetEnrollment(w http.ResponseWriter, r *http.Request, regId string) {
	enr, err := t.svc.GetEnrollment(r.Context(), regId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, enrollmentHTTP(enr))
}

func (t *transport) Heartbeat(w http.ResponseWriter, r *http.Request, sysId string, params nodehttp.HeartbeatParams) {
	if err := requireSubject(r, sysId); err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.Heartbeat
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	status, out, err := t.svc.Heartbeat(r.Context(), sysId, params.IdempotencyKey, raw, int64(body.AvailableSlots), intResources(body.Capacity.CpuMillis, body.Capacity.MemoryBytes, body.Capacity.DiskBytes))
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) ClaimLease(w http.ResponseWriter, r *http.Request, sysId string, params nodehttp.ClaimLeaseParams) {
	if err := requireSubject(r, sysId); err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.ClaimLeaseJSONBody
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.ClaimLease(r.Context(), sysId, params.IdempotencyKey, raw, body.AttemptId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) GetAttemptJob(w http.ResponseWriter, r *http.Request, attId string) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	job, err := t.svc.GetAttemptJob(r.Context(), sub, attId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (t *transport) RenewLease(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.RenewLeaseParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.RenewLease(r.Context(), sub, attId, params.XFenceToken, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) CompleteAttempt(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.CompleteAttemptParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.Completion
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	var measuredUsage *int64
	if body.MeasuredUsage != nil {
		v := int64(*body.MeasuredUsage)
		if v > 1<<53-1 {
			writeProblem(w, ErrUnprocessable)
			return
		}
		measuredUsage = &v
	}
	var measuredDurationMS *int64
	if body.MeasuredDurationMs != nil {
		v := *body.MeasuredDurationMs
		if v < 0 || v > 1<<53-1 {
			writeProblem(w, ErrUnprocessable)
			return
		}
		measuredDurationMS = &v
	}
	outcomeClass := ""
	if body.OutcomeClass != nil {
		outcomeClass = string(*body.OutcomeClass)
	}
	executorDigest := ""
	if body.ExecutorDigest != nil {
		executorDigest = *body.ExecutorDigest
	}
	_, status, out, err := t.svc.CompleteAttemptWithOutcomeClass(r.Context(), sub, attId, params.XFenceToken, int64(body.ExitCode), outcomeClass, executorDigest, measuredUsage, measuredDurationMS, body.LogComplete, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) AppendAttemptLogs(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.AppendAttemptLogsParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.LogBatch
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	if err := t.svc.AppendAttemptLogs(r.Context(), sub, attId, params.XFenceToken, int64(body.Offset), body.Messages, params.IdempotencyKey, raw); err != nil {
		writeProblem(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, nodehttp.Accepted{Id: attId, State: "accepted"})
}

func (t *transport) PresignArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignArtifactParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.PresignRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.PresignArtifact(r.Context(), sub, attId, params.XFenceToken, body.ArtifactPath, string(body.Method), params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) IssueAttemptCredentials(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.IssueAttemptCredentialsParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.IssueAttemptCredentials(r.Context(), sub, attId, params.XFenceToken, params.IdempotencyKey, []byte("creds:"+attId))
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}
func (t *transport) IssueNodeTicket(w http.ResponseWriter, r *http.Request, sysId string, params nodehttp.IssueNodeTicketParams) {
	if err := requireSubject(r, sysId); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, body, err := t.svc.IssueTicket(r.Context(), sysId, params.IdempotencyKey)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, body)
}

type nodeFrame struct {
	Type     string         `json:"type"`
	Sequence int64          `json:"sequence"`
	Payload  map[string]any `json:"payload"`
}

func writeOfferFrames(ctx context.Context, conn *websocket.Conn, svc *Service, sysID string, poolID *string, sequence *int64, sent map[string]struct{}) error {
	attempts, err := svc.OfferedAttemptsInPool(ctx, *poolID, sysID)
	if err != nil {
		nextPoolID, poolErr := svc.ResolveSystemPool(ctx, sysID)
		if poolErr != nil {
			return err
		}
		if nextPoolID != *poolID {
			*poolID = nextPoolID
			attempts, err = svc.OfferedAttemptsInPool(ctx, *poolID, sysID)
		}
		if err != nil {
			return err
		}
	}
	for _, attempt := range attempts {
		if _, ok := sent[attempt.ID]; ok {
			continue
		}
		frame := nodeFrame{Type: "offer", Sequence: *sequence, Payload: map[string]any{"attempt": attempt}}
		*sequence++
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
			return err
		}
		sent[attempt.ID] = struct{}{}
	}
	return nil
}

func (t *transport) OpenNodeChannel(w http.ResponseWriter, r *http.Request, sysId string) {
	protocol, token, ok := wsticket.FromSubprotocols(r)
	if !ok {
		writeProblem(w, ErrBadRequest)
		return
	}
	if err := t.svc.ConsumeTicket(r.Context(), sysId, token); err != nil {
		writeProblem(w, err)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "node channel closed") }()
	ctx := conn.CloseRead(r.Context())
	poolID, err := t.svc.ResolveSystemPool(ctx, sysId)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		return
	}
	var sequence int64
	sent := make(map[string]struct{})
	if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "offer projection failed")
		return
	}
	ticker := time.NewTicker(t.svc.ChannelPollInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.Ping(ctx); err != nil {
				return
			}
			if err := writeOfferFrames(ctx, conn, t.svc, sysId, &poolID, &sequence, sent); err != nil {
				return
			}
		}
	}
}

var _ nodehttp.ServerInterface = (*transport)(nil)

// ParsePositiveFence is retained for tests and future strict transport use.
func ParsePositiveFence(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 {
		return 0, ErrBadRequest
	}
	return n, nil
}
