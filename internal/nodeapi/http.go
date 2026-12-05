package nodeapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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
	core := nodehttp.HandlerFromMux(&transport{svc: service}, mux)
	return auth.RequireAuthentication(authenticator, core), nil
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
	detail := "internal server error"
	switch {
	case errors.Is(err, ErrBadRequest):
		status, code, title, detail = http.StatusBadRequest, "ERR_BAD_REQUEST", "Bad Request", "bad request"
	case errors.Is(err, ErrUnprocessable):
		status, code, title, detail = http.StatusUnprocessableEntity, "ERR_UNPROCESSABLE", "Unprocessable Entity", "request does not satisfy the operation contract"
	case errors.Is(err, ErrNotHolder):
		status, code, title, detail = http.StatusForbidden, "ERR_NOT_HOLDER", "Forbidden", "not lease holder"
	case errors.Is(err, ErrForbidden):
		status, code, title, detail = http.StatusForbidden, "ERR_SUBJECT_MISMATCH", "Forbidden", "forbidden"
	case errors.Is(err, ErrNotFound):
		status, code, title, detail = http.StatusNotFound, "ERR_NOT_FOUND", "Not Found", "not found"
	case errors.Is(err, ErrIdempotency),
		errors.Is(err, redisstore.ErrIdempotencyInflight),
		errors.Is(err, redisstore.ErrIdempotencyMismatch):
		status, code, title, detail = http.StatusConflict, "ERR_IDEMPOTENCY_CONFLICT", "Conflict", "idempotency key conflict"
	case errors.Is(err, ErrSystemNotOnline):
		status, code, title, detail = http.StatusConflict, "ERR_SYSTEM_NOT_ONLINE", "Conflict", "system is not online"
	case errors.Is(err, ErrAttemptNotClaimable):
		status, code, title, detail = http.StatusConflict, "ERR_ATTEMPT_NOT_CLAIMABLE", "Conflict", "attempt is not claimable"
	case errors.Is(err, ErrAttemptState):
		status, code, title, detail = http.StatusConflict, "ERR_ATTEMPT_STATE", "Conflict", "attempt is in unexpected state"
	case errors.Is(err, ErrNoLease):
		status, code, title, detail = http.StatusConflict, "ERR_NO_LEASE", "Conflict", "attempt has no active lease"
	case errors.Is(err, ErrConflict):
		status, code, title, detail = http.StatusConflict, "ERR_STATE_CONFLICT", "Conflict", "state conflict"
		if strings.Contains(err.Error(), "ERR_FENCE_MISMATCH") {
			code = "ERR_FENCE_MISMATCH"
		}
	case errors.Is(err, ErrNotImplemented):
		status, code, title, detail = http.StatusServiceUnavailable, "ERR_SERVICE_UNAVAILABLE", "Service Unavailable", "backing service unavailable"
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

func (t *transport) readBody(r *http.Request) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	limit := t.svc.cfg.MaxBodyBytes
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: request body exceeds max_body_bytes", ErrBadRequest)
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
	raw, err := t.readBody(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.Enrollment
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.EnrollNode(r.Context(), params.IdempotencyKey, raw, body.Capabilities, intResources(body.Resources.CpuMillis, body.Resources.MemoryBytes, body.Resources.DiskBytes))
	if err != nil {
		writeProblem(w, err)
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
	raw, err := t.readBody(r)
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
	raw, err := t.readBody(r)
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

func (t *transport) RenewLease(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.RenewLeaseParams) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := t.readBody(r)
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
	raw, err := t.readBody(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	var body nodehttp.Completion
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	if body.CompletionId == "" {
		writeProblem(w, fmt.Errorf("%w: completion_id is required", ErrUnprocessable))
		return
	}
	_, status, out, err := t.svc.CompleteAttempt(r.Context(), sub, attId, params.XFenceToken, int64(body.ExitCode), params.IdempotencyKey, raw)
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
	raw, err := t.readBody(r)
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

func unavailable(w http.ResponseWriter) { writeProblem(w, ErrNotImplemented) }

func (t *transport) PresignArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignArtifactParams) {
	unavailable(w)
}
func (t *transport) IssueAttemptCredentials(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.IssueAttemptCredentialsParams) {
	unavailable(w)
}
func (t *transport) IssueNodeTicket(w http.ResponseWriter, r *http.Request, sysId string, params nodehttp.IssueNodeTicketParams) {
	unavailable(w)
}
func (t *transport) OpenNodeChannel(w http.ResponseWriter, r *http.Request, sysId string) {
	unavailable(w)
}

var _ nodehttp.ServerInterface = (*transport)(nil)
