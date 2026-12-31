package nodeapi

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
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
	hub := newNodeChannelHub(service.deps.Push)
	tr := &transport{svc: service, hub: hub}
	core := nodehttp.HandlerFromMux(tr, mux)
	authed := auth.RequireAuthentication(authenticator, core)
	root := http.NewServeMux()
	root.HandleFunc("GET /v1/node/{sysId}/channel", func(w http.ResponseWriter, r *http.Request) {
		tr.OpenNodeChannel(w, r, r.PathValue("sysId"))
	})
	root.Handle("/", authed)
	return handlerWithCloser{Handler: root, closer: hub}, nil
}

type handlerWithCloser struct {
	http.Handler
	closer io.Closer
}

func (h handlerWithCloser) Close() error {
	if h.closer == nil {
		return nil
	}
	return h.closer.Close()
}

type transport struct {
	svc *Service
	hub *nodeChannelHub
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
	problem.Write(w, problem.Problem{
		Title:  title,
		Status: status,
		Detail: detail,
		Code:   code,
	})
}

func writeRaw(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body) //nolint:gosec // response Content-Type is application/json, not HTML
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
	if !ok || p == nil {
		return "", ErrForbidden
	}
	sub, valid := auth.NormalizeNodeSubject(p.Subject)
	if !valid {
		return "", ErrForbidden
	}
	return sub, nil
}

func requireSubject(r *http.Request, sysID string) error {
	if sysID == "" {
		return ErrForbidden
	}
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
	if e.EnrollingSubject != "" {
		sub := e.EnrollingSubject
		out.EnrollingSubject = &sub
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
	subject, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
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
	enr, status, out, err := t.svc.EnrollNode(r.Context(), subject, params.IdempotencyKey, raw, body.Capabilities, intResources(body.Resources.CpuMillis, body.Resources.MemoryBytes, body.Resources.DiskBytes))
	if err != nil {
		writeProblem(w, err)
		return
	}
	if status == 201 {
		problem.WriteJSON(w, status, enrollmentHTTP(enr))
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) GetEnrollment(w http.ResponseWriter, r *http.Request, regId string) {
	subject, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	enr, err := t.svc.GetEnrollment(r.Context(), subject, regId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, enrollmentHTTP(enr))
}

func parseHeartbeatPSI(body nodehttp.Heartbeat) (*redisstore.HeartbeatPSI, error) {
	present := 0
	for _, ptr := range []*int64{body.CpuAvg10Micro, body.MemoryAvg10Micro, body.IoAvg10Micro, body.AsOfMs} {
		if ptr != nil {
			present++
		}
	}
	if present == 0 {
		return nil, nil
	}
	if present != 4 {
		return nil, ErrUnprocessable
	}
	const maxPSIMicro int64 = 100_000_000
	const maxSafeInt64 int64 = 1<<53 - 1
	cpu, mem, ioVal, asOf := *body.CpuAvg10Micro, *body.MemoryAvg10Micro, *body.IoAvg10Micro, *body.AsOfMs
	if cpu < 0 || cpu > maxPSIMicro || mem < 0 || mem > maxPSIMicro || ioVal < 0 || ioVal > maxPSIMicro || asOf < 1 || asOf > maxSafeInt64 {
		return nil, ErrUnprocessable
	}
	return &redisstore.HeartbeatPSI{
		CPUAvg10Micro:    cpu,
		MemoryAvg10Micro: mem,
		IOAvg10Micro:     ioVal,
		AsOfMs:           asOf,
	}, nil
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
	psi, err := parseHeartbeatPSI(body)
	if err != nil {
		writeProblem(w, err)
		return
	}
	var cachedImages []string
	if body.CachedImageDigests != nil {
		cachedImages = *body.CachedImageDigests
	}
	status, out, err := t.svc.HeartbeatWithTelemetry(r.Context(), sysId, params.IdempotencyKey, raw, int64(body.AvailableSlots), intResources(body.Capacity.CpuMillis, body.Capacity.MemoryBytes, body.Capacity.DiskBytes), psi, cachedImages)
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
	problem.WriteJSON(w, http.StatusOK, job)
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
	cacheTel, err := parseCompletionCacheTelemetry(body.CacheTelemetry)
	if err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.CompleteAttemptWithTelemetry(r.Context(), sub, attId, params.XFenceToken, int64(body.ExitCode), outcomeClass, executorDigest, measuredUsage, measuredDurationMS, body.LogComplete, cacheTel, params.IdempotencyKey, raw)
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
	problem.WriteJSON(w, http.StatusAccepted, nodehttp.Accepted{Id: attId, State: "accepted"})
}

func (t *transport) IssueAttemptCredentials(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.IssueAttemptCredentialsParams) {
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
	if len(strings.TrimSpace(string(raw))) == 0 {
		_, status, out, err := t.svc.IssueAttemptCredentials(r.Context(), sub, attId, params.XFenceToken, params.IdempotencyKey, []byte("creds:"+attId))
		if err != nil {
			writeProblem(w, err)
			return
		}
		writeRaw(w, status, out)
		return
	}
	var body nodehttp.CredentialsRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	req := &CredentialsRequest{}
	if body.SecretRefs != nil {
		req.SecretRefs = append([]string(nil), (*body.SecretRefs)...)
	}
	if body.Delivery != nil {
		req.Delivery = string(*body.Delivery)
	}
	_, status, out, err := t.svc.IssueAttemptCredentialsWithRequest(r.Context(), sub, attId, params.XFenceToken, params.IdempotencyKey, raw, req)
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

var _ nodehttp.ServerInterface = (*transport)(nil)

// ParsePositiveFence is retained for tests and future strict transport use.
func ParsePositiveFence(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 {
		return 0, ErrBadRequest
	}
	return n, nil
}
