package nodeapi

import (
	"net/http"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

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
	var body nodehttp.Enrollment
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	enr, status, _, err := t.svc.EnrollNode(r.Context(), sub, params.IdempotencyKey, raw, body.Capabilities, intResources(body.Resources.CpuMillis, body.Resources.MemoryBytes, body.Resources.DiskBytes))
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, status, enrollmentHTTP(enr))
}

func (t *transport) GetEnrollment(w http.ResponseWriter, r *http.Request, regId string) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	enr, err := t.svc.GetEnrollment(r.Context(), sub, regId)
	if err != nil {
		writeProblem(w, err)
		return
	}
	problem.WriteJSON(w, http.StatusOK, enrollmentHTTP(enr))
}
