package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func testHandler(t *testing.T, env *nodeTestEnv, subject string) http.Handler {
	t.Helper()
	authenticator := auth.AuthenticatorFunc(func(ctx context.Context, r *http.Request, token string) (*auth.Principal, error) {
		if token != "ok" {
			return nil, errors.New("invalid token")
		}
		return &auth.Principal{Subject: subject, Method: auth.MethodNodeJWT}, nil
	})
	h, err := NewHandler(env.svc, authenticator)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer ok")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHTTPNodeLifecycle(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	enrollBody := map[string]any{"capabilities": []string{"linux"}, "resources": map[string]any{"cpu_millis": 1000, "memory_bytes": 1024}}
	rec := doJSON(t, h, "POST", "/v1/node/enroll", enrollBody, map[string]string{"Idempotency-Key": "http-enroll"})
	if rec.Code != 201 {
		t.Fatalf("enroll status=%d body=%s", rec.Code, rec.Body.String())
	}
	var reg domain.Registration
	if err := json.Unmarshal(rec.Body.Bytes(), &reg); err != nil {
		t.Fatal(err)
	}
	firstBody := rec.Body.String()
	rec = doJSON(t, h, "POST", "/v1/node/enroll", enrollBody, map[string]string{"Idempotency-Key": "http-enroll"})
	if rec.Code != 201 || rec.Body.String() != firstBody || !strings.Contains(rec.Body.String(), reg.ID) {
		t.Fatalf("enroll replay status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "GET", "/v1/node/enroll/"+reg.ID+"/status", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("enrollment status=%d", rec.Code)
	}

	hb := map[string]any{"available_slots": 1, "capacity": map[string]any{"cpu_millis": 4000, "memory_bytes": 4096}}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", hb, map[string]string{"Idempotency-Key": "http-hb"})
	if rec.Code != 202 {
		t.Fatalf("heartbeat status=%d body=%s", rec.Code, rec.Body.String())
	}

	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	env.offerAttempt(t, poolID, sysID, attemptID, jobID, domain.HandoffJITEphemeral, "moby-rootless", 1)
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "http-claim"})
	if rec.Code != 200 {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)

	rec = doJSON(t, h, "POST", "/v1/node/attempts/"+attemptID+"/lease/renew", map[string]any{}, map[string]string{"Idempotency-Key": "http-renew", "X-Fence-Token": fence})
	if rec.Code != 200 {
		t.Fatalf("renew status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/"+attemptID+"/logs", map[string]any{"offset": 0, "messages": []string{"hello"}}, map[string]string{"Idempotency-Key": "http-log", "X-Fence-Token": fence})
	if rec.Code != 202 {
		t.Fatalf("logs status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/"+attemptID+"/complete", map[string]any{"exit_code": 0, "completion_id": "cmp-http"}, map[string]string{"Idempotency-Key": "http-complete", "X-Fence-Token": fence})
	if rec.Code != 200 {
		t.Fatalf("complete status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHTTPAuthzValidationAndUnavailable(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, "POST", "/v1/node/enroll", map[string]any{}, map[string]string{"Idempotency-Key": "bad"})
	if rec.Code != 422 {
		t.Fatalf("bad enroll status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/other/heartbeat", map[string]any{"available_slots": 1, "capacity": map[string]any{"cpu_millis": 1, "memory_bytes": 1}}, map[string]string{"Idempotency-Key": "hb-mismatch"})
	if rec.Code != 403 {
		t.Fatalf("subject mismatch status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{"available_slots": 1, "capacity": map[string]any{"cpu_millis": 1, "memory_bytes": 1}}, nil)
	if rec.Code != 400 {
		t.Fatalf("missing idempotency status=%d", rec.Code)
	}
	for _, tc := range []struct{ method, path string }{
		{"POST", "/v1/node/" + sysID + "/ws-ticket"},
		{"GET", "/v1/node/" + sysID + "/channel"},
		{"POST", "/v1/node/attempts/att_x/credentials"},
		{"POST", "/v1/node/attempts/att_x/artifacts/presign"},
	} {
		rec = doJSON(t, h, tc.method, tc.path, map[string]any{}, map[string]string{"Idempotency-Key": "x", "X-Fence-Token": "1"})
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s status=%d", tc.method, tc.path, rec.Code)
		}
	}
}

func TestHTTPDecodeAndAuthFailures(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	req := httptest.NewRequest("POST", "/v1/node/enroll", bytes.NewBufferString("{"))
	req.Header.Set("Authorization", "Bearer bad")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("bad token status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": "att_x"}, nil)
	if rec.Code != 400 {
		t.Fatalf("missing claim idempotency status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/lease/renew", map[string]any{}, map[string]string{"Idempotency-Key": "r", "X-Fence-Token": "abc"})
	if rec.Code != 400 {
		t.Fatalf("bad fence status=%d", rec.Code)
	}
	req = httptest.NewRequest("POST", "/v1/node/enroll", bytes.NewBufferString("{"))
	req.Header.Set("Authorization", "Bearer ok")
	req.Header.Set("Idempotency-Key", "malformed")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 422 {
		t.Fatalf("malformed body status=%d", rec.Code)
	}
	rec = doJSON(t, h, "GET", "/v1/node/enroll/reg_missing/status", nil, nil)
	if rec.Code != 404 {
		t.Fatalf("missing registration status=%d", rec.Code)
	}
}

func TestHTTPMoreValidationBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, "POST", "/v1/node/enroll", map[string]any{"capabilities": []string{"linux"}, "resources": map[string]any{"cpu_millis": -1, "memory_bytes": 1}}, map[string]string{"Idempotency-Key": "neg"})
	if rec.Code != 422 {
		t.Fatalf("negative resources status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/heartbeat", map[string]any{"available_slots": -1, "capacity": map[string]any{"cpu_millis": 1, "memory_bytes": 1}}, map[string]string{"Idempotency-Key": "hbneg"})
	if rec.Code != 422 {
		t.Fatalf("negative heartbeat status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/"+sysID+"/leases/claim", map[string]any{}, map[string]string{"Idempotency-Key": "claim-missing"})
	if rec.Code != 422 {
		t.Fatalf("missing attempt claim status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/logs", map[string]any{"offset": -1, "messages": []string{"x"}}, map[string]string{"Idempotency-Key": "logneg", "X-Fence-Token": "1"})
	if rec.Code != 422 {
		t.Fatalf("negative log status=%d", rec.Code)
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/complete", map[string]any{"exit_code": 0}, map[string]string{"Idempotency-Key": "complete-missing", "X-Fence-Token": "1"})
	if rec.Code != 422 {
		t.Fatalf("missing completion_id status=%d", rec.Code)
	}
}

func TestHTTPMalformedMutationBodies(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	for _, path := range []string{
		"/v1/node/" + sysID + "/leases/claim",
		"/v1/node/attempts/att_x/lease/renew",
		"/v1/node/attempts/att_x/logs",
		"/v1/node/attempts/att_x/complete",
	} {
		req := httptest.NewRequest("POST", path, bytes.NewBufferString("{"))
		req.Header.Set("Authorization", "Bearer ok")
		req.Header.Set("Idempotency-Key", "bad-json")
		req.Header.Set("X-Fence-Token", "1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code >= 500 {
			t.Fatalf("%s status=%d", path, rec.Code)
		}
	}
}

func TestHTTPHelpersAndDiskResource(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, 200, map[string]string{"ok": "true"})
	if rec.Code != 200 || rec.Body.Len() == 0 {
		t.Fatalf("writeJSON %d", rec.Code)
	}
	disk := 1024
	res := intResources(1, 2, &disk)
	if res.DiskBytes == nil || *res.DiskBytes != 1024 {
		t.Fatalf("resources %#v", res)
	}
	env := newNodeTestEnv(t)
	h := testHandler(t, env, "sys")
	rec = doJSON(t, h, "POST", "/v1/node/enroll", map[string]any{"capabilities": []string{"linux"}, "resources": map[string]any{"cpu_millis": 1, "memory_bytes": 1, "disk_bytes": 1024}}, map[string]string{"Idempotency-Key": "disk"})
	if rec.Code != 201 {
		t.Fatalf("disk enroll status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHTTPIdempotencyConflictAndGenericInternalError(t *testing.T) {
	for name, err := range map[string]error{
		"nodeapi":  ErrIdempotency,
		"inflight": redisstore.ErrIdempotencyInflight,
		"mismatch": redisstore.ErrIdempotencyMismatch,
	} {
		rec := httptest.NewRecorder()
		writeProblem(rec, err)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s status=%d, want 409", name, rec.Code)
		}
		var p problem
		if uerr := json.Unmarshal(rec.Body.Bytes(), &p); uerr != nil {
			t.Fatal(uerr)
		}
		if p.Code != "ERR_IDEMPOTENCY_CONFLICT" || p.Title != "Conflict" || p.Status != http.StatusConflict {
			t.Fatalf("%s problem=%+v", name, p)
		}
	}

	env := newNodeTestEnv(t)
	h := testHandler(t, env, "sys")
	first := map[string]any{"capabilities": []string{"linux"}, "resources": map[string]any{"cpu_millis": 1000, "memory_bytes": 1024}}
	second := map[string]any{"capabilities": []string{"linux", "gpu"}, "resources": map[string]any{"cpu_millis": 2000, "memory_bytes": 2048}}
	rec := doJSON(t, h, "POST", "/v1/node/enroll", first, map[string]string{"Idempotency-Key": "http-conflict"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("first enroll status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/enroll", second, map[string]string{"Idempotency-Key": "http-conflict"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("conflict enroll status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.Code != "ERR_IDEMPOTENCY_CONFLICT" || p.Title != "Conflict" {
		t.Fatalf("conflict problem=%+v", p)
	}

	rec = httptest.NewRecorder()
	writeProblem(rec, errors.New("redis tcp 10.0.0.5:6379 auth failed"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("internal status=%d, want 500", rec.Code)
	}
	var ip problem
	if err := json.Unmarshal(rec.Body.Bytes(), &ip); err != nil {
		t.Fatal(err)
	}
	if ip.Detail != "internal server error" || strings.Contains(rec.Body.String(), "10.0.0.5") {
		t.Fatalf("internal error leaked detail: %+v", ip)
	}
}

func TestHTTPMaxBodyBytesLimit(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.MaxBodyBytes = 64
	h := testHandler(t, env, "sys")
	oversized := map[string]any{
		"capabilities": []string{"linux", strings.Repeat("a", 80)},
		"resources":    map[string]any{"cpu_millis": 1000, "memory_bytes": 1024},
	}
	rec := doJSON(t, h, "POST", "/v1/node/enroll", oversized, map[string]string{"Idempotency-Key": "too-big"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("oversized status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
}

func TestHTTPProblemCodes(t *testing.T) {
	for err, want := range map[error]string{
		ErrNotHolder:           "ERR_NOT_HOLDER",
		ErrSystemNotOnline:     "ERR_SYSTEM_NOT_ONLINE",
		ErrAttemptNotClaimable: "ERR_ATTEMPT_NOT_CLAIMABLE",
		ErrAttemptState:        "ERR_ATTEMPT_STATE",
		ErrNoLease:             "ERR_NO_LEASE",
		ErrNotImplemented:      "ERR_SERVICE_UNAVAILABLE",
	} {
		rec := httptest.NewRecorder()
		writeProblem(rec, err)
		var p problem
		if uerr := json.Unmarshal(rec.Body.Bytes(), &p); uerr != nil {
			t.Fatal(uerr)
		}
		if p.Code != want {
			t.Errorf("%v code=%q want %q", err, p.Code, want)
		}
	}
}
