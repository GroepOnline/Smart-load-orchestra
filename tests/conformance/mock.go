package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// mockAttempt is the server-side lease record the reference implementation
// mutates under the same fencing rules the Lua scripts enforce.
type mockAttempt struct {
	id                 string
	sysID              string
	jobID              string
	state              string
	fence              int64
	leaseExpiry        int64 // unix ms
	revision           int64
	measuredUsage      *int64
	measuredDurationMS *int64
	logComplete        *bool
}

type mockRegistration struct {
	sysID  string
	status string
}

type idemRecord struct {
	bodyHash string
	status   int
	ctype    string
	body     []byte
}

type mockState struct {
	mu        sync.Mutex
	now       func() time.Time
	systems   map[string]string
	attempts  map[string]*mockAttempt
	regs      map[string]*mockRegistration
	idem      map[string]idemRecord
	regSeq    uint64
	ticketSeq uint64
}

// MockServer is the in-memory reference implementation of the Plane-2
// /v1/node/* contract. It exists so `go test -race ./tests/conformance/...`
// verifies the suite deterministically without a live chef-server; point
// CHEF_CONFORMANCE_TARGET_URL at any conforming server to run the same
// checks black-box.
type MockServer struct {
	*httptest.Server
	state *mockState
}

// NewMockServer seeds the deterministic fixture world and returns a running
// reference server. Close is registered on t.Cleanup.
func NewMockServer(t TB) *MockServer {
	t.Helper()
	m := &mockState{
		now: func() time.Time { return MockEpoch },
		systems: map[string]string{
			SysOnline: "online", SysDraining: "draining", SysOffline: "offline",
			SysActive: "active", SysPaused: "paused", SysOther: "online",
		},
		attempts: map[string]*mockAttempt{},
		regs: map[string]*mockRegistration{
			RegBound: {sysID: SysOnline, status: "approved"},
		},
		idem: map[string]idemRecord{},
	}
	leaseLive := MockEpochMillis + 45000 // running_lease_ttl_ms bootstrap value
	add := func(id, sys, state string, fence int64, lease int64) {
		m.attempts[id] = &mockAttempt{
			id: id, sysID: sys, jobID: "job_" + tail26(uint64(len(m.attempts)+1)),
			state: state, fence: fence, leaseExpiry: lease, revision: 1,
		}
	}
	for _, id := range []string{AttOffer1, AttOffer2, AttOffer3, AttOfferDrain, AttOfferOffline, AttOfferActive, AttOfferPaused, AttOfferOther} {
		sys := SysOnline
		switch id {
		case AttOfferDrain:
			sys = SysDraining
		case AttOfferOffline:
			sys = SysOffline
		case AttOfferActive:
			sys = SysActive
		case AttOfferPaused:
			sys = SysPaused
		case AttOfferOther:
			sys = SysOther
		}
		add(id, sys, "offered", 0, leaseLive)
	}
	add(AttRun, SysOnline, "running", FenceRun, leaseLive)
	add(AttRunDrain, SysDraining, "running", FenceRunDrain, leaseLive)
	add(AttRunOffline, SysOffline, "running", FenceRunOff, leaseLive)
	add(AttRunActive, SysActive, "running", FenceRunAct, leaseLive)
	add(AttRunPaused, SysPaused, "running", FenceRunPaus, leaseLive)
	add(AttRunOther, SysOther, "running", FenceRunOth, leaseLive)
	add(AttRecon, SysOnline, "reconciling", FenceRecon, leaseLive)
	add(AttDone, SysOnline, "succeeded", FenceDone, leaseLive)
	add(AttExpired, SysOnline, "running", FenceExpired, MockEpochMillis-1)
	srv := &MockServer{state: m}
	srv.Server = httptest.NewServer(http.HandlerFunc(m.serve))
	t.Cleanup(srv.Close)
	return srv
}

// SetNow replaces the mock clock; primarily for lease-expiry scenarios.
func (s *MockServer) SetNow(now func() time.Time) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	s.state.now = now
}

type handlerFunc func(http.ResponseWriter, *http.Request, map[string]string, string)

func (m *mockState) serve(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/v1/node/") {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown route")
		return
	}
	if !conformingUserAgent(r.Header.Get("User-Agent")) {
		writeProblem(w, http.StatusForbidden, CodeUserAgent, "forbidden", "missing or malformed User-Agent")
		return
	}
	handler, params, status := m.route(r.Method, r.URL.Path)
	if handler == nil {
		code := CodeNotFound
		if status == http.StatusMethodNotAllowed {
			code = CodeBadRequest
		}
		writeProblem(w, status, code, "request rejected", "no route matches method and path")
		return
	}
	m.mu.Lock()
	now := m.now()
	m.mu.Unlock()
	claims, ok := bearerClaims(r, now)
	if !ok {
		writeProblem(w, http.StatusUnauthorized, CodeUnauthorized, "unauthorized", "missing, malformed, expired or oversized bearer token")
		return
	}
	handler(w, r, params, claims.Subject)
}

// route resolves method+path against the Plane-2 route table. Literal
// segments outrank {param} wildcards; a path match with a wrong method
// yields 405.
func (m *mockState) route(method, path string) (handlerFunc, map[string]string, int) {
	type routeDef struct {
		method string
		segs   []string
		handle handlerFunc
	}
	routes := []routeDef{
		{"POST", []string{"v1", "node", "enroll"}, m.hEnroll},
		{"GET", []string{"v1", "node", "enroll", "{regId}", "status"}, m.hEnrollStatus},
		{"POST", []string{"v1", "node", "{sysId}", "ws-ticket"}, m.hWsTicket},
		{"GET", []string{"v1", "node", "{sysId}", "channel"}, m.hChannel},
		{"POST", []string{"v1", "node", "{sysId}", "heartbeat"}, m.hHeartbeat},
		{"POST", []string{"v1", "node", "{sysId}", "leases", "claim"}, m.hClaim},
		{"POST", []string{"v1", "node", "attempts", "{attId}", "lease", "renew"}, m.hRenew},
		{"POST", []string{"v1", "node", "attempts", "{attId}", "credentials"}, m.hCredentials},
		{"POST", []string{"v1", "node", "attempts", "{attId}", "artifacts", "presign"}, m.hPresign},
		{"POST", []string{"v1", "node", "attempts", "{attId}", "logs"}, m.hLogs},
		{"POST", []string{"v1", "node", "attempts", "{attId}", "complete"}, m.hComplete},
	}
	segs := strings.Split(strings.Trim(path, "/"), "/")
	best, bestScore := -1, -1
	for i, rd := range routes {
		if len(rd.segs) != len(segs) {
			continue
		}
		score, ok := 0, true
		for j, seg := range rd.segs {
			if strings.HasPrefix(seg, "{") {
				continue
			}
			if seg != segs[j] {
				ok = false
				break
			}
			score++
		}
		if ok && score > bestScore {
			best, bestScore = i, score
		}
	}
	if best < 0 {
		return nil, nil, http.StatusNotFound
	}
	rd := routes[best]
	params := map[string]string{}
	for j, seg := range rd.segs {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			params[seg[1:len(seg)-1]] = segs[j]
		}
	}
	if rd.method != method {
		return nil, params, http.StatusMethodNotAllowed
	}
	return rd.handle, params, 0
}

func bearerClaims(r *http.Request, now time.Time) (jwtClaims, bool) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return jwtClaims{}, false
	}
	return verifyMockJWT(strings.TrimPrefix(h, "Bearer "), now)
}

// conformingUserAgent enforces chefgroep-exec-<component>/<version> with the
// same token grammar internal/httpclient.New accepts.
func conformingUserAgent(ua string) bool {
	if !strings.HasPrefix(ua, "chefgroep-exec-") {
		return false
	}
	parts := strings.SplitN(strings.TrimPrefix(ua, "chefgroep-exec-"), "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return false
	}
	return validUserAgentPart(parts[0]) && validUserAgentPart(parts[1])
}

func validUserAgentPart(part string) bool {
	for i := 0; i < len(part); i++ {
		c := part[i]
		if asciiAlphanumeric(c) {
			continue
		}
		if i == 0 || !strings.ContainsRune("._+-", rune(c)) {
			return false
		}
	}
	return true
}

func asciiAlphanumeric(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "ERR_INTERNAL", "internal error", "marshal failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeProblem(w http.ResponseWriter, status int, code, title, detail string) {
	raw, err := json.Marshal(map[string]any{
		"type": "about:blank", "title": title, "status": status,
		"detail": detail, "code": code,
	})
	if err != nil {
		return
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func readBody(r *http.Request) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	return io.ReadAll(io.LimitReader(r.Body, 1<<20))
}

func bodyHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum)
}

// idemBegin enforces the Idempotency-Key contract: the header is required on
// every Plane-2 mutation, a replayed key+payload returns the stored response,
// and key reuse with a different payload is a 409 conflict.
func (m *mockState) idemBegin(w http.ResponseWriter, r *http.Request, scope, rawHash string) bool {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 256 {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "missing Idempotency-Key")
		return false
	}
	full := r.Method + " " + scope + "|" + key
	m.mu.Lock()
	rec, hit := m.idem[full]
	m.mu.Unlock()
	if !hit {
		return true
	}
	if rec.bodyHash != rawHash {
		writeProblem(w, http.StatusConflict, CodeIdempotencyConflict, "conflict", "Idempotency-Key reused with a different payload")
		return false
	}
	w.Header().Set("Content-Type", rec.ctype)
	w.WriteHeader(rec.status)
	_, _ = w.Write(rec.body)
	return false
}

func (m *mockState) idemStore(scope, key, rawHash string, status int, body []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idem[http.MethodPost+" "+scope+"|"+key] = idemRecord{
		bodyHash: rawHash, status: status, ctype: "application/json", body: body,
	}
}

func (m *mockState) storeJSON(w http.ResponseWriter, r *http.Request, scope, rawHash string, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "ERR_INTERNAL", "internal error", "marshal failed")
		return
	}
	m.idemStore(scope, r.Header.Get("Idempotency-Key"), rawHash, status, raw)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// fenceToken extracts X-Fence-Token. Every failure mode — absent, malformed,
// non-positive or mismatched — collapses to 409 ERR_FENCE_MISMATCH, mirroring
// the Lua nil-check on fence_token.
func (m *mockState) fenceToken(w http.ResponseWriter, r *http.Request, want int64) bool {
	raw := r.Header.Get("X-Fence-Token")
	if raw == "" {
		writeProblem(w, http.StatusConflict, CodeFenceMismatch, "conflict", "missing X-Fence-Token")
		return false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 1 || v != want {
		writeProblem(w, http.StatusConflict, CodeFenceMismatch, "conflict", "fence token mismatch")
		return false
	}
	return true
}

func (m *mockState) sysStatus(sysID string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.systems[sysID]
	return s, ok
}

func (m *mockState) getAttempt(attID string) (*mockAttempt, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.attempts[attID]
	return a, ok
}

// requireOnline enforces the claim/renew System.status == "online" gate. The
// comparison is exact: "draining", "offline", "paused", "active" and every
// other non-"online" value rejects.
func (m *mockState) requireOnline(w http.ResponseWriter, sysID string) bool {
	status, ok := m.sysStatus(sysID)
	if !ok {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown system")
		return false
	}
	if status != "online" {
		writeProblem(w, http.StatusForbidden, CodeSystemNotOnline, "forbidden", "System.status is not online")
		return false
	}
	return true
}

func (m *mockState) attemptJSON(a *mockAttempt) map[string]any {
	body := map[string]any{
		"id": a.id, "schema_version": "1.0", "revision": a.revision,
		"created_at": MockEpoch.Format(time.RFC3339), "updated_at": MockEpoch.Format(time.RFC3339),
		"job_id": a.jobID, "system_id": a.sysID, "fence_token": a.fence,
		"lease_expires_at_ms": a.leaseExpiry, "handoff_mode": "jit_ephemeral",
		"isolation_class": "container", "estimated_units": 100, "state": a.state,
	}
	if a.measuredUsage != nil {
		body["measured_usage"] = *a.measuredUsage
	}
	if a.measuredDurationMS != nil {
		body["measured_duration_ms"] = *a.measuredDurationMS
	}
	if a.logComplete != nil {
		body["log_complete"] = *a.logComplete
	}
	return body
}

// ---- request body parsing helpers ----

func jsonObject(raw []byte) (map[string]any, int) {
	var v any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if !json.Valid(raw) || decoder.Decode(&v) != nil {
		return nil, http.StatusBadRequest
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, http.StatusUnprocessableEntity
	}
	return obj, 0
}

func allowedKeys(obj map[string]any, allowed ...string) bool {
	for k := range obj {
		found := false
		for _, a := range allowed {
			if k == a {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func reqString(obj map[string]any, key string) (string, bool) {
	v, ok := obj[key].(string)
	return v, ok
}

func reqBool(obj map[string]any, key string) (bool, bool) {
	v, ok := obj[key].(bool)
	return v, ok
}

func reqInt(obj map[string]any, key string) (int64, bool) {
	switch value := obj[key].(type) {
	case json.Number:
		n, err := value.Int64()
		return n, err == nil
	case float64:
		// Responses decoded by the conformance client use float64.
		if math.Trunc(value) == value && value >= -1<<63 && value < 1<<63 {
			return int64(value), true
		}
	}
	return 0, false
}

func validResources(obj map[string]any) bool {
	res, ok := obj["resources"].(map[string]any)
	if !ok || !allowedKeys(res, "cpu_millis", "memory_bytes", "disk_bytes") {
		return false
	}
	cpu, ok1 := reqInt(res, "cpu_millis")
	mem, ok2 := reqInt(res, "memory_bytes")
	if !ok1 || !ok2 || cpu < 1 || mem < 1 {
		return false
	}
	if _, present := res["disk_bytes"]; present {
		d, ok := reqInt(res, "disk_bytes")
		if !ok || d < 0 {
			return false
		}
	}
	return true
}

func validCapabilities(obj map[string]any) bool {
	caps, ok := obj["capabilities"].([]any)
	if !ok {
		return false
	}
	for _, c := range caps {
		s, ok := c.(string)
		if !ok || s == "" {
			return false
		}
	}
	return true
}

func validHeartbeat(obj map[string]any) bool {
	if !allowedKeys(obj, "capacity", "available_slots") {
		return false
	}
	cap, ok := obj["capacity"].(map[string]any)
	if !ok || !allowedKeys(cap, "cpu_millis", "memory_bytes", "disk_bytes") {
		return false
	}
	cpu, ok1 := reqInt(cap, "cpu_millis")
	mem, ok2 := reqInt(cap, "memory_bytes")
	if !ok1 || !ok2 || cpu < 1 || mem < 1 {
		return false
	}
	if _, present := cap["disk_bytes"]; present {
		d, ok := reqInt(cap, "disk_bytes")
		if !ok || d < 0 {
			return false
		}
	}
	slots, ok := reqInt(obj, "available_slots")
	return ok && slots >= 0
}

func validPresign(obj map[string]any) bool {
	if !allowedKeys(obj, "artifact_path", "method") {
		return false
	}
	if _, ok := reqString(obj, "artifact_path"); !ok {
		return false
	}
	method, ok := reqString(obj, "method")
	return ok && (method == "GET" || method == "PUT")
}

func validLogs(obj map[string]any) bool {
	if !allowedKeys(obj, "offset", "messages") {
		return false
	}
	off, ok := reqInt(obj, "offset")
	if !ok || off < 0 {
		return false
	}
	msgs, ok := obj["messages"].([]any)
	if !ok {
		return false
	}
	for _, msg := range msgs {
		if _, ok := msg.(string); !ok {
			return false
		}
	}
	return true
}

func validCompletion(obj map[string]any) bool {
	if !allowedKeys(obj, "exit_code", "completion_id", "measured_usage", "measured_duration_ms", "log_complete") {
		return false
	}
	if _, ok := reqInt(obj, "exit_code"); !ok {
		return false
	}
	if raw, present := obj["measured_usage"]; present {
		measured, ok := reqInt(map[string]any{"measured_usage": raw}, "measured_usage")
		if !ok || measured < 0 || measured > 1<<53-1 {
			return false
		}
	}
	if raw, present := obj["measured_duration_ms"]; present {
		duration, ok := reqInt(map[string]any{"measured_duration_ms": raw}, "measured_duration_ms")
		if !ok || duration < 0 || duration > 1<<53-1 {
			return false
		}
	}
	if raw, present := obj["log_complete"]; present {
		if _, ok := reqBool(map[string]any{"log_complete": raw}, "log_complete"); !ok {
			return false
		}
	}
	id, ok := reqString(obj, "completion_id")
	return ok && id != ""
}

func rejectBody(w http.ResponseWriter, status int) {
	code := CodeUnprocessable
	if status == http.StatusBadRequest {
		code = CodeBadRequest
	}
	writeProblem(w, status, code, "bad request", "body violates the operation contract")
}

// ---- handlers ----

func (m *mockState) hEnroll(w http.ResponseWriter, r *http.Request, _ map[string]string, _ string) {
	raw, err := readBody(r)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "unreadable body")
		return
	}
	hash := bodyHash(raw)
	if !m.idemBegin(w, r, "enroll", hash) {
		return
	}
	obj, status := jsonObject(raw)
	if status != 0 {
		rejectBody(w, status)
		return
	}
	if !allowedKeys(obj, "resources", "capabilities") || !validResources(obj) || !validCapabilities(obj) {
		rejectBody(w, http.StatusUnprocessableEntity)
		return
	}
	m.mu.Lock()
	m.regSeq++
	regID := "reg_" + tail26(0x0E+m.regSeq)
	m.regs[regID] = &mockRegistration{status: "pending"}
	m.mu.Unlock()
	m.storeJSON(w, r, "enroll", hash, http.StatusAccepted, map[string]any{
		"id": regID, "schema_version": "1.0", "revision": 1,
		"created_at": MockEpoch.Format(time.RFC3339), "updated_at": MockEpoch.Format(time.RFC3339),
		"status": "pending", "resources": obj["resources"], "capabilities": obj["capabilities"],
	})
}

func (m *mockState) hEnrollStatus(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	regID := params["regId"]
	m.mu.Lock()
	reg, ok := m.regs[regID]
	m.mu.Unlock()
	if !ok {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown registration")
		return
	}
	if reg.sysID != "" && reg.sysID != sub {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "subject does not match registration system")
		return
	}
	resp := map[string]any{
		"id": regID, "schema_version": "1.0", "revision": 1,
		"created_at": MockEpoch.Format(time.RFC3339), "updated_at": MockEpoch.Format(time.RFC3339),
		"status": reg.status, "resources": map[string]any{"cpu_millis": 1000, "memory_bytes": 1073741824},
		"capabilities": []string{"jit_ephemeral"},
	}
	if reg.sysID != "" {
		resp["system_id"] = reg.sysID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (m *mockState) hWsTicket(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	sysID := params["sysId"]
	if sub != sysID {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "jwt.sub must equal sysId")
		return
	}
	if _, ok := m.sysStatus(sysID); !ok {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown system")
		return
	}
	raw, err := readBody(r)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "unreadable body")
		return
	}
	hash := bodyHash(raw)
	if !m.idemBegin(w, r, "ws-ticket/"+sysID, hash) {
		return
	}
	m.mu.Lock()
	m.ticketSeq++
	ticket := "tkt_" + tail26(m.ticketSeq)
	m.mu.Unlock()
	m.storeJSON(w, r, "ws-ticket/"+sysID, hash, http.StatusOK,
		map[string]any{"ticket": ticket, "expires_at": MockEpoch.Add(5 * time.Minute).Format(time.RFC3339)})
}

func (m *mockState) hHeartbeat(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	sysID := params["sysId"]
	if sub != sysID {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "jwt.sub must equal sysId")
		return
	}
	if _, ok := m.sysStatus(sysID); !ok {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown system")
		return
	}
	raw, err := readBody(r)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "unreadable body")
		return
	}
	hash := bodyHash(raw)
	if !m.idemBegin(w, r, "heartbeat/"+sysID, hash) {
		return
	}
	obj, status := jsonObject(raw)
	if status != 0 || !validHeartbeat(obj) {
		if status == 0 {
			status = http.StatusUnprocessableEntity
		}
		rejectBody(w, status)
		return
	}
	m.storeJSON(w, r, "heartbeat/"+sysID, hash, http.StatusAccepted,
		map[string]any{"id": sysID, "state": "accepted"})
}

func (m *mockState) hClaim(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	sysID := params["sysId"]
	if sub != sysID {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "jwt.sub must equal sysId")
		return
	}
	raw, err := readBody(r)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "unreadable body")
		return
	}
	hash := bodyHash(raw)
	obj, status := jsonObject(raw)
	if status != 0 {
		rejectBody(w, status)
		return
	}
	if !allowedKeys(obj, "attempt_id") {
		rejectBody(w, http.StatusUnprocessableEntity)
		return
	}
	attID, ok := reqString(obj, "attempt_id")
	if !ok || attID == "" {
		rejectBody(w, http.StatusUnprocessableEntity)
		return
	}
	a, found := m.getAttempt(attID)
	if !found {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown attempt")
		return
	}
	if a.sysID != sysID {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "attempt is bound to another system")
		return
	}
	if !m.requireOnline(w, sysID) {
		return
	}
	if !m.idemBegin(w, r, "claim/"+sysID, hash) {
		return
	}
	m.mu.Lock()
	nowMs := m.now().UnixMilli()
	claimable := a.state == "offered" ||
		((a.state == "claimed" || a.state == "running") && a.leaseExpiry <= nowMs)
	if !claimable {
		m.mu.Unlock()
		writeProblem(w, http.StatusConflict, CodeStateConflict, "conflict", "attempt not claimable")
		return
	}
	a.fence++
	a.state = "claimed"
	a.leaseExpiry = nowMs + 45000
	a.revision++
	payload := m.attemptJSON(a)
	m.mu.Unlock()
	rawOut, _ := json.Marshal(payload)
	m.idemStore("claim/"+sysID, r.Header.Get("Idempotency-Key"), hash, http.StatusOK, rawOut)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(rawOut)
}

// attemptOp mutates an attempt under lock and returns the response status
// plus a lazy payload builder invoked after the revision bump, so Attempt
// payloads always carry the post-transition revision.
type attemptOp func(a *mockAttempt, obj map[string]any) (int, func() any)

// attemptMutation is the shared pipeline for /v1/node/attempts/{attId}/*:
// attempt lookup, subject binding, optional online gate, idempotency,
// fencing, body validation, mutable-state check, then the operation.
func (m *mockState) attemptMutation(w http.ResponseWriter, r *http.Request, params map[string]string, sub, scope string, onlineGate bool, valid func(map[string]any) bool, op attemptOp) {
	attID := params["attId"]
	a, found := m.getAttempt(attID)
	if !found {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown attempt")
		return
	}
	if a.sysID != sub {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "jwt.sub must equal the attempt's system")
		return
	}
	if onlineGate && !m.requireOnline(w, a.sysID) {
		return
	}
	raw, err := readBody(r)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "unreadable body")
		return
	}
	hash := bodyHash(raw)
	if !m.idemBegin(w, r, scope+"/"+attID, hash) {
		return
	}
	m.mu.Lock()
	fence := a.fence
	m.mu.Unlock()
	if !m.fenceToken(w, r, fence) {
		return
	}
	obj, ok := parseAttemptBody(w, raw, valid)
	if !ok {
		return
	}
	m.mu.Lock()
	status, payload := m.runAttemptOp(w, a, obj, op)
	m.mu.Unlock()
	if status == 0 {
		return // response already written
	}
	rawOut, err := json.Marshal(payload)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "ERR_INTERNAL", "internal error", "marshal failed")
		return
	}
	m.idemStore(scope+"/"+attID, r.Header.Get("Idempotency-Key"), hash, status, rawOut)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(rawOut)
}

func parseAttemptBody(w http.ResponseWriter, raw []byte, valid func(map[string]any) bool) (map[string]any, bool) {
	var obj map[string]any
	if len(strings.TrimSpace(string(raw))) > 0 && string(raw) != "null" {
		var status int
		obj, status = jsonObject(raw)
		if status != 0 || (valid != nil && !valid(obj)) {
			rejectBody(w, statusOr(status, http.StatusUnprocessableEntity))
			return nil, false
		}
	} else if valid != nil {
		rejectBody(w, http.StatusUnprocessableEntity)
		return nil, false
	}
	return obj, true
}

// runAttemptOp applies mutable-state guards then the operation. Caller holds mu.
func (m *mockState) runAttemptOp(w http.ResponseWriter, a *mockAttempt, obj map[string]any, op attemptOp) (int, any) {
	if a.state != "claimed" && a.state != "running" {
		writeProblem(w, http.StatusConflict, CodeStateConflict, "conflict", "attempt is not in a mutable state")
		return 0, nil
	}
	if a.leaseExpiry <= m.now().UnixMilli() {
		writeProblem(w, http.StatusConflict, CodeLeaseExpired, "conflict", "attempt lease expired")
		return 0, nil
	}
	status, build := op(a, obj)
	if status >= 200 && status < 300 {
		a.revision++
	}
	var payload any
	if build != nil {
		payload = build()
	}
	return status, payload
}

func (m *mockState) hRenew(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	m.attemptMutation(w, r, params, sub, "renew", true, nil, func(a *mockAttempt, _ map[string]any) (int, func() any) {
		if a.state == "claimed" {
			a.state = "running"
		}
		a.leaseExpiry = m.now().UnixMilli() + 45000
		return http.StatusOK, func() any { return m.attemptJSON(a) }
	})
}

func (m *mockState) hCredentials(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	m.attemptMutation(w, r, params, sub, "credentials", false, nil, func(a *mockAttempt, _ map[string]any) (int, func() any) {
		return http.StatusOK, func() any {
			return map[string]any{
				"secret_ref": "sref_" + tail26(uint64(a.fence)),
				"expires_at": MockEpoch.Add(10 * time.Minute).Format(time.RFC3339),
			}
		}
	})
}

func (m *mockState) hPresign(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	m.attemptMutation(w, r, params, sub, "presign", false, validPresign, func(a *mockAttempt, obj map[string]any) (int, func() any) {
		path, _ := reqString(obj, "artifact_path")
		return http.StatusOK, func() any {
			return map[string]any{
				"url":        "https://artifacts.conformance.invalid/" + path + "?sig=mock",
				"expires_at": MockEpoch.Add(15 * time.Minute).Format(time.RFC3339),
			}
		}
	})
}

func (m *mockState) hLogs(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	m.attemptMutation(w, r, params, sub, "logs", false, validLogs, func(a *mockAttempt, _ map[string]any) (int, func() any) {
		return http.StatusAccepted, func() any {
			return map[string]any{"id": a.id, "state": "accepted"}
		}
	})
}

func (m *mockState) hComplete(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	m.attemptMutation(w, r, params, sub, "complete", false, validCompletion, func(a *mockAttempt, obj map[string]any) (int, func() any) {
		code, _ := reqInt(obj, "exit_code")
		measured, ok := reqInt(obj, "measured_usage")
		if !ok {
			measured = 100 // The reference attempt's estimated units.
		}
		a.measuredUsage = &measured
		if raw, present := obj["measured_duration_ms"]; present {
			duration, _ := reqInt(map[string]any{"measured_duration_ms": raw}, "measured_duration_ms")
			a.measuredDurationMS = &duration
		}
		if raw, present := obj["log_complete"]; present {
			logComplete, _ := reqBool(map[string]any{"log_complete": raw}, "log_complete")
			a.logComplete = &logComplete
		}
		if code == 0 {
			a.state = "succeeded"
		} else {
			a.state = "failed"
		}
		return http.StatusOK, func() any { return m.attemptJSON(a) }
	})
}

func statusOr(status, fallback int) int {
	if status == 0 {
		return fallback
	}
	return status
}

// hChannel upgrades to the node WebSocket channel and exchanges NodeFrame
// messages: the server emits a heartbeat frame, then acks each valid client
// frame with a monotonically increasing sequence.
func (m *mockState) hChannel(w http.ResponseWriter, r *http.Request, params map[string]string, sub string) {
	sysID := params["sysId"]
	if sub != sysID {
		writeProblem(w, http.StatusForbidden, CodeSubjectMismatch, "forbidden", "jwt.sub must equal sysId")
		return
	}
	if _, ok := m.sysStatus(sysID); !ok {
		writeProblem(w, http.StatusNotFound, CodeNotFound, "not found", "unknown system")
		return
	}
	if !validWebSocketUpgrade(r.Header) {
		writeProblem(w, http.StatusBadRequest, CodeBadRequest, "bad request", "not a valid WebSocket upgrade")
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx := r.Context()
	seq := 0
	send := func(typ string, payload map[string]any) bool {
		raw, err := json.Marshal(map[string]any{"type": typ, "sequence": seq, "payload": payload})
		if err != nil {
			return false
		}
		if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
			return false
		}
		seq++
		return true
	}
	if !send("heartbeat", map[string]any{"node": sysID}) {
		return
	}
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var frame struct {
			Type     string         `json:"type"`
			Sequence int            `json:"sequence"`
			Payload  map[string]any `json:"payload"`
		}
		if err := json.Unmarshal(data, &frame); err != nil || frame.Payload == nil || frame.Sequence < 0 || !validFrameType(frame.Type) {
			_ = conn.Close(websocket.StatusPolicyViolation, "invalid NodeFrame")
			return
		}
		if !send("ack", map[string]any{"received_sequence": frame.Sequence}) {
			return
		}
	}
}

func validWebSocketUpgrade(headers http.Header) bool {
	return headers.Get("Upgrade") == "websocket" &&
		headers.Get("Sec-WebSocket-Key") != "" &&
		headers.Get("Sec-WebSocket-Version") == "13"
}

func validFrameType(t string) bool {
	switch t {
	case "heartbeat", "offer", "ack", "log", "completion":
		return true
	}
	return false
}
