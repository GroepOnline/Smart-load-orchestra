package conformance

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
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

func writeProblem(w http.ResponseWriter, status int, code, title, detail string) {
	problem.Write(w, problem.Problem{
		Title:  title,
		Status: status,
		Detail: detail,
		Code:   code,
	})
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
