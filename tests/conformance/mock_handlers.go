package conformance

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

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
	problem.WriteJSON(w, http.StatusOK, resp)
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
				"secret_ref": "sref_" + tail26(uint64(a.fence)), //nolint:gosec // non-negative fence token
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
