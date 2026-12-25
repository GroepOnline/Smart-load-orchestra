package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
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
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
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
	rec = doJSON(t, h, "POST", "/v1/node/attempts/"+attemptID+"/complete", map[string]any{"exit_code": 0, "completion_id": attemptID + ":completion", "outcome_class": "missing_evidence"}, map[string]string{"Idempotency-Key": "http-complete", "X-Fence-Token": fence})
	if rec.Code != 200 {
		t.Fatalf("complete status=%d body=%s", rec.Code, rec.Body.String())
	}
	var done Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &done); err != nil {
		t.Fatal(err)
	}
	if done.State != domain.AttemptFailed || done.OutcomeClass == nil || *done.OutcomeClass != domain.OutcomeClassMissingEvidence {
		t.Fatalf("complete response=%#v", done)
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
		{"POST", "/v1/node/attempts/att_x/credentials"},
		{"POST", "/v1/node/attempts/att_x/artifacts/presign"},
	} {
		rec = doJSON(t, h, tc.method, tc.path, map[string]any{}, map[string]string{"Idempotency-Key": "x", "X-Fence-Token": "1"})
		if rec.Code != 501 {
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
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/complete", map[string]any{"exit_code": 0, "measured_usage": 1 << 53}, map[string]string{"Idempotency-Key": "complete-large", "X-Fence-Token": "1"})
	if rec.Code != 422 {
		t.Fatalf("too-large measured usage status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/complete", map[string]any{"exit_code": 0, "measured_duration_ms": -1}, map[string]string{"Idempotency-Key": "complete-negative-duration", "X-Fence-Token": "1"})
	if rec.Code != 422 {
		t.Fatalf("negative measured duration status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, "POST", "/v1/node/attempts/att_x/complete", map[string]any{"exit_code": 0, "measured_duration_ms": 1 << 53}, map[string]string{"Idempotency-Key": "complete-large-duration", "X-Fence-Token": "1"})
	if rec.Code != 422 {
		t.Fatalf("too-large measured duration status=%d body=%s", rec.Code, rec.Body.String())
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
	problem.WriteJSON(rec, 200, map[string]string{"ok": "true"})
	if rec.Code != 200 || rec.Body.Len() == 0 {
		t.Fatalf("WriteJSON %d", rec.Code)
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

func TestNodeTicketAndChannelDiscoversOfferedAttempt(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	attID := env.id(t, domain.KindAttempt)
	att := domain.Attempt{
		Envelope: domain.Envelope{ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:    env.id(t, domain.KindJob), SystemID: sysID,
		State: domain.AttemptOffered, HandoffMode: domain.HandoffJITEphemeral, IsolationClass: "moby-rootless", EstimatedUnits: 1,
	}
	raw, err := json.Marshal(att)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindAttempt, raw); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attID, att.JobID)

	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": "ticket-1"})
	if rec.Code != 200 {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	if ticket.Ticket == "" {
		t.Fatal("empty ticket")
	}
	replay := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": "ticket-1"})
	if replay.Code != 200 || replay.Body.String() != rec.Body.String() {
		t.Fatalf("replay status=%d body=%s", replay.Code, replay.Body.String())
	}

	server := httptest.NewServer(h)
	defer server.Close()
	wsURL := "ws" + server.URL[len("http"):] + "/v1/node/" + sysID + "/channel"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket.Ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "test complete") }()
	typ, frameRaw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if typ != websocket.MessageText || !bytes.Contains(frameRaw, []byte(attID)) || !bytes.Contains(frameRaw, []byte(`"type":"offer"`)) {
		t.Fatalf("frame type=%v body=%s", typ, frameRaw)
	}

	// Tickets are one-time: a second channel opening with the same ticket is forbidden.
	conn2, res, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket.Ticket}})
	if err == nil {
		_ = conn2.Close(websocket.StatusNormalClosure, "unexpected")
		t.Fatal("second ticket use succeeded")
	}
	if res != nil && res.StatusCode != 403 {
		t.Fatalf("second ticket status=%d", res.StatusCode)
	}
}

func TestHandlerConstructorValidation(t *testing.T) {
	if _, err := NewHandler(nil, nil); err == nil {
		t.Fatal("nil service accepted")
	}
	env := newNodeTestEnv(t)
	if _, err := NewHandler(env.svc, nil); err == nil {
		t.Fatal("nil authenticator accepted")
	}
}

func TestTransportHelperBranches(t *testing.T) {
	req := httptest.NewRequest("POST", "/", strings.NewReader(strings.Repeat("x", 1<<20+1)))
	if _, err := readBody(req, 1<<20); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("oversize %v", err)
	}
	var v map[string]any
	for _, raw := range []string{"", "{", `{} {}`} {
		if err := decodeRaw([]byte(raw), &v); !errors.Is(err, ErrUnprocessable) {
			t.Fatalf("decode %q %v", raw, err)
		}
	}
	if _, err := principalSubject(httptest.NewRequest("GET", "/", nil)); !errors.Is(err, ErrForbidden) {
		t.Fatalf("principal %v", err)
	}
	for input, want := range map[error]error{redisstore.ErrNoAttempt: ErrNotFound, redisstore.ErrFenceMismatch: ErrConflict, redisstore.ErrNotHolder: ErrForbidden, redisstore.ErrNoLease: ErrConflict} {
		if got := translateLeaseErr(input); !errors.Is(got, want) {
			t.Fatalf("%v -> %v", input, got)
		}
	}
}

func TestDecodeAndProblemBranches(t *testing.T) {
	if _, err := NewHandler(nil, nil); err == nil {
		t.Fatal("nil service accepted")
	}
	env := newNodeTestEnv(t)
	if _, err := NewHandler(env.svc, nil); err == nil {
		t.Fatal("nil authenticator accepted")
	}
	var out map[string]string
	if err := decodeRaw(nil, &out); err == nil {
		t.Fatal("empty body accepted")
	}
	if err := decodeRaw([]byte(`{"x":1} trailing`), &out); err == nil {
		t.Fatal("trailing body accepted")
	}
	if err := requireSubject(httptest.NewRequest("POST", "/", nil), "sys_x"); err == nil {
		t.Fatal("missing principal accepted")
	}
	if err := translateLeaseErr(redisstore.ErrNoAttempt); !errors.Is(err, ErrNotFound) {
		t.Fatalf("translate no attempt %v", err)
	}
	if err := translateLeaseErr(redisstore.ErrNotHolder); !errors.Is(err, ErrForbidden) {
		t.Fatalf("translate not holder %v", err)
	}
}

func TestWriteProblemMappings(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{ErrBadRequest, 400, "ERR_BAD_REQUEST"}, {ErrUnprocessable, 422, "ERR_UNPROCESSABLE"}, {ErrForbidden, 403, "ERR_SUBJECT_MISMATCH"}, {ErrNotFound, 404, "ERR_NOT_FOUND"}, {ErrConflict, 409, "ERR_STATE_CONFLICT"}, {errors.Join(ErrConflict, errors.New("ERR_FENCE_MISMATCH")), 409, "ERR_FENCE_MISMATCH"}, {ErrNotImplemented, 501, "ERR_NOT_IMPLEMENTED"}, {redisstore.ErrIdempotencyInflight, 409, "ERR_IDEMPOTENCY_CONFLICT"}, {redisstore.ErrIdempotencyMismatch, 422, "ERR_IDEMPOTENCY_MISMATCH"}, {errors.New("x"), 500, "ERR_INTERNAL"},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		writeProblem(rec, tc.err)
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.code) {
			t.Fatalf("%v status=%d body=%s", tc.err, rec.Code, rec.Body.String())
		}
	}
	rec := httptest.NewRecorder()
	writeProblem(rec, errors.New("redis internal detail"))
	if strings.Contains(rec.Body.String(), "redis internal detail") {
		t.Fatalf("internal error detail leaked: %s", rec.Body.String())
	}
}

func TestNodeWebSocketClosesUnresponsivePeerOnPingTimeout(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": "ws-ping-timeout"})
	if rec.Code != http.StatusOK {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var issued struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &issued); err != nil {
		t.Fatal(err)
	}

	channelPath := "/v1/node/" + sysID + "/channel"
	done := make(chan struct{}, 1)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if r.URL.Path == channelPath {
				select {
				case done <- struct{}{}:
				default:
				}
			}
		}()
		h.ServeHTTP(w, r)
	})
	server := httptest.NewServer(wrapped)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + channelPath
	// Dial without reading so the peer never answers server Ping frames.
	conn, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + issued.Ticket}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("OpenNodeChannel did not stop promptly on unresponsive peer")
	}
}

func TestNodeWebSocketWriteTimeoutAndIOTimeoutBounds(t *testing.T) {
	if got := nodeWSIOTimeout(20 * time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("nodeWSIOTimeout(20ms) = %v, want 100ms", got)
	}
	if got := nodeWSIOTimeout(math.MaxInt64); got != math.MaxInt64 {
		t.Fatalf("nodeWSIOTimeout(MaxInt64) = %v, want MaxInt64", got)
	}
	if over := time.Duration(math.MaxInt64/5 + 1); nodeWSIOTimeout(over) != over {
		t.Fatalf("nodeWSIOTimeout(%v) overflowed: got %v", over, nodeWSIOTimeout(over))
	}

	errCh := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			errCh <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		frame := nodeFrame{
			Type:     "offer",
			Sequence: 0,
			Payload:  map[string]any{"pad": strings.Repeat("x", 64*1024)},
		}
		raw, err := json.Marshal(frame)
		if err != nil {
			errCh <- err
			return
		}
		for range 512 {
			if err := writeNodeFrame(r.Context(), conn, raw, 20*time.Millisecond); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	// Dial without reading so the TCP window fills and forces a write timeout.
	conn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("writeNodeFrame err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writeNodeFrame did not time out on stalled peer")
	}
}

func TestWriteOfferFramesPrunesStaleSentIDs(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	att1ID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, att1ID, env.id(t, domain.KindJob))
	att2ID := env.id(t, domain.KindAttempt)

	step1Done := make(chan error, 1)
	step2Ready := make(chan struct{})
	step2Done := make(chan error, 1)
	step3Ready := make(chan struct{})
	step3Done := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			step1Done <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()

		curPool := poolID
		var seq int64
		sent := make(map[string]int64)
		ioTimeout := 200 * time.Millisecond

		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step1Done <- err
			return
		}
		if len(sent) != 1 {
			step1Done <- errors.New("expected 1 sent entry after first offer")
			return
		}
		if _, ok := sent[att1ID]; !ok {
			step1Done <- errors.New("expected att1 in sent after first offer")
			return
		}
		step1Done <- nil

		<-step2Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step2Done <- err
			return
		}
		if _, ok := sent[att1ID]; ok {
			step2Done <- errors.New("expected claimed att1 to be pruned from sent")
			return
		}
		if _, ok := sent[att2ID]; !ok || len(sent) != 1 {
			step2Done <- errors.New("expected only att2 in sent after second offer")
			return
		}
		step2Done <- nil

		<-step3Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step3Done <- err
			return
		}
		if len(sent) != 0 {
			step3Done <- errors.New("expected sent to be empty when no attempts are offered")
			return
		}
		step3Done <- nil
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	_, frame1, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame1: %v", err)
	}
	if !bytes.Contains(frame1, []byte(att1ID)) {
		t.Fatalf("frame1 = %s, want %s", frame1, att1ID)
	}
	if err := <-step1Done; err != nil {
		t.Fatalf("step1: %v", err)
	}

	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-prune-1", []byte(`{"attempt_id":"`+att1ID+`"}`), att1ID); err != nil {
		t.Fatalf("claim att1: %v", err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, att2ID, env.id(t, domain.KindJob))
	close(step2Ready)

	_, frame2, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame2: %v", err)
	}
	if !bytes.Contains(frame2, []byte(att2ID)) {
		t.Fatalf("frame2 = %s, want %s", frame2, att2ID)
	}
	if err := <-step2Done; err != nil {
		t.Fatalf("step2: %v", err)
	}

	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-prune-2", []byte(`{"attempt_id":"`+att2ID+`"}`), att2ID); err != nil {
		t.Fatalf("claim att2: %v", err)
	}
	close(step3Ready)

	if err := <-step3Done; err != nil {
		t.Fatalf("step3: %v", err)
	}
}

func TestWriteOfferFramesRetainsSentIDsAcrossPageShift(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.ChannelPageLimit = 1
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	offerWithTTL := func(attemptID string, ttl time.Duration) {
		t.Helper()
		_, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: env.id(t, domain.KindJob),
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: ttl,
		}, redisstore.Pin{})
		if err != nil {
			t.Fatalf("offer %s: %v", attemptID, err)
		}
	}

	attA := env.id(t, domain.KindAttempt)
	attB := env.id(t, domain.KindAttempt)
	offerWithTTL(attA, 60*time.Second)

	step1Done := make(chan error, 1)
	step2Ready := make(chan struct{})
	step2Done := make(chan error, 1)
	step3Ready := make(chan struct{})
	step3Done := make(chan error, 1)
	step4Ready := make(chan struct{})
	step4Done := make(chan error, 1)
	step5Ready := make(chan struct{})
	step5Done := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			step1Done <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()

		curPool := poolID
		var seq int64
		sent := make(map[string]int64)
		ioTimeout := 200 * time.Millisecond

		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step1Done <- err
			return
		}
		if seq != 1 {
			step1Done <- errors.New("expected seq=1 after sending attA")
			return
		}
		step1Done <- nil

		<-step2Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step2Done <- err
			return
		}
		if seq != 2 {
			step2Done <- errors.New("expected seq=2 after sending attB")
			return
		}
		if _, ok := sent[attA]; !ok {
			step2Done <- errors.New("expected attA to remain in sent while pushed past page limit")
			return
		}
		if _, ok := sent[attB]; !ok {
			step2Done <- errors.New("expected attB in sent")
			return
		}
		step2Done <- nil

		<-step3Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step3Done <- err
			return
		}
		if seq != 2 {
			step3Done <- errors.New("expected attA not to be re-sent when returning to page")
			return
		}
		if _, ok := sent[attA]; !ok {
			step3Done <- errors.New("expected attA still in sent")
			return
		}
		step3Done <- nil

		<-step4Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step4Done <- err
			return
		}
		if seq != 2 {
			step4Done <- errors.New("expected no duplicate frame after clock advance")
			return
		}
		if _, ok := sent[attB]; ok {
			step4Done <- errors.New("expected expired attB to be pruned even when page is full")
			return
		}
		if _, ok := sent[attA]; !ok {
			step4Done <- errors.New("expected unexpired attA to remain in sent")
			return
		}
		step4Done <- nil

		<-step5Ready
		if err := writeOfferFrames(r.Context(), conn, env.svc, sysID, &curPool, &seq, sent, ioTimeout); err != nil {
			step5Done <- err
			return
		}
		if len(sent) != 0 {
			step5Done <- errors.New("expected sent to be cleared once no offers remain")
			return
		}
		step5Done <- nil
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	_, frame1, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame1: %v", err)
	}
	if !bytes.Contains(frame1, []byte(attA)) {
		t.Fatalf("frame1 = %s, want %s", frame1, attA)
	}
	if err := <-step1Done; err != nil {
		t.Fatalf("step1: %v", err)
	}

	// Offer attB with an earlier deadline so it sorts ahead of attA and pushes attA past the 1-item page.
	offerWithTTL(attB, 30*time.Second)
	close(step2Ready)

	_, frame2, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame2: %v", err)
	}
	if !bytes.Contains(frame2, []byte(attB)) {
		t.Fatalf("frame2 = %s, want %s", frame2, attB)
	}
	if err := <-step2Done; err != nil {
		t.Fatalf("step2: %v", err)
	}

	// Claim attB so attA returns to the 1-item page; attA must not be re-delivered.
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-page-shift-b", []byte(`{"attempt_id":"`+attB+`"}`), attB); err != nil {
		t.Fatalf("claim attB: %v", err)
	}
	close(step3Ready)
	if err := <-step3Done; err != nil {
		t.Fatalf("step3: %v", err)
	}

	// Advance past attB's original offer deadline while attA still fills the 1-item page.
	env.clock.Advance(31 * time.Second)
	close(step4Ready)
	if err := <-step4Done; err != nil {
		t.Fatalf("step4: %v", err)
	}

	// Claim attA so the offer set becomes empty and sent is cleared.
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-page-shift-a", []byte(`{"attempt_id":"`+attA+`"}`), attA); err != nil {
		t.Fatalf("claim attA: %v", err)
	}
	close(step5Ready)
	if err := <-step5Done; err != nil {
		t.Fatalf("step5: %v", err)
	}
}
