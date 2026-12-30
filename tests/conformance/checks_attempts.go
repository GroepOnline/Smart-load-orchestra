package conformance

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// checkClaimFlow exercises the offered→claimed→running→succeeded lifecycle
// including idempotent claim replay and revision monotonicity.
func (s *Suite) checkClaimFlow(t *testing.T) {
	online := s.fixture(t, "sys.online")
	att1 := s.consumeFixture(t, "attempt.offered")
	claimKey := "claim-key-" + att1[len(att1)-4:]
	body := map[string]any{"attempt_id": att1}
	r1 := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
		tokenKind: TokenValid, idem: claimKey, body: body,
	})
	expectStatus(t, r1, http.StatusOK)
	validateAttempt(t, r1.obj)
	if state, _ := reqString(r1.obj, "state"); state != "claimed" {
		t.Fatalf("claim state = %q; want claimed", state)
	}
	fence, _ := reqInt(r1.obj, "fence_token")
	rev1, _ := reqInt(r1.obj, "revision")
	if fence < 1 || rev1 < 1 {
		t.Fatalf("claim fence_token = %d revision = %d; want fence>=1 revision>=1", fence, rev1)
	}
	// exact replay returns the stored response
	r2 := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
		tokenKind: TokenValid, idem: claimKey, body: body,
	})
	expectStatus(t, r2, http.StatusOK)
	if string(r1.body) != string(r2.body) {
		t.Fatalf("claim replay returned different bodies:\n%s\n%s", r1.body, r2.body)
	}
	// a different key on the now-claimed attempt conflicts
	r3 := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
		tokenKind: TokenValid, idem: "AUTO", body: body,
	})
	expectProblem(t, r3, http.StatusConflict)
	// second offered attempt: claim → renew → complete
	att2 := s.consumeFixture(t, "attempt.offered")
	rc := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
		tokenKind: TokenValid, idem: "AUTO", body: map[string]any{"attempt_id": att2},
	})
	expectStatus(t, rc, http.StatusOK)
	validateAttempt(t, rc.obj)
	fence2, _ := reqInt(rc.obj, "fence_token")
	fenceStr := strconv.FormatInt(fence2, 10)
	revClaim2, _ := reqInt(rc.obj, "revision")
	rr := s.do(t, http.MethodPost, "/v1/node/attempts/"+att2+"/lease/renew", reqOpts{
		tokenKind: TokenValid, idem: "AUTO", fence: fenceStr, body: map[string]any{},
	})
	expectStatus(t, rr, http.StatusOK)
	validateAttempt(t, rr.obj)
	rev2, _ := reqInt(rr.obj, "revision")
	if rev2 <= revClaim2 {
		t.Fatalf("renew revision = %d; want > claim revision %d", rev2, revClaim2)
	}
	if state, _ := reqString(rr.obj, "state"); state != "running" {
		t.Fatalf("renew state = %q; want running", state)
	}
	rdone := s.do(t, http.MethodPost, "/v1/node/attempts/"+att2+"/complete", reqOpts{
		tokenKind: TokenValid, idem: "AUTO", fence: fenceStr,
		body: map[string]any{"exit_code": 0, "completion_id": "cmp-flow-1"},
	})
	expectStatus(t, rdone, http.StatusOK)
	validateAttempt(t, rdone.obj)
	if state, _ := reqString(rdone.obj, "state"); state != "succeeded" {
		t.Fatalf("complete state = %q; want succeeded", state)
	}
	// terminal attempt rejects further mutation
	rpost := s.do(t, http.MethodPost, "/v1/node/attempts/"+att2+"/lease/renew", reqOpts{
		tokenKind: TokenValid, idem: "AUTO", fence: fenceStr, body: map[string]any{},
	})
	expectProblem(t, rpost, http.StatusConflict)
}

// checkAttemptMutations covers credentials, presign, logs, complete on a
// running attempt, plus the zombie-fence takeover on an expired lease.
func (s *Suite) checkAttemptMutations(t *testing.T) {
	att := s.fixture(t, "attempt.running")
	fence := s.fixture(t, "attempt.running.fence")
	t.Run("credentials", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/credentials", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
		})
		expectStatus(t, r, http.StatusOK)
		if v, ok := reqString(r.obj, "secret_ref"); !ok || v == "" {
			t.Fatal("Credentials.secret_ref missing")
		}
		if ts, ok := reqString(r.obj, "expires_at"); !ok || !reRFC3339UTC.MatchString(ts) {
			t.Fatalf("Credentials.expires_at = %q; want RFC3339", ts)
		}
	})
	t.Run("presign-put", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/artifacts/presign", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
			body: map[string]any{"artifact_path": "out/artifact.tar", "method": "PUT"},
		})
		expectStatus(t, r, http.StatusOK)
		if u, ok := reqString(r.obj, "url"); !ok || u == "" {
			t.Fatal("Presign.url missing")
		}
	})
	t.Run("logs", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/logs", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
			body: map[string]any{"offset": 0, "messages": []string{"line-1", "line-2"}},
		})
		expectStatus(t, r, http.StatusAccepted)
	})
	t.Run("renew-running", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence, body: map[string]any{},
		})
		expectStatus(t, r, http.StatusOK)
		validateAttempt(t, r.obj)
	})
	t.Run("complete-and-terminal", func(t *testing.T) {
		key := "complete-key-" + att[len(att)-4:]
		body := map[string]any{"exit_code": 0, "completion_id": "cmp-term-1", "log_complete": true}
		r1 := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/complete", reqOpts{
			tokenKind: TokenValid, idem: key, fence: fence, body: body,
		})
		expectStatus(t, r1, http.StatusOK)
		validateAttempt(t, r1.obj)
		if state, _ := reqString(r1.obj, "state"); state != "succeeded" {
			t.Fatalf("complete state = %q; want succeeded", state)
		}
		// replay returns the stored response even though state is terminal
		r2 := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/complete", reqOpts{
			tokenKind: TokenValid, idem: key, fence: fence, body: body,
		})
		expectStatus(t, r2, http.StatusOK)
		if string(r1.body) != string(r2.body) {
			t.Fatalf("complete replay returned different bodies")
		}
		r3 := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/complete", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
			body: map[string]any{"exit_code": 0, "completion_id": "cmp-term-2"},
		})
		expectProblem(t, r3, http.StatusConflict)
	})
	t.Run("zombie-fence-takeover", func(t *testing.T) {
		attX := s.fixture(t, "attempt.expired")
		fenceX := s.fixture(t, "attempt.expired.fence")
		online := s.fixture(t, "sys.online")
		// old holder's renew hits the expired lease
		rOld := s.do(t, http.MethodPost, "/v1/node/attempts/"+attX+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fenceX, body: map[string]any{},
		})
		expectProblem(t, rOld, http.StatusConflict)
		// re-claim takes over with a strictly greater fence
		rc := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", body: map[string]any{"attempt_id": attX},
		})
		expectStatus(t, rc, http.StatusOK)
		validateAttempt(t, rc.obj)
		newFence, _ := reqInt(rc.obj, "fence_token")
		oldFence, _ := strconv.ParseInt(fenceX, 10, 64)
		if newFence <= oldFence {
			t.Fatalf("takeover fence = %d; want > %d", newFence, oldFence)
		}
		// the zombie's stale fence is now a hard 409 ERR_FENCE_MISMATCH
		rZombie := s.do(t, http.MethodPost, "/v1/node/attempts/"+attX+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fenceX, body: map[string]any{},
		})
		expectProblemCode(t, rZombie, http.StatusConflict, CodeFenceMismatch)
		// the new fence holder proceeds
		rNew := s.do(t, http.MethodPost, "/v1/node/attempts/"+attX+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: strconv.FormatInt(newFence, 10), body: map[string]any{},
		})
		expectStatus(t, rNew, http.StatusOK)
	})
}

// wsProbe issues a raw WebSocket upgrade GET and returns the HTTP response
// with its body parsed. It never completes a handshake.
func (s *Suite) wsProbe(t *testing.T, sysID string, o reqOpts) *resp {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		s.base+"/v1/node/"+sysID+"/channel", nil)
	if err != nil {
		t.Fatalf("build ws probe: %v", err)
	}
	req.Header.Set("User-Agent", userAgent)
	if !o.noAuth {
		subject := o.sysID
		if subject == "" {
			subject = s.fixture(t, "sys.online")
		}
		if o.tokenKind != "" {
			req.Header.Set("Authorization", "Bearer "+s.token(t, o.tokenKind, subject))
		} else if o.token != "" {
			req.Header.Set("Authorization", "Bearer "+o.token)
		}
	}
	for k, v := range o.headers {
		req.Header.Set(k, v)
	}
	res, err := s.hc.Do(req)
	if err != nil {
		t.Fatalf("ws probe: %v", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			t.Errorf("close body: %v", err)
		}
	}()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read ws probe body: %v", err)
	}
	out := &resp{status: res.StatusCode, header: res.Header, body: body}
	if ct := res.Header.Get("Content-Type"); strings.HasPrefix(ct, "application/json") || strings.HasPrefix(ct, "application/problem+json") {
		_ = json.Unmarshal(body, &out.obj)
	}
	return out
}

// checkChannel verifies the WebSocket upgrade and NodeFrame exchange.
func (s *Suite) checkChannel(t *testing.T) {
	online := s.fixture(t, "sys.online")
	t.Run("upgrade-and-frames", func(t *testing.T) {
		tok := s.token(t, TokenValid, online)
		url := s.base + "/v1/node/" + online + "/channel"
		header := http.Header{}
		header.Set("Authorization", "Bearer "+tok)
		header.Set("User-Agent", userAgent)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		conn, res, err := websocket.Dial(ctx, url, &websocket.DialOptions{
			HTTPClient: s.hc, HTTPHeader: header,
		})
		if res != nil && res.Body != nil {
			defer func() { _ = res.Body.Close() }()
		}
		if err != nil {
			status := 0
			if res != nil {
				status = res.StatusCode
			}
			t.Fatalf("websocket dial: %v (status %d)", err, status)
		}
		defer func() { _ = conn.CloseNow() }()
		if res.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("upgrade status = %d; want 101", res.StatusCode)
		}
		for _, h := range []string{"Upgrade", "Connection", "Sec-Websocket-Accept"} {
			if res.Header.Get(h) == "" {
				t.Fatalf("101 response missing header %q", h)
			}
		}
		readFrame := func() map[string]any {
			rctx, rcancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer rcancel()
			mt, data, err := conn.Read(rctx)
			if err != nil {
				t.Fatalf("read frame: %v", err)
			}
			if mt != websocket.MessageText {
				t.Fatalf("frame type = %v; want text", mt)
			}
			var obj map[string]any
			if err := json.Unmarshal(data, &obj); err != nil {
				t.Fatalf("frame is not JSON: %v", err)
			}
			validateNodeFrame(t, obj)
			return obj
		}
		first := readFrame()
		seq1, _ := reqInt(first, "sequence")
		sendCtx, scancel := context.WithTimeout(t.Context(), 5*time.Second)
		clientFrame, _ := json.Marshal(map[string]any{
			"type": "heartbeat", "sequence": seq1 + 1, "payload": map[string]any{"note": "conformance"},
		})
		if err := conn.Write(sendCtx, websocket.MessageText, clientFrame); err != nil {
			scancel()
			t.Fatalf("write frame: %v", err)
		}
		scancel()
		second := readFrame()
		seq2, _ := reqInt(second, "sequence")
		if seq2 <= seq1 {
			t.Fatalf("server sequence not monotonic: %d then %d", seq1, seq2)
		}
	})
	t.Run("negatives", func(t *testing.T) {
		cases := []struct {
			name  string
			sysID string
			opts  reqOpts
			want  int
		}{
			{"no-token", online, reqOpts{noAuth: true}, http.StatusUnauthorized},
			{"wrong-subject", online, reqOpts{tokenKind: TokenWrongSubject}, http.StatusForbidden},
			{"foreign-sysid", SysOther, reqOpts{tokenKind: TokenValid, sysID: online}, http.StatusForbidden},
			{"unknown-system", SysUnknown, reqOpts{tokenKind: TokenValid, sysID: SysUnknown}, http.StatusNotFound},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				r := s.wsProbe(t, c.sysID, c.opts)
				expectProblem(t, r, c.want)
			})
		}
	})
	t.Run("plain-get-not-upgrade", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/"+online+"/channel", reqOpts{tokenKind: TokenValid})
		expectProblem(t, r, http.StatusBadRequest)
	})
}

// checkNotFound verifies 404 problem+json for unknown resources and routes.
func (s *Suite) checkNotFound(t *testing.T) {
	online := s.fixture(t, "sys.online")
	t.Run("unknown-registration", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/enroll/"+RegUnknown+"/status", reqOpts{tokenKind: TokenValid})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("unknown-system-heartbeat", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/"+SysUnknown+"/heartbeat", reqOpts{
			tokenKind: TokenValid, sysID: SysUnknown, idem: "AUTO", body: heartbeatBody(),
		})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("unknown-attempt-renew", func(t *testing.T) {
		unknownAtt := "att_01ARZ3NDEKTSV4RRFFQ69G5FD1"
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+unknownAtt+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: "1", body: map[string]any{},
		})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("unknown-attempt-claim", func(t *testing.T) {
		unknownAtt := "att_01ARZ3NDEKTSV4RRFFQ69G5FD2"
		r := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", body: map[string]any{"attempt_id": unknownAtt},
		})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("unknown-route", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/definitely-not-a-route", reqOpts{tokenKind: TokenValid})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("outside-node-plane", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/control/jobs", reqOpts{tokenKind: TokenValid})
		expectProblem(t, r, http.StatusNotFound)
	})
	t.Run("method-not-allowed", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/enroll", reqOpts{tokenKind: TokenValid})
		expectProblem(t, r, http.StatusMethodNotAllowed)
	})
}

// checkValidation exercises 400 (malformed) vs 422 (schema violation).
func (s *Suite) checkValidation(t *testing.T) {
	path := s.heartbeatPath(t)
	cases := []struct {
		name string
		opts reqOpts
		want int
	}{
		{"malformed-json", reqOpts{tokenKind: TokenValid, idem: "AUTO", rawBody: []byte("{")}, http.StatusBadRequest},
		{"empty-object", reqOpts{tokenKind: TokenValid, idem: "AUTO", rawBody: []byte("{}")}, http.StatusUnprocessableEntity},
		{"missing-capacity", reqOpts{tokenKind: TokenValid, idem: "AUTO", body: map[string]any{"available_slots": 1}}, http.StatusUnprocessableEntity},
		{"cpu-below-min", reqOpts{tokenKind: TokenValid, idem: "AUTO", body: map[string]any{
			"capacity": map[string]any{"cpu_millis": 0, "memory_bytes": 1}, "available_slots": 1,
		}}, http.StatusUnprocessableEntity},
		{"negative-slots", reqOpts{tokenKind: TokenValid, idem: "AUTO", body: map[string]any{
			"capacity": map[string]any{"cpu_millis": 1, "memory_bytes": 1}, "available_slots": -1,
		}}, http.StatusUnprocessableEntity},
		{"additional-property", reqOpts{tokenKind: TokenValid, idem: "AUTO", body: map[string]any{
			"capacity": map[string]any{"cpu_millis": 1, "memory_bytes": 1}, "available_slots": 1, "bogus": true,
		}}, http.StatusUnprocessableEntity},
		{"non-object-body", reqOpts{tokenKind: TokenValid, idem: "AUTO", rawBody: []byte("[1,2]")}, http.StatusUnprocessableEntity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := s.do(t, http.MethodPost, path, c.opts)
			expectProblem(t, r, c.want)
		})
	}
	t.Run("claim-missing-attempt-id", func(t *testing.T) {
		online := s.fixture(t, "sys.online")
		r := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", body: map[string]any{},
		})
		expectProblem(t, r, http.StatusUnprocessableEntity)
	})
	t.Run("claim-extra-property", func(t *testing.T) {
		online := s.fixture(t, "sys.online")
		r := s.do(t, http.MethodPost, "/v1/node/"+online+"/leases/claim", reqOpts{
			tokenKind: TokenValid, idem: "AUTO",
			body: map[string]any{"attempt_id": AttOffer3, "extra": 1},
		})
		expectProblem(t, r, http.StatusUnprocessableEntity)
	})
	t.Run("presign-bad-method", func(t *testing.T) {
		att := s.fixture(t, "attempt.running")
		fence := s.fixture(t, "attempt.running.fence")
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/artifacts/presign", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
			body: map[string]any{"artifact_path": "x", "method": "DELETE"},
		})
		expectProblem(t, r, http.StatusUnprocessableEntity)
	})
	t.Run("enroll-missing-capabilities", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/enroll", reqOpts{
			tokenKind: TokenValid, idem: "AUTO",
			body: map[string]any{"resources": map[string]any{"cpu_millis": 1, "memory_bytes": 1}},
		})
		expectProblem(t, r, http.StatusUnprocessableEntity)
	})
	t.Run("logs-negative-offset", func(t *testing.T) {
		att := s.fixture(t, "attempt.running")
		fence := s.fixture(t, "attempt.running.fence")
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/logs", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fence,
			body: map[string]any{"offset": -1, "messages": []string{}},
		})
		expectProblem(t, r, http.StatusUnprocessableEntity)
	})
}

// checkProblemShape asserts the RFC 9457 problem+json contract on one
// representative of every status class the suite produces.
func (s *Suite) checkProblemShape(t *testing.T) {
	path := s.heartbeatPath(t)
	online := s.fixture(t, "sys.online")
	foreign := "/v1/node/" + SysOther + "/heartbeat"
	cases := []struct {
		name string
		path string
		opts reqOpts
		want int
	}{
		{"400-malformed", path, reqOpts{tokenKind: TokenValid, idem: "AUTO", rawBody: []byte("{")}, http.StatusBadRequest},
		{"400-missing-idem", path, reqOpts{tokenKind: TokenValid, body: heartbeatBody()}, http.StatusBadRequest},
		{"401-unauthorized", path, reqOpts{noAuth: true, idem: "AUTO", body: heartbeatBody()}, http.StatusUnauthorized},
		{"403-subject", foreign, reqOpts{tokenKind: TokenValid, sysID: online, idem: "AUTO", body: heartbeatBody()}, http.StatusForbidden},
		{"404-unknown", "/v1/node/" + SysUnknown + "/heartbeat", reqOpts{tokenKind: TokenValid, sysID: SysUnknown, idem: "AUTO", body: heartbeatBody()}, http.StatusNotFound},
		{"409-fence", "/v1/node/attempts/" + s.fixture(t, "attempt.running") + "/lease/renew",
			reqOpts{tokenKind: TokenValid, idem: "AUTO", fence: "999999", body: map[string]any{}}, http.StatusConflict},
		{"422-schema", path, reqOpts{tokenKind: TokenValid, idem: "AUTO", body: map[string]any{}}, http.StatusUnprocessableEntity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := s.do(t, http.MethodPost, c.path, c.opts)
			expectProblem(t, r, c.want)
		})
	}
}
