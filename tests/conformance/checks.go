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

// Run executes every Plane-2 conformance check as a subtest. The order is
// fixed: list-fixture consumers rely on sequential execution.
func (s *Suite) Run(t *testing.T) {
	t.Helper()
	checks := []struct {
		name string
		fn   func(*testing.T)
	}{
		{"UserAgent", s.checkUserAgent},
		{"Authentication", s.checkAuthentication},
		{"SubjectBinding", s.checkSubjectBinding},
		{"SystemStatusGate", s.checkSystemStatusGate},
		{"Fencing", s.checkFencing},
		{"Idempotency", s.checkIdempotency},
		{"EnrollFlow", s.checkEnrollFlow},
		{"ClaimFlow", s.checkClaimFlow},
		{"AttemptMutations", s.checkAttemptMutations},
		{"Channel", s.checkChannel},
		{"NotFound", s.checkNotFound},
		{"Validation", s.checkValidation},
		{"ProblemShape", s.checkProblemShape},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) { c.fn(t) })
	}
}

func (s *Suite) heartbeatPath(t *testing.T) string {
	t.Helper()
	return "/v1/node/" + s.fixture(t, "sys.online") + "/heartbeat"
}

func heartbeatBody() map[string]any {
	return map[string]any{
		"capacity":        map[string]any{"cpu_millis": 1000, "memory_bytes": 1073741824},
		"available_slots": 1,
	}
}

// checkUserAgent enforces chefgroep-exec-<component>/<version> on every
// Plane-2 request, including malformed and missing values (AGENTS.md §4).
func (s *Suite) checkUserAgent(t *testing.T) {
	path := s.heartbeatPath(t)
	cases := []struct {
		name   string
		ua     string // "" = conforming default
		omitUA bool
		want   int
	}{
		{"missing", "", true, http.StatusForbidden},
		{"go-http-default", "Go-http-client/1.1", false, http.StatusForbidden},
		{"curl", "curl/8.5.0", false, http.StatusForbidden},
		{"missing-version", "chefgroep-exec-runner", false, http.StatusForbidden},
		{"missing-component", "chefgroep-exec-/1.0.0", false, http.StatusForbidden},
		{"empty-version", "chefgroep-exec-runner/", false, http.StatusForbidden},
		{"space-in-token", "chefgroep-exec-runner/1.0 extra", false, http.StatusForbidden},
		{"leading-dot", "chefgroep-exec-.runner/1.0", false, http.StatusForbidden},
		{"valid-runner", "chefgroep-exec-runner/1.2.3", false, http.StatusAccepted},
		{"valid-conformance", userAgent, false, http.StatusAccepted},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := reqOpts{tokenKind: TokenValid, idem: "AUTO", body: heartbeatBody()}
			if c.omitUA {
				o.ua = "OMIT"
			} else if c.ua != "" {
				o.ua = c.ua
			}
			r := s.do(t, http.MethodPost, path, o)
			if c.want >= 400 {
				expectProblem(t, r, c.want)
			} else {
				expectStatus(t, r, c.want)
			}
		})
	}
}

// checkAuthentication verifies every bearer-token failure mode returns 401
// problem+json: absent, malformed, bad signature, alg=none, expired,
// oversized TTL, wrong audience, missing sub.
func (s *Suite) checkAuthentication(t *testing.T) {
	path := s.heartbeatPath(t)
	validTok := s.token(t, TokenValid, s.fixture(t, "sys.online"))
	cases := []struct {
		name string
		opts reqOpts
	}{
		{"no-authorization", reqOpts{noAuth: true}},
		{"empty-bearer", reqOpts{headers: map[string]string{"Authorization": "Bearer "}}},
		{"basic-auth", reqOpts{headers: map[string]string{"Authorization": "Basic dXNlcjpwYXNz"}}},
		{"malformed-jwt", reqOpts{headers: map[string]string{"Authorization": "Bearer aaa.bbb.ccc"}}},
		{"none-alg", reqOpts{headers: map[string]string{"Authorization": "Bearer " + noneAlgToken()}}},
		{"bad-signature", reqOpts{tokenKind: TokenBadSignature}},
		{"expired", reqOpts{tokenKind: TokenExpired}},
		{"oversized-ttl", reqOpts{tokenKind: TokenOversizedTTL}},
		{"wrong-audience", reqOpts{tokenKind: TokenWrongAudience}},
		{"missing-subject", reqOpts{tokenKind: TokenMissingSubject}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := c.opts
			o.idem = "AUTO"
			o.body = heartbeatBody()
			r := s.do(t, http.MethodPost, path, o)
			expectProblem(t, r, http.StatusUnauthorized)
		})
	}
	t.Run("valid-token-succeeds", func(t *testing.T) {
		r := s.do(t, http.MethodPost, path, reqOpts{
			token: validTok, idem: "AUTO", body: heartbeatBody(),
		})
		expectStatus(t, r, http.StatusAccepted)
	})
}

// checkSubjectBinding verifies jwt.sub == path.sysId (and the system bound
// to attId/regId) with 403 on every mismatch.
func (s *Suite) checkSubjectBinding(t *testing.T) {
	online := s.fixture(t, "sys.online")
	foreignSys := SysOther // exists but differs from the token subject
	t.Run("heartbeat-foreign-sysid", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/"+foreignSys+"/heartbeat", reqOpts{
			tokenKind: TokenValid, sysID: online, idem: "AUTO", body: heartbeatBody(),
		})
		expectProblem(t, r, http.StatusForbidden)
	})
	t.Run("ws-ticket-foreign-sysid", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/"+foreignSys+"/ws-ticket", reqOpts{
			tokenKind: TokenValid, sysID: online, idem: "AUTO", body: map[string]any{},
		})
		expectProblem(t, r, http.StatusForbidden)
	})
	t.Run("channel-foreign-sysid", func(t *testing.T) {
		r := s.wsProbe(t, foreignSys, reqOpts{tokenKind: TokenValid, sysID: online})
		expectProblem(t, r, http.StatusForbidden)
	})
	t.Run("enroll-status-wrong-subject", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/enroll/"+s.fixture(t, "reg.bound")+"/status", reqOpts{
			tokenKind: TokenWrongSubject,
		})
		expectProblem(t, r, http.StatusForbidden)
	})
	t.Run("attempt-foreign-system", func(t *testing.T) {
		att := s.fixture(t, "attempt.foreign")
		fence := s.fixture(t, "attempt.foreign.fence")
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+"/lease/renew", reqOpts{
			tokenKind: TokenValid, sysID: online, idem: "AUTO", fence: fence, body: map[string]any{},
		})
		expectProblem(t, r, http.StatusForbidden)
	})
}

// checkSystemStatusGate proves claim and renew only succeed when
// System.status == "online"; "draining", "offline", "paused" and the
// non-canonical "active" all reject with 403.
func (s *Suite) checkSystemStatusGate(t *testing.T) {
	online := s.fixture(t, "sys.online")
	t.Run("claim-non-online", func(t *testing.T) {
		for _, entry := range s.fixtureList(t, "attempt.claim.reject") {
			parts := strings.SplitN(entry, "/", 2)
			if len(parts) != 2 {
				t.Fatalf("claim.reject entry %q; want sysId/attemptId", entry)
			}
			sysID, attID := parts[0], parts[1]
			r := s.do(t, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", reqOpts{
				tokenKind: TokenValid, sysID: sysID, idem: "AUTO",
				body: map[string]any{"attempt_id": attID},
			})
			expectProblem(t, r, http.StatusForbidden)
		}
	})
	t.Run("renew-non-online", func(t *testing.T) {
		for _, entry := range s.fixtureList(t, "attempt.renew.reject") {
			parts := strings.SplitN(entry, ":", 2)
			if len(parts) != 2 {
				t.Fatalf("renew.reject entry %q; want sysId/attId:fence — got %q", entry, entry)
			}
			sysAtt := strings.SplitN(parts[0], "/", 2)
			if len(sysAtt) != 2 {
				t.Fatalf("renew.reject entry %q; want sysId/attId:fence", entry)
			}
			sysID, attID, fence := sysAtt[0], sysAtt[1], parts[1]
			r := s.do(t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", reqOpts{
				tokenKind: TokenValid, sysID: sysID, idem: "AUTO", fence: fence, body: map[string]any{},
			})
			expectProblem(t, r, http.StatusForbidden)
		}
	})
	_ = online
}

// checkFencing verifies every attempt mutation collapses missing, malformed,
// non-positive and mismatched fence tokens to 409 ERR_FENCE_MISMATCH.
func (s *Suite) checkFencing(t *testing.T) {
	att := s.fixture(t, "attempt.running")
	fence := s.fixture(t, "attempt.running.fence")
	fenceNum, err := strconv.ParseInt(fence, 10, 64)
	if err != nil {
		t.Fatalf("running fence %q: %v", fence, err)
	}
	ops := []struct {
		name   string
		suffix string
		body   any
	}{
		{"renew", "/lease/renew", map[string]any{}},
		{"credentials", "/credentials", nil},
		{"presign", "/artifacts/presign", map[string]any{"artifact_path": "out.bin", "method": "PUT"}},
		{"logs", "/logs", map[string]any{"offset": 0, "messages": []string{"x"}}},
		{"complete", "/complete", map[string]any{"exit_code": 0, "completion_id": "cmp-1"}},
	}
	badFences := []struct {
		name  string
		value string
	}{
		{"missing", "OMIT"},
		{"non-numeric", "abc"},
		{"zero", "0"},
		{"negative", "-3"},
		{"stale-plus-one", strconv.FormatInt(fenceNum+1, 10)},
		{"stale-huge", strconv.FormatInt(fenceNum+1000000, 10)},
	}
	for _, op := range ops {
		for _, bf := range badFences {
			t.Run(op.name+"/"+bf.name, func(t *testing.T) {
				o := reqOpts{tokenKind: TokenValid, idem: "AUTO", fence: bf.value, body: op.body}
				r := s.do(t, http.MethodPost, "/v1/node/attempts/"+att+op.suffix, o)
				expectProblemCode(t, r, http.StatusConflict, CodeFenceMismatch)
			})
		}
	}
	t.Run("renew-reconciling-attempt", func(t *testing.T) {
		attR := s.fixture(t, "attempt.reconciling")
		fenceR := s.fixture(t, "attempt.reconciling.fence")
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+attR+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: fenceR, body: map[string]any{},
		})
		expectProblem(t, r, http.StatusConflict)
	})
	t.Run("renew-terminal-attempt", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/attempts/"+AttDone+"/lease/renew", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", fence: strconv.FormatInt(FenceDone, 10), body: map[string]any{},
		})
		expectProblem(t, r, http.StatusConflict)
	})
}

// checkIdempotency enforces the Idempotency-Key contract on mutations:
// required (400), exact replay returns the stored response, and key reuse
// with a different payload conflicts (409).
func (s *Suite) checkIdempotency(t *testing.T) {
	heartbeat := s.heartbeatPath(t)
	t.Run("heartbeat-replay", func(t *testing.T) {
		key := "fixed-hb-key"
		body := heartbeatBody()
		r1 := s.do(t, http.MethodPost, heartbeat, reqOpts{tokenKind: TokenValid, idem: key, body: body})
		expectStatus(t, r1, http.StatusAccepted)
		r2 := s.do(t, http.MethodPost, heartbeat, reqOpts{tokenKind: TokenValid, idem: key, body: body})
		expectStatus(t, r2, http.StatusAccepted)
		if string(r1.body) != string(r2.body) {
			t.Fatalf("idempotent replay returned different bodies:\n%s\n%s", r1.body, r2.body)
		}
	})
	t.Run("heartbeat-key-conflict", func(t *testing.T) {
		key := "conflict-hb-key"
		s.do(t, http.MethodPost, heartbeat, reqOpts{tokenKind: TokenValid, idem: key, body: heartbeatBody()})
		other := heartbeatBody()
		other["available_slots"] = 99
		r := s.do(t, http.MethodPost, heartbeat, reqOpts{tokenKind: TokenValid, idem: key, body: other})
		expectProblem(t, r, http.StatusConflict)
	})
	t.Run("heartbeat-missing-key", func(t *testing.T) {
		r := s.do(t, http.MethodPost, heartbeat, reqOpts{tokenKind: TokenValid, body: heartbeatBody()})
		expectProblem(t, r, http.StatusBadRequest)
	})
	t.Run("enroll-replay-same-registration", func(t *testing.T) {
		key := "fixed-enroll-key"
		body := map[string]any{
			"resources":    map[string]any{"cpu_millis": 2000, "memory_bytes": 2048},
			"capabilities": []string{"jit_ephemeral"},
		}
		r1 := s.do(t, http.MethodPost, "/v1/node/enroll", reqOpts{tokenKind: TokenValid, idem: key, body: body})
		expectStatus(t, r1, http.StatusAccepted)
		validateRegistration(t, r1.obj)
		r2 := s.do(t, http.MethodPost, "/v1/node/enroll", reqOpts{tokenKind: TokenValid, idem: key, body: body})
		expectStatus(t, r2, http.StatusAccepted)
		if r1.obj["id"] != r2.obj["id"] {
			t.Fatalf("enroll replay produced different registrations: %v vs %v", r1.obj["id"], r2.obj["id"])
		}
	})
	t.Run("ws-ticket-replay", func(t *testing.T) {
		key := "fixed-ticket-key"
		sysID := s.fixture(t, "sys.online")
		path := "/v1/node/" + sysID + "/ws-ticket"
		r1 := s.do(t, http.MethodPost, path, reqOpts{tokenKind: TokenValid, idem: key, body: map[string]any{}})
		expectStatus(t, r1, http.StatusOK)
		validateTicket(t, r1.obj)
		r2 := s.do(t, http.MethodPost, path, reqOpts{tokenKind: TokenValid, idem: key, body: map[string]any{}})
		expectStatus(t, r2, http.StatusOK)
		if r1.obj["ticket"] != r2.obj["ticket"] {
			t.Fatalf("ws-ticket replay returned different tickets: %v vs %v", r1.obj["ticket"], r2.obj["ticket"])
		}
	})
}

// checkEnrollFlow walks node onboarding: enroll → registration status →
// ws-ticket → heartbeat, validating every response schema.
func (s *Suite) checkEnrollFlow(t *testing.T) {
	t.Run("enroll-and-status", func(t *testing.T) {
		r := s.do(t, http.MethodPost, "/v1/node/enroll", reqOpts{
			tokenKind: TokenValid, idem: "AUTO",
			body: map[string]any{
				"resources":    map[string]any{"cpu_millis": 4000, "memory_bytes": 8589934592, "disk_bytes": 0},
				"capabilities": []string{"jit_ephemeral", "container"},
			},
		})
		expectStatus(t, r, http.StatusAccepted)
		validateRegistration(t, r.obj)
		regID, _ := reqString(r.obj, "id")
		if regID == "" {
			t.Fatal("enroll response missing id")
		}
		st := s.do(t, http.MethodGet, "/v1/node/enroll/"+regID+"/status", reqOpts{tokenKind: TokenValid})
		expectStatus(t, st, http.StatusOK)
		validateRegistration(t, st.obj)
		if st.obj["id"] != regID {
			t.Fatalf("status returned id %v; want %s", st.obj["id"], regID)
		}
	})
	t.Run("bound-registration-status", func(t *testing.T) {
		r := s.do(t, http.MethodGet, "/v1/node/enroll/"+s.fixture(t, "reg.bound")+"/status", reqOpts{tokenKind: TokenValid})
		expectStatus(t, r, http.StatusOK)
		validateRegistration(t, r.obj)
	})
	t.Run("ws-ticket", func(t *testing.T) {
		sysID := s.fixture(t, "sys.online")
		r := s.do(t, http.MethodPost, "/v1/node/"+sysID+"/ws-ticket", reqOpts{
			tokenKind: TokenValid, idem: "AUTO", body: map[string]any{},
		})
		expectStatus(t, r, http.StatusOK)
		validateTicket(t, r.obj)
	})
	t.Run("heartbeat", func(t *testing.T) {
		r := s.do(t, http.MethodPost, s.heartbeatPath(t), reqOpts{
			tokenKind: TokenValid, idem: "AUTO", body: heartbeatBody(),
		})
		expectStatus(t, r, http.StatusAccepted)
		id, _ := reqString(r.obj, "id")
		if id == "" {
			t.Fatal("Accepted.id missing")
		}
		state, _ := reqString(r.obj, "state")
		if state == "" {
			t.Fatal("Accepted.state missing")
		}
	})
}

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
		if err != nil {
			t.Fatalf("websocket dial: %v (status %d)", err, res.StatusCode)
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
