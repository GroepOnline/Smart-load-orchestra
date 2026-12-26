package conformance

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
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
