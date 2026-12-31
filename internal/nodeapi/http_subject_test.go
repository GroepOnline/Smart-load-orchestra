package nodeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func assertNodeLifecycleForSubject(t *testing.T, subject string, keyPrefix string) {
	t.Helper()
	env := newNodeTestEnv(t)
	env.svc.deps.Credentials = &stubCredentialBroker{}
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})

	resolvedSubject := strings.ReplaceAll(subject, "{sysId}", sysID)
	h := testHandler(t, env, resolvedSubject)

	hb := map[string]any{"available_slots": 2, "capacity": map[string]any{"cpu_millis": 4000, "memory_bytes": 4096}}
	rec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/heartbeat", hb, map[string]string{"Idempotency-Key": keyPrefix + "-hb"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("heartbeat(%q) status=%d body=%s, want 202", resolvedSubject, rec.Code, rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": keyPrefix + "-ws"})
	if rec.Code != http.StatusOK {
		t.Fatalf("ws-ticket(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil || ticket.Ticket == "" {
		t.Fatalf("ws-ticket decode err=%v body=%s", err, rec.Body.String())
	}

	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	// Verify the issued ticket opens the node WebSocket channel for canonical sysID.
	srv := httptest.NewServer(h)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel"
	wsCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(wsCtx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket.Ticket}})
	if err != nil {
		t.Fatalf("ws dial(%q): %v", resolvedSubject, err)
	}
	_ = conn.Close(websocket.StatusNormalClosure, "ok")

	rec = doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": keyPrefix + "-claim"})
	if rec.Code != http.StatusOK {
		t.Fatalf("claim(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)

	rec = doJSON(t, h, http.MethodGet, "/v1/node/attempts/"+attemptID+"/job", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get-job(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/lease/renew", map[string]any{}, map[string]string{"Idempotency-Key": keyPrefix + "-renew", "X-Fence-Token": fence})
	if rec.Code != http.StatusOK {
		t.Fatalf("renew(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/logs", map[string]any{"offset": 0, "messages": []string{"ok"}}, map[string]string{"Idempotency-Key": keyPrefix + "-logs", "X-Fence-Token": fence})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("logs(%q) status=%d body=%s, want 202", resolvedSubject, rec.Code, rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", map[string]any{}, map[string]string{"Idempotency-Key": keyPrefix + "-creds", "X-Fence-Token": fence})
	if rec.Code != http.StatusOK {
		t.Fatalf("credentials(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}

	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete", map[string]any{"exit_code": 0, "completion_id": attemptID + ":done"}, map[string]string{"Idempotency-Key": keyPrefix + "-complete", "X-Fence-Token": fence})
	if rec.Code != http.StatusOK {
		t.Fatalf("complete(%q) status=%d body=%s, want 200", resolvedSubject, rec.Code, rec.Body.String())
	}
}

func TestHTTPNodeSubjectBindingAcceptsRawAndServicePrefix(t *testing.T) {
	t.Run("exact_sys_id", func(t *testing.T) {
		assertNodeLifecycleForSubject(t, "{sysId}", "exact")
	})
	t.Run("chefgroep_auth_service_prefix", func(t *testing.T) {
		assertNodeLifecycleForSubject(t, "service:{sysId}", "svc")
	})
}

func TestHTTPNodeSubjectBindingFailsClosed(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.deps.Credentials = &stubCredentialBroker{}
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	otherSysID := env.id(t, domain.KindSystem)
	now := env.clock.Now().UTC()
	env.saveEntity(t, domain.KindSystem, domain.System{
		ID: otherSysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		AdapterTypeID: env.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1,
		Resources: domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, SupportedIsolation: []string{"moby-rootless"},
		HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral}, Capabilities: []string{"linux"},
		Labels: []string{"linux"}, TrustPolicy: "untrusted", MaxConcurrency: 2, Status: domain.SystemOnline,
	})
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})

	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	owner := testHandler(t, env, "service:"+sysID)
	claimRec := doJSON(t, owner, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "owner-claim"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("owner claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claimRec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)

	cases := []struct {
		name              string
		subject           string
		wantAttemptStatus int
	}{
		{name: "other_valid_service_sys", subject: "service:" + otherSysID, wantAttemptStatus: http.StatusForbidden},
		{name: "non_ulid_service_other", subject: "service:sys_OTHER", wantAttemptStatus: http.StatusNotFound},
		{name: "bare_service_prefix", subject: "service:", wantAttemptStatus: http.StatusForbidden},
		{name: "double_service_prefix", subject: "service:service:" + sysID, wantAttemptStatus: http.StatusForbidden},
		{name: "empty_subject", subject: "", wantAttemptStatus: http.StatusForbidden},
		{name: "unrelated_subject", subject: "user:operator-1", wantAttemptStatus: http.StatusNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testHandler(t, env, tc.subject)
			hb := map[string]any{"available_slots": 1, "capacity": map[string]any{"cpu_millis": 1000, "memory_bytes": 1024}}

			for _, req := range []struct {
				name       string
				method     string
				path       string
				body       any
				headers    map[string]string
				wantStatus int
			}{
				{"heartbeat", http.MethodPost, "/v1/node/" + sysID + "/heartbeat", hb, map[string]string{"Idempotency-Key": "rej-hb-" + tc.name}, http.StatusForbidden},
				{"ws_ticket", http.MethodPost, "/v1/node/" + sysID + "/ws-ticket", nil, map[string]string{"Idempotency-Key": "rej-ws-" + tc.name}, http.StatusForbidden},
				{"claim", http.MethodPost, "/v1/node/" + sysID + "/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "rej-claim-" + tc.name}, http.StatusForbidden},
				{"get_job", http.MethodGet, "/v1/node/attempts/" + attemptID + "/job", nil, nil, tc.wantAttemptStatus},
				{"renew", http.MethodPost, "/v1/node/attempts/" + attemptID + "/lease/renew", map[string]any{}, map[string]string{"Idempotency-Key": "rej-renew-" + tc.name, "X-Fence-Token": fence}, tc.wantAttemptStatus},
				{"logs", http.MethodPost, "/v1/node/attempts/" + attemptID + "/logs", map[string]any{"offset": 0, "messages": []string{"x"}}, map[string]string{"Idempotency-Key": "rej-logs-" + tc.name, "X-Fence-Token": fence}, tc.wantAttemptStatus},
				{"credentials", http.MethodPost, "/v1/node/attempts/" + attemptID + "/credentials", map[string]any{}, map[string]string{"Idempotency-Key": "rej-creds-" + tc.name, "X-Fence-Token": fence}, tc.wantAttemptStatus},
				{"complete", http.MethodPost, "/v1/node/attempts/" + attemptID + "/complete", map[string]any{"exit_code": 0, "completion_id": attemptID + ":bad"}, map[string]string{"Idempotency-Key": "rej-comp-" + tc.name, "X-Fence-Token": fence}, tc.wantAttemptStatus},
			} {
				rec := doJSON(t, h, req.method, req.path, req.body, req.headers)
				if rec.Code != req.wantStatus {
					t.Errorf("%s(%q) status=%d body=%s, want %d", req.name, tc.subject, rec.Code, rec.Body.String(), req.wantStatus)
				}
			}
		})
	}
}
