package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func callToolForTest(t *testing.T, srv *Server, name string, args map[string]any) map[string]any {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	})
	if err != nil {
		t.Fatalf("marshal call: %v", err)
	}
	raw, status := srv.HandleHTTPMessage(context.Background(), payload, nil)
	if status != http.StatusOK {
		t.Fatalf("tool %s status = %d, want 200", name, status)
	}
	return decodeJSONMap(t, raw)
}

func TestToolsDispatchAllDomains(t *testing.T) {
	var seen []APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			seen = append(seen, req)
			hdr := http.Header{"ETag": []string{`"rev-4"`}}
			switch {
			case req.Path == "/v1/control/jobs/job_mid/graph":
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"root_job_id":"job_mid","direction":"both","max_depth":4,"max_nodes":100,"include_terminal":true,"nodes":[{"id":"job_up","tenant_id":"t1","kind":"workload","state":"succeeded","depth":-1},{"id":"job_mid","tenant_id":"t1","kind":"workload","state":"queued","depth":0},{"id":"job_down","tenant_id":"t1","kind":"workload","state":"queued","depth":1}],"edges":[{"from_job_id":"job_up","to_job_id":"job_mid","allow_failure":false,"status":"satisfied"},{"from_job_id":"job_mid","to_job_id":"job_down","allow_failure":true,"status":"waiting"}],"truncated":false}`)}, nil
			case req.Method == http.MethodDelete || strings.HasSuffix(req.Path, "/release"):
				return APIResponse{StatusCode: http.StatusNoContent, Headers: make(http.Header)}, nil
			default:
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"ok":true}`)}, nil
			}
		},
	})

	cases := []struct {
		name      string
		args      map[string]any
		wantPlane string
		wantMeth  string
		wantPath  string
		wantMatch string
		wantIdem  string
	}{
		{"list_jobs", map[string]any{"state": "failed", "limit": 10}, PlaneControl, http.MethodGet, "/v1/control/jobs?limit=10&state=failed", "", ""},
		{"get_job", map[string]any{"job_id": "job_1"}, PlaneControl, http.MethodGet, "/v1/control/jobs/job_1", "", ""},
		{"get_job_graph", map[string]any{"job_id": "job_1", "direction": "upstream", "max_depth": 2}, PlaneControl, http.MethodGet, "/v1/control/jobs/job_1/graph?direction=upstream&max_depth=2", "", ""},
		{"create_job", map[string]any{"body": map[string]any{"tenant_id": "t1"}, "idempotency_key": "k1", "dry_run": true, "expected_dispatch_mode": "live"}, PlaneControl, http.MethodPost, "/v1/control/jobs?dry_run=true&expected_dispatch_mode=live", "", "k1"},
		{"cancel_job", map[string]any{"job_id": "job_1", "idempotency_key": "k2"}, PlaneControl, http.MethodPost, "/v1/control/jobs/job_1/cancel", "", "k2"},
		{"retry_job", map[string]any{"job_id": "job_1", "body": map[string]any{"priority": 5}}, PlaneControl, http.MethodPost, "/v1/control/jobs/job_1/retry", "", ""},
		{"retry_job_subgraph", map[string]any{"job_id": "job_1", "body": map[string]any{"priority": 5}, "idempotency_key": "k3", "expected_dispatch_mode": "live", "dry_run": true}, PlaneControl, http.MethodPost, "/v1/control/jobs/job_1/retry-subgraph?dry_run=true&expected_dispatch_mode=live", "", "k3"},
		{"bulk_cancel_jobs", map[string]any{"body": map[string]any{"job_ids": []string{"job_1"}}}, PlaneControl, http.MethodPost, "/v1/control/jobs/bulk/cancel", "", ""},
		{"bulk_retry_jobs", map[string]any{"body": map[string]any{"job_ids": []string{"job_1"}}}, PlaneControl, http.MethodPost, "/v1/control/jobs/bulk/retry", "", ""},
		{"list_schedules", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/schedules", "", ""},
		{"get_schedule", map[string]any{"schedule_id": "sch_1"}, PlaneControl, http.MethodGet, "/v1/control/schedules/sch_1", "", ""},
		{"pause_schedule", map[string]any{"schedule_id": "sch_1", "if_match": "rev-2"}, PlaneControl, http.MethodPost, "/v1/control/schedules/sch_1/pause", `"rev-2"`, ""},
		{"resume_schedule", map[string]any{"schedule_id": "sch_1", "if_match": "3"}, PlaneControl, http.MethodPost, "/v1/control/schedules/sch_1/resume", `"rev-3"`, ""},
		{"trigger_schedule", map[string]any{"schedule_id": "sch_1", "idempotency_key": "trig-1"}, PlaneControl, http.MethodPost, "/v1/control/schedules/sch_1/trigger", "", "trig-1"},
		{"backfill_schedule", map[string]any{"schedule_id": "sch_1", "start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z", "overlap_policy": "SKIP"}, PlaneControl, http.MethodPost, "/v1/control/schedules/sch_1/backfill", "", ""},
		{"list_systems", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/systems", "", ""},
		{"get_system", map[string]any{"system_id": "sys_1"}, PlaneControl, http.MethodGet, "/v1/control/systems/sys_1", "", ""},
		{"pause_system", map[string]any{"system_id": "sys_1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/pause", "", ""},
		{"resume_system", map[string]any{"system_id": "sys_1", "if_match": "rev-2", "idempotency_key": "res-1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/resume", `"rev-2"`, "res-1"},
		{"drain_system", map[string]any{"system_id": "sys_1", "if_match": "rev-2", "idempotency_key": "drn-1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/drain", `"rev-2"`, "drn-1"},
		{"test_system", map[string]any{"system_id": "sys_1", "idempotency_key": "tst-1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/test", "", "tst-1"},
		{"approve_system", map[string]any{"system_id": "sys_1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/approve", "", ""},
		{"reject_system", map[string]any{"system_id": "sys_1"}, PlaneControl, http.MethodPost, "/v1/control/systems/sys_1/reject", "", ""},
		{"delete_system", map[string]any{"system_id": "sys_1", "if_match": "rev-1", "approval_id": "apr_1"}, PlaneControl, http.MethodDelete, "/v1/control/systems/sys_1", `"rev-1"`, ""},
		{"list_registrations", map[string]any{"status": "pending", "limit": 10}, PlaneControl, http.MethodGet, "/v1/control/registrations?limit=10&status=pending", "", ""},
		{"get_registration", map[string]any{"registration_id": "reg_1"}, PlaneControl, http.MethodGet, "/v1/control/registrations/reg_1", "", ""},
		{"approve_registration", map[string]any{"registration_id": "reg_1", "system_id": "sys_1", "system_revision": 2, "if_match": "rev-1", "idempotency_key": "reg-app-1"}, PlaneControl, http.MethodPost, "/v1/control/registrations/reg_1/approve", `"rev-1"`, "reg-app-1"},
		{"reject_registration", map[string]any{"registration_id": "reg_1", "if_match": "rev-1", "idempotency_key": "reg-rej-1"}, PlaneControl, http.MethodPost, "/v1/control/registrations/reg_1/reject", `"rev-1"`, "reg-rej-1"},
		{"list_exclusive_leases", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/exclusive-leases", "", ""},
		{"get_exclusive_lease", map[string]any{"lease_id": "lse_1"}, PlaneControl, http.MethodGet, "/v1/control/exclusive-leases/lse_1", "", ""},
		{"acquire_exclusive_lease", map[string]any{"key": "worker:1", "holder_id": "h1", "ttl_ms": 5000}, PlaneControl, http.MethodPost, "/v1/control/exclusive-leases/acquire", "", ""},
		{"renew_exclusive_lease", map[string]any{"lease_id": "lse_1", "ttl_ms": 5000, "if_match": "rev-1"}, PlaneControl, http.MethodPost, "/v1/control/exclusive-leases/lse_1/renew", `"rev-1"`, ""},
		{"release_exclusive_lease", map[string]any{"lease_id": "lse_1", "if_match": "rev-1"}, PlaneControl, http.MethodPost, "/v1/control/exclusive-leases/lse_1/release", `"rev-1"`, ""},
		{"create_exclusive_lease", map[string]any{"body": map[string]any{"key": "deploy:prod:app"}}, PlaneControl, http.MethodPost, "/v1/control/exclusive-leases", "", ""},
		{"delete_exclusive_lease", map[string]any{"lease_id": "lse_1", "if_match": "rev-1"}, PlaneControl, http.MethodDelete, "/v1/control/exclusive-leases/lse_1", `"rev-1"`, ""},
		{"whoami", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/whoami", "", ""},
		{"list_approvals", map[string]any{"status": "pending"}, PlaneControl, http.MethodGet, "/v1/control/approvals?status=pending", "", ""},
		{"get_approval", map[string]any{"approval_id": "apr_1"}, PlaneControl, http.MethodGet, "/v1/control/approvals/apr_1", "", ""},
		{"create_approval", map[string]any{"action": "systems:delete", "resource_id": "sys_1"}, PlaneControl, http.MethodPost, "/v1/control/approvals", "", ""},
		{"approve_approval", map[string]any{"approval_id": "apr_1", "if_match": "rev-1"}, PlaneControl, http.MethodPost, "/v1/control/approvals/apr_1/approve", `"rev-1"`, ""},
		{"reject_approval", map[string]any{"approval_id": "apr_1", "if_match": "rev-1"}, PlaneControl, http.MethodPost, "/v1/control/approvals/apr_1/reject", `"rev-1"`, ""},
		{"list_budgets", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/budgets", "", ""},
		{"get_budget", map[string]any{"budget_id": "bud_1"}, PlaneControl, http.MethodGet, "/v1/control/budgets/bud_1", "", ""},
		{"list_quotas", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/quotas", "", ""},
		{"get_quota", map[string]any{"quota_id": "qta_1"}, PlaneControl, http.MethodGet, "/v1/control/quotas/qta_1", "", ""},
		{"list_webhooks", map[string]any{}, PlaneControl, http.MethodGet, "/v1/control/webhooks/out", "", ""},
		{"get_webhook", map[string]any{"webhook_id": "whk_1"}, PlaneControl, http.MethodGet, "/v1/control/webhooks/out/whk_1", "", ""},
		{"test_webhook", map[string]any{"webhook_id": "whk_1"}, PlaneControl, http.MethodPost, "/v1/control/webhooks/out/whk_1/test", "", ""},
		{"get_telemetry_overview", map[string]any{}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/overview", "", ""},
		{"list_active_attempts", map[string]any{"limit": 20}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/attempts?limit=20", "", ""},
		{"list_job_attempts", map[string]any{"job_id": "job_1"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/jobs/job_1/attempts", "", ""},
		{"get_attempt", map[string]any{"attempt_id": "att_1"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/attempts/att_1", "", ""},
		{"get_attempt_logs", map[string]any{"attempt_id": "att_1", "limit": 50}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/attempts/att_1/logs?limit=50", "", ""},
		{"list_attempt_artifacts", map[string]any{"attempt_id": "att_1", "cursor": "c1", "limit": 10}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/attempts/att_1/artifacts?cursor=c1&limit=10", "", ""},
		{"download_attempt_artifact", map[string]any{"attempt_id": "att_1", "path": "reports/junit.xml"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/attempts/att_1/artifacts/download?path=reports%2Fjunit.xml", "", ""},
		{"list_ilb_insights", map[string]any{"cursor": "i1"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/ilb/insights?cursor=i1", "", ""},
		{"list_audit_logs", map[string]any{"limit": 25}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/audit?limit=25", "", ""},
		{"list_events", map[string]any{"type": "job.created"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/events?type=job.created", "", ""},
		{"list_dlq", map[string]any{"subscription_id": "sub_1"}, PlaneTelemetry, http.MethodGet, "/v1/telemetry/dlq/sub_1", "", ""},
		{"replay_dlq", map[string]any{"subscription_id": "sub_1", "approval_id": "apr_2"}, PlaneTelemetry, http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen = nil
			resp := callToolForTest(t, srv, tc.name, tc.args)
			if resp["error"] != nil {
				t.Fatalf("unexpected RPC error: %v", resp["error"])
			}
			result := resp["result"].(map[string]any)
			if result["isError"] != false {
				t.Fatalf("expected isError=false, got %v", result)
			}
			if len(seen) != 1 {
				t.Fatalf("requests = %d, want 1", len(seen))
			}
			got := seen[0]
			if got.Plane != tc.wantPlane || got.Method != tc.wantMeth || got.Path != tc.wantPath {
				t.Fatalf("got (%s %s %s), want (%s %s %s)", got.Plane, got.Method, got.Path, tc.wantPlane, tc.wantMeth, tc.wantPath)
			}
			if tc.wantMatch != "" && got.Headers.Get("If-Match") != tc.wantMatch {
				t.Fatalf("If-Match = %q, want %q", got.Headers.Get("If-Match"), tc.wantMatch)
			}
			if tc.wantIdem != "" && got.Headers.Get("Idempotency-Key") != tc.wantIdem {
				t.Fatalf("Idempotency-Key = %q, want %q", got.Headers.Get("Idempotency-Key"), tc.wantIdem)
			}
		})
	}

	t.Run("get_job_dependencies resolves upstream and downstream DAG edges", func(t *testing.T) {
		seen = nil
		resp := callToolForTest(t, srv, "get_job_dependencies", map[string]any{"job_id": "job_mid"})
		result := resp["result"].(map[string]any)
		if result["isError"] != false {
			t.Fatalf("expected isError=false, got %v", result)
		}
		sc := result["structuredContent"].(map[string]any)
		upstream := sc["upstream"].([]any)
		downstream := sc["downstream"].([]any)
		if len(upstream) != 1 || upstream[0].(map[string]any)["job_id"] != "job_up" || upstream[0].(map[string]any)["state"] != "succeeded" {
			t.Fatalf("unexpected upstream = %v", upstream)
		}
		if len(downstream) != 1 || downstream[0].(map[string]any)["job_id"] != "job_down" {
			t.Fatalf("unexpected downstream = %v", downstream)
		}
	})
}

func TestToolsInvalidParamsAndRegistrationScope(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"ok":true}`)}, nil
		},
	})

	t.Run("invalid parameter checks", func(t *testing.T) {
		bad := callToolForTest(t, srv, "get_job", map[string]any{"job_id": "../evil"})
		if bad["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
			t.Fatalf("expected invalid params for path traversal, got %v", bad)
		}
		badLimit := callToolForTest(t, srv, "list_jobs", map[string]any{"limit": 0})
		if badLimit["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
			t.Fatalf("expected invalid params for limit=0, got %v", badLimit)
		}
		missingIfMatch := callToolForTest(t, srv, "approve_registration", map[string]any{
			"registration_id": "reg_1",
			"system_id":       "sys_1",
			"system_revision": 1,
			"idempotency_key": "k1",
		})
		if missingIfMatch["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
			t.Fatalf("expected invalid params for missing if_match, got %v", missingIfMatch)
		}
		missingIdem := callToolForTest(t, srv, "reject_registration", map[string]any{
			"registration_id": "reg_1",
			"if_match":        "rev-1",
		})
		if missingIdem["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
			t.Fatalf("expected invalid params for missing idempotency_key, got %v", missingIdem)
		}
	})

	t.Run("registration approve and reject require ScopeApprove", func(t *testing.T) {
		if srv.byName["approve_registration"].Scope != ScopeApprove {
			t.Fatalf("approve_registration scope = %v, want ScopeApprove", srv.byName["approve_registration"].Scope)
		}
		if srv.byName["reject_registration"].Scope != ScopeApprove {
			t.Fatalf("reject_registration scope = %v, want ScopeApprove", srv.byName["reject_registration"].Scope)
		}
		writeOnlyAuth := &CallAuth{
			Subject:       "writer",
			Scopes:        []string{"control:read", "control:write"},
			EnforceScopes: true,
			RequestFn:     srv.defaultRequestFn,
		}
		raw, _ := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"approve_registration","arguments":{"registration_id":"reg_1","system_id":"sys_1","system_revision":1,"if_match":"rev-1","idempotency_key":"k1"}}}`), writeOnlyAuth)
		res := decodeJSONMap(t, raw)["result"].(map[string]any)
		if res["isError"] != true || res["structuredContent"].(map[string]any)["code"] != "insufficient_scope" {
			t.Fatalf("expected insufficient_scope for approve_registration with control:write, got %v", res)
		}
	})
}
