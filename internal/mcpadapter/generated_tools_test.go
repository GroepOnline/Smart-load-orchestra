package mcpadapter

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter/genops"
)

func TestGeneratedAutomationToolsDispatch(t *testing.T) {
	var seen []APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			seen = append(seen, req)
			hdr := http.Header{"ETag": []string{`"rev-5"`}}
			if req.Method == http.MethodDelete {
				return APIResponse{StatusCode: http.StatusNoContent, Headers: make(http.Header)}, nil
			}
			return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"ok":true}`)}, nil
		},
	})

	cases := []struct {
		name      string
		args      map[string]any
		wantMeth  string
		wantPath  string
		wantMatch string
		wantIdem  string
		wantBody  bool
	}{
		{"list_event_triggers", map[string]any{"cursor": "c1", "limit": 20}, http.MethodGet, "/v1/control/event-triggers?cursor=c1&limit=20", "", "", false},
		{"get_event_trigger", map[string]any{"trigger_id": "trg_1"}, http.MethodGet, "/v1/control/event-triggers/trg_1", "", "", false},
		{"create_event_trigger", map[string]any{"body": map[string]any{"event_source": "webhook"}, "dry_run": true, "idempotency_key": "et-1"}, http.MethodPost, "/v1/control/event-triggers?dry_run=true", "", "et-1", true},
		{"update_event_trigger", map[string]any{"trigger_id": "trg_1", "body": map[string]any{"enabled": false}, "if_match": "rev-2", "dry_run": true}, http.MethodPut, "/v1/control/event-triggers/trg_1?dry_run=true", `"rev-2"`, "", true},
		{"delete_event_trigger", map[string]any{"trigger_id": "trg_1", "if_match": "3"}, http.MethodDelete, "/v1/control/event-triggers/trg_1", `"rev-3"`, "", false},
		{"create_job_batch", map[string]any{"body": map[string]any{"items": []any{}}, "dry_run": true, "expected_dispatch_mode": "live", "idempotency_key": "jb-1"}, http.MethodPost, "/v1/control/jobs/batch?dry_run=true&expected_dispatch_mode=live", "", "jb-1", true},
		{"retry_job_subgraph", map[string]any{"job_id": "job_1", "body": map[string]any{"priority": 5}, "dry_run": true, "expected_dispatch_mode": "canary", "idempotency_key": "rs-1"}, http.MethodPost, "/v1/control/jobs/job_1/retry-subgraph?dry_run=true&expected_dispatch_mode=canary", "", "rs-1", true},
		{"retry_job_subgraph", map[string]any{"job_id": "job_2", "idempotency_key": "rs-2"}, http.MethodPost, "/v1/control/jobs/job_2/retry-subgraph", "", "rs-2", false},
		{"create_schedule", map[string]any{"body": map[string]any{"cron_expression": "*/5 * * * *"}, "dry_run": true, "idempotency_key": "sc-1"}, http.MethodPost, "/v1/control/schedules?dry_run=true", "", "sc-1", true},
		{"update_schedule", map[string]any{"schedule_id": "sch_1", "body": map[string]any{"cron_expression": "0 * * * *"}, "if_match": "rev-4", "dry_run": true}, http.MethodPut, "/v1/control/schedules/sch_1?dry_run=true", `"rev-4"`, "", true},
		{"delete_schedule", map[string]any{"schedule_id": "sch_1", "if_match": `"rev-4"`}, http.MethodDelete, "/v1/control/schedules/sch_1", `"rev-4"`, "", false},
		{"create_webhook", map[string]any{"body": map[string]any{"endpoint": "https://example.test/hook"}, "dry_run": true, "idempotency_key": "wh-1"}, http.MethodPost, "/v1/control/webhooks/out?dry_run=true", "", "wh-1", true},
		{"update_webhook", map[string]any{"webhook_id": "sub_1", "body": map[string]any{"endpoint": "https://example.test/v2"}, "if_match": "rev-1"}, http.MethodPut, "/v1/control/webhooks/out/sub_1", `"rev-1"`, "", true},
		{"delete_webhook", map[string]any{"webhook_id": "sub_1", "if_match": "rev-2"}, http.MethodDelete, "/v1/control/webhooks/out/sub_1", `"rev-2"`, "", false},
		{"list_sources", map[string]any{"cursor": "c2", "limit": 10}, http.MethodGet, "/v1/control/sources?cursor=c2&limit=10", "", "", false},
		{"get_source", map[string]any{"source_id": "src_1"}, http.MethodGet, "/v1/control/sources/src_1", "", "", false},
		{"create_source", map[string]any{"body": map[string]any{"type": "webhook", "enabled": true}, "dry_run": true, "idempotency_key": "src-1"}, http.MethodPost, "/v1/control/sources?dry_run=true", "", "src-1", true},
		{"update_source", map[string]any{"source_id": "src_1", "body": map[string]any{"enabled": false}, "if_match": "rev-1"}, http.MethodPut, "/v1/control/sources/src_1", `"rev-1"`, "", true},
		{"delete_source", map[string]any{"source_id": "src_1", "if_match": "rev-2"}, http.MethodDelete, "/v1/control/sources/src_1", `"rev-2"`, "", false},
		{"preview_source", map[string]any{"source_id": "src_1", "headers": map[string]any{"X-GitHub-Event": "push"}, "payload": map[string]any{"ref": "refs/heads/main"}}, http.MethodPost, "/v1/control/sources/src_1/preview", "", "", true},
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
			if got.Plane != PlaneControl || got.Method != tc.wantMeth || got.Path != tc.wantPath {
				t.Fatalf("got (%s %s %s), want (control %s %s)", got.Plane, got.Method, got.Path, tc.wantMeth, tc.wantPath)
			}
			if tc.wantMatch != "" && got.Headers.Get("If-Match") != tc.wantMatch {
				t.Fatalf("If-Match = %q, want %q", got.Headers.Get("If-Match"), tc.wantMatch)
			}
			if tc.wantIdem != "" && got.Headers.Get("Idempotency-Key") != tc.wantIdem {
				t.Fatalf("Idempotency-Key = %q, want %q", got.Headers.Get("Idempotency-Key"), tc.wantIdem)
			}
			if tc.wantBody && len(got.Body) == 0 {
				t.Fatal("expected non-empty JSON body")
			}
			if !tc.wantBody && len(got.Body) != 0 {
				t.Fatalf("expected empty body, got %s", string(got.Body))
			}
		})
	}
}

func TestGeneratedAutomationToolsScopeFilteringAndSchemas(t *testing.T) {
	srv := NewServer(ServerConfig{Version: "test"})

	writeToolNames := []string{
		"create_event_trigger", "update_event_trigger", "delete_event_trigger",
		"create_job_batch", "retry_job_subgraph",
		"create_schedule", "update_schedule", "delete_schedule",
		"create_webhook", "update_webhook", "delete_webhook",
		"create_source", "update_source", "delete_source",
		"ingest_telemetry_event",
	}
	readToolNames := []string{"list_event_triggers", "get_event_trigger", "list_sources", "get_source", "preview_source"}

	readAuth := &CallAuth{Subject: "reader", Scopes: []string{"control:read"}, EnforceScopes: true}
	writeAuth := &CallAuth{Subject: "writer", Scopes: []string{"control:read", "control:write"}, EnforceScopes: true}

	listFor := func(ca *CallAuth) map[string]map[string]any {
		raw, status := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`), ca)
		if status != http.StatusOK {
			t.Fatalf("tools/list status = %d", status)
		}
		resp := decodeJSONMap(t, raw)
		out := map[string]map[string]any{}
		for _, item := range resp["result"].(map[string]any)["tools"].([]any) {
			m := item.(map[string]any)
			out[m["name"].(string)] = m
		}
		return out
	}

	readListed := listFor(readAuth)
	for _, name := range readToolNames {
		if _, ok := readListed[name]; !ok {
			t.Errorf("control:read missing read tool %q", name)
		}
	}
	for _, name := range writeToolNames {
		if _, ok := readListed[name]; ok {
			t.Errorf("control:read leaked write tool %q", name)
		}
	}

	writeListed := listFor(writeAuth)
	for _, name := range append(readToolNames, writeToolNames...) {
		tool, ok := writeListed[name]
		if !ok {
			t.Fatalf("control:write missing tool %q", name)
		}
		schema := tool["inputSchema"].(map[string]any)
		if schema["additionalProperties"] != false {
			t.Errorf("tool %q InputSchema missing additionalProperties: false", name)
		}
	}

	// Verify OpenAPI-derived body properties on create_job_batch.
	batchProps := writeListed["create_job_batch"]["inputSchema"].(map[string]any)["properties"].(map[string]any)
	bodyProps := batchProps["body"].(map[string]any)["properties"].(map[string]any)
	if _, ok := bodyProps["items"]; !ok {
		t.Errorf("create_job_batch body schema missing OpenAPI-derived 'items' property: %v", bodyProps)
	}
	if _, ok := batchProps["expected_dispatch_mode"]; !ok {
		t.Errorf("create_job_batch schema missing expected_dispatch_mode")
	}
}

func TestGeneratedAutomationToolsValidationErrors(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"ok":true}`)}, nil
		},
	})

	badCases := []struct {
		name string
		args map[string]any
		want string
	}{
		{"get_event_trigger", map[string]any{"trigger_id": "../bad"}, "invalid trigger_id"},
		{"create_event_trigger", map[string]any{}, "body object is required"},
		{"update_schedule", map[string]any{"schedule_id": "sch_1", "body": map[string]any{}}, "if_match is required"},
		{"delete_webhook", map[string]any{"webhook_id": "sub_1"}, "if_match is required"},
		{"list_event_triggers", map[string]any{"limit": 0}, "limit must be >= 1"},
	}
	for _, tc := range badCases {
		resp := callToolForTest(t, srv, tc.name, tc.args)
		errObj, ok := resp["error"].(map[string]any)
		if !ok {
			t.Fatalf("%s expected JSON-RPC error, got %v", tc.name, resp)
		}
		if !strings.Contains(errObj["message"].(string), tc.want) {
			t.Fatalf("%s error = %q, want substring %q", tc.name, errObj["message"], tc.want)
		}
	}
}

func TestResolveGeneratedPathMultipleParams(t *testing.T) {
	spec := generatedOpSpec{
		PathTemplate: "/v1/control/jobs/{id}/attempts/{attempt_id}",
		PathParams: []pathParamSpec{
			{Placeholder: "id", ArgName: "job_id"},
			{Placeholder: "attempt_id", ArgName: "attempt_id"},
		},
	}
	got, err := genops.ResolvePath(spec, map[string]any{
		"job_id":     "job_123",
		"attempt_id": "att_456",
	})
	if err != nil {
		t.Fatalf("genops.ResolvePath: %v", err)
	}
	if got != "/v1/control/jobs/job_123/attempts/att_456" {
		t.Fatalf("genops.ResolvePath = %q, want /v1/control/jobs/job_123/attempts/att_456", got)
	}
	if _, err := genops.ResolvePath(spec, map[string]any{"job_id": "job_123"}); err == nil {
		t.Fatal("expected error when second path param is missing")
	}
}
