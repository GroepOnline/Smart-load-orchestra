package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestEventTriggerAndWebhookPreviewMCPTools(t *testing.T) {
	t.Parallel()
	var lastReq APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			lastReq = req
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"ETag": []string{`"rev-2"`}},
				Body:       []byte(`{"ok":true}`),
			}, nil
		},
	})

	callTool := func(name string, args map[string]any, callAuth *CallAuth) map[string]any {
		raw, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": name, "arguments": args},
		})
		out, status := srv.HandleHTTPMessage(context.Background(), raw, callAuth)
		if status != http.StatusOK {
			t.Fatalf("%s: HTTP status = %d; body=%s", name, status, out)
		}
		var resp map[string]any
		if err := json.Unmarshal(out, &resp); err != nil {
			t.Fatalf("%s: unmarshal: %v", name, err)
		}
		return resp
	}

	// 1. list_event_triggers
	_ = callTool("list_event_triggers", map[string]any{}, nil)
	if lastReq.Method != http.MethodGet || lastReq.Path != "/v1/control/event-triggers" {
		t.Fatalf("list_event_triggers req = %+v", lastReq)
	}

	// 2. get_event_trigger
	_ = callTool("get_event_trigger", map[string]any{"trigger_id": "trg_1"}, nil)
	if lastReq.Method != http.MethodGet || lastReq.Path != "/v1/control/event-triggers/trg_1" {
		t.Fatalf("get_event_trigger req = %+v", lastReq)
	}

	// 3. create_event_trigger
	_ = callTool("create_event_trigger", map[string]any{
		"trigger": map[string]any{"tenant_id": "tenant-a", "event_source": "webhook"},
		"dry_run": true,
	}, nil)
	if lastReq.Method != http.MethodPost || lastReq.Path != "/v1/control/event-triggers?dry_run=true" {
		t.Fatalf("create_event_trigger req = %+v", lastReq)
	}

	// 4. update_event_trigger
	_ = callTool("update_event_trigger", map[string]any{
		"trigger_id": "trg_1",
		"trigger":    map[string]any{"tenant_id": "tenant-a"},
		"if_match":   "rev-1",
	}, nil)
	if lastReq.Method != http.MethodPut || lastReq.Path != "/v1/control/event-triggers/trg_1" || lastReq.Headers.Get("If-Match") != `"rev-1"` {
		t.Fatalf("update_event_trigger req = %+v", lastReq)
	}

	// 5. delete_event_trigger
	_ = callTool("delete_event_trigger", map[string]any{
		"trigger_id": "trg_1",
		"if_match":   "rev-2",
	}, nil)
	if lastReq.Method != http.MethodDelete || lastReq.Path != "/v1/control/event-triggers/trg_1" {
		t.Fatalf("delete_event_trigger req = %+v", lastReq)
	}

	// 6. evaluate_event_triggers (allowed with read-only scope!)
	readAuth := &CallAuth{Subject: "reader", Scopes: []string{"control:read"}, EnforceScopes: true}
	resp := callTool("evaluate_event_triggers", map[string]any{
		"provenance": "webhook",
		"tenant_id":  "tenant-a",
		"event_type": "spoor.alert",
		"subject":    "prod",
	}, readAuth)
	if resp["error"] != nil {
		t.Fatalf("evaluate_event_triggers with read scope failed: %+v", resp)
	}
	if lastReq.Method != http.MethodPost || lastReq.Path != "/v1/control/event-triggers/evaluate" {
		t.Fatalf("evaluate_event_triggers req = %+v", lastReq)
	}

	// 7. preview_webhook (allowed with read-only scope!)
	resp = callTool("preview_webhook", map[string]any{
		"webhook_id": "sub_1",
		"event_id":   "evt_1",
		"event_type": "job.failed",
		"payload":    map[string]any{"data": map[string]any{"job_id": "job_1"}},
	}, readAuth)
	if resp["error"] != nil {
		t.Fatalf("preview_webhook with read scope failed: %+v", resp)
	}
	if lastReq.Method != http.MethodPost || lastReq.Path != "/v1/control/webhooks/out/sub_1/preview" {
		t.Fatalf("preview_webhook req = %+v", lastReq)
	}

	// 8. list_events with provenance filter
	resp = callTool("list_events", map[string]any{
		"provenance": "webhook",
		"type":       "spoor.alert",
	}, readAuth)
	if resp["error"] != nil {
		t.Fatalf("list_events with provenance failed: %+v", resp)
	}
	if lastReq.Plane != PlaneTelemetry || !strings.Contains(lastReq.Path, "provenance=webhook") {
		t.Fatalf("list_events req = %+v", lastReq)
	}

	// 9. Write tools denied for read-only scope
	denied := callTool("delete_event_trigger", map[string]any{
		"trigger_id": "trg_1",
		"if_match":   "rev-2",
	}, readAuth)
	deniedResult, _ := denied["result"].(map[string]any)
	if deniedResult["isError"] != true {
		t.Fatalf("expected scope denial isError=true for delete_event_trigger with read-only token, got %+v", denied)
	}
	sc, _ := deniedResult["structuredContent"].(map[string]any)
	if sc["code"] != "insufficient_scope" {
		t.Fatalf("expected insufficient_scope, got %+v", deniedResult)
	}
}
