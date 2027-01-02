package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func TestSourceCRUDPreviewAndTelemetryIngestMCPTools(t *testing.T) {
	t.Parallel()
	var lastReq APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			lastReq = req
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"ETag": []string{`"rev-1"`}},
				Body:       []byte(`{"ok":true}`),
			}, nil
		},
	})

	callTool := func(name string, args map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": name, "arguments": args},
		})
		out, status := srv.HandleHTTPMessage(context.Background(), raw, nil)
		if status != http.StatusOK {
			t.Fatalf("%s: status = %d body=%s", name, status, out)
		}
		var resp map[string]any
		if err := json.Unmarshal(out, &resp); err != nil {
			t.Fatalf("%s: unmarshal: %v", name, err)
		}
		if resp["error"] != nil {
			t.Fatalf("%s: jsonrpc error = %v", name, resp["error"])
		}
	}

	callTool("list_sources", map[string]any{})
	if lastReq.Plane != PlaneControl || lastReq.Method != http.MethodGet || lastReq.Path != "/v1/control/sources" {
		t.Fatalf("list_sources req = %+v", lastReq)
	}

	callTool("get_source", map[string]any{"source_id": "src_01ARZ3NDEKTSV4RRFFQ69G5FAV"})
	if lastReq.Method != http.MethodGet || lastReq.Path != "/v1/control/sources/src_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("get_source req = %+v", lastReq)
	}

	callTool("create_source", map[string]any{
		"idempotency_key": "idem-src-1",
		"body":            map[string]any{"trust_tier": "trusted"},
	})
	if lastReq.Method != http.MethodPost || lastReq.Path != "/v1/control/sources" || lastReq.Headers.Get("Idempotency-Key") != "idem-src-1" {
		t.Fatalf("create_source req = %+v", lastReq)
	}

	callTool("update_source", map[string]any{
		"source_id":       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"idempotency_key": "idem-src-2",
		"if_match":        `"rev-1"`,
		"body":            map[string]any{"trust_tier": "trusted"},
	})
	if lastReq.Method != http.MethodPut || lastReq.Path != "/v1/control/sources/src_01ARZ3NDEKTSV4RRFFQ69G5FAV" || lastReq.Headers.Get("If-Match") != `"rev-1"` {
		t.Fatalf("update_source req = %+v", lastReq)
	}

	callTool("delete_source", map[string]any{
		"source_id":       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"idempotency_key": "idem-src-3",
		"if_match":        `"rev-1"`,
	})
	if lastReq.Method != http.MethodDelete || lastReq.Path != "/v1/control/sources/src_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("delete_source req = %+v", lastReq)
	}

	callTool("preview_source_ingest", map[string]any{
		"source_id": "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"headers":   map[string]any{"X-GitHub-Event": "push"},
		"payload":   map[string]any{"ref": "refs/heads/main"},
	})
	if lastReq.Plane != PlaneControl || lastReq.Method != http.MethodPost || lastReq.Path != "/v1/control/sources/src_01ARZ3NDEKTSV4RRFFQ69G5FAV/preview" {
		t.Fatalf("preview_source_ingest req = %+v", lastReq)
	}

	callTool("ingest_telemetry_event", map[string]any{
		"body":              map[string]any{"source": "spoor", "type": "alert.fired"},
		"webhook_id":        "msg_1",
		"webhook_timestamp": "1735689600",
		"webhook_signature": "v1,abc",
	})
	if lastReq.Plane != PlaneTelemetry || lastReq.Method != http.MethodPost || lastReq.Path != "/v1/telemetry/events/ingest" || lastReq.Headers.Get("webhook-id") != "msg_1" {
		t.Fatalf("ingest_telemetry_event req = %+v", lastReq)
	}
}
