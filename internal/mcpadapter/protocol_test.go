package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func decodeJSONMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal json: %v (raw=%s)", err, string(raw))
	}
	return out
}

func TestHandleHTTPMessageProtocol(t *testing.T) {
	srv := NewServer(ServerConfig{Version: "1.2.3"})

	t.Run("initialize and ping", func(t *testing.T) {
		raw, status := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`), nil)
		if status != http.StatusOK {
			t.Fatalf("status = %d, want 200", status)
		}
		resp := decodeJSONMap(t, raw)
		result := resp["result"].(map[string]any)
		if result["protocolVersion"] != "2025-06-18" {
			t.Fatalf("protocolVersion = %v", result["protocolVersion"])
		}
		info := result["serverInfo"].(map[string]any)
		if info["name"] != serverName || info["version"] != "1.2.3" {
			t.Fatalf("unexpected serverInfo = %v", info)
		}

		pingRaw, pingStatus := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":2,"method":"ping"}`), nil)
		if pingStatus != http.StatusOK {
			t.Fatalf("ping status = %d, want 200", pingStatus)
		}
		pingResp := decodeJSONMap(t, pingRaw)
		if pingResp["error"] != nil {
			t.Fatalf("unexpected ping error: %v", pingResp["error"])
		}
	})

	t.Run("notifications return 202 accepted", func(t *testing.T) {
		raw, status := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`), nil)
		if status != http.StatusAccepted || raw != nil {
			t.Fatalf("got (%d, %s), want (202, nil)", status, string(raw))
		}
	})

	t.Run("protocol error cases", func(t *testing.T) {
		cases := []struct {
			name       string
			payload    string
			wantStatus int
			wantCode   float64
		}{
			{"parse error", `{bad json`, http.StatusBadRequest, codeParseError},
			{"null payload", `null`, http.StatusBadRequest, codeInvalidRequest},
			{"wrong version", `{"jsonrpc":"1.0","id":1,"method":"ping"}`, http.StatusBadRequest, codeInvalidRequest},
			{"missing method", `{"jsonrpc":"2.0","id":1}`, http.StatusBadRequest, codeInvalidRequest},
			{"unknown method", `{"jsonrpc":"2.0","id":1,"method":"resources/list"}`, http.StatusOK, codeMethodNotFound},
			{"tools/call missing params", `{"jsonrpc":"2.0","id":1,"method":"tools/call"}`, http.StatusOK, codeInvalidParams},
			{"tools/call empty name", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":""}}`, http.StatusOK, codeInvalidParams},
			{"tools/call unknown tool", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope"}}`, http.StatusOK, codeInvalidParams},
			{"tools/call non-object args", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"whoami","arguments":"bad"}}`, http.StatusOK, codeInvalidParams},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				raw, status := srv.HandleHTTPMessage(context.Background(), []byte(tc.payload), nil)
				if status != tc.wantStatus {
					t.Fatalf("status = %d, want %d", status, tc.wantStatus)
				}
				resp := decodeJSONMap(t, raw)
				errObj := resp["error"].(map[string]any)
				if errObj["code"] != tc.wantCode {
					t.Fatalf("error.code = %v, want %v", errObj["code"], tc.wantCode)
				}
			})
		}
	})
}

func TestScopeFilteringAndGating(t *testing.T) {
	srv := NewServer(ServerConfig{Version: "test"})

	readOnlyAuth := &CallAuth{
		Subject:       "user-1",
		Scopes:        []string{"control:read"},
		EnforceScopes: true,
		RequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"ok":true}`)}, nil
		},
	}

	raw, status := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`), readOnlyAuth)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	resp := decodeJSONMap(t, raw)
	tools := resp["result"].(map[string]any)["tools"].([]any)
	if len(tools) == 0 {
		t.Fatal("expected read tools for control:read")
	}
	for _, entry := range tools {
		name := entry.(map[string]any)["name"].(string)
		if name == "cancel_job" || name == "approve_approval" || name == "acquire_exclusive_lease" || name == "create_exclusive_lease" {
			t.Errorf("read-only tools/list leaked privileged tool %q", name)
		}
	}

	callRaw, callStatus := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cancel_job","arguments":{"job_id":"job_1"}}}`), readOnlyAuth)
	if callStatus != http.StatusOK {
		t.Fatalf("status = %d, want 200", callStatus)
	}
	callResp := decodeJSONMap(t, callRaw)
	result := callResp["result"].(map[string]any)
	if result["isError"] != true {
		t.Fatalf("expected isError=true for insufficient scope, got %v", result)
	}
	structured := result["structuredContent"].(map[string]any)
	if structured["code"] != "insufficient_scope" {
		t.Fatalf("code = %v, want insufficient_scope", structured["code"])
	}
}

func TestApprovalRequiredProblemPassThrough(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{
				StatusCode: http.StatusForbidden,
				Headers:    http.Header{"Content-Type": []string{"application/problem+json"}},
				Body:       []byte(`{"title":"Forbidden","status":403,"code":"ERR_APPROVAL_REQUIRED","detail":"action systems:delete requires an approved gate"}`),
			}, nil
		},
	})
	raw, status := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"delete_system","arguments":{"system_id":"sys_1","if_match":"rev-2"}}}`), nil)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	result := decodeJSONMap(t, raw)["result"].(map[string]any)
	if result["isError"] != true {
		t.Fatalf("expected isError=true, got %v", result)
	}
	structured := result["structuredContent"].(map[string]any)
	if structured["code"] != "ERR_APPROVAL_REQUIRED" {
		t.Fatalf("code = %v, want ERR_APPROVAL_REQUIRED", structured["code"])
	}
}

func TestRegistryAndErrorHelpersCoverage(t *testing.T) {
	if _, err := normalizeETag("bad\r\nheader"); err == nil {
		t.Fatal("expected error for CRLF in if_match")
	}
	if got, err := normalizeETag("*"); err != nil || got != "*" {
		t.Fatalf("normalizeETag(*) = (%q, %v)", got, err)
	}
	if got, err := normalizeETag(`"custom-tag"`); err != nil || got != `"custom-tag"` {
		t.Fatalf("normalizeETag(custom) = (%q, %v)", got, err)
	}
	if _, err := buildMutationHeaders(map[string]any{"if_none_match": "*", "idempotency_key": "k-1", "approval_id": "apr_1"}); err != nil {
		t.Fatalf("buildMutationHeaders valid: %v", err)
	}
	if _, err := buildMutationHeaders(map[string]any{"if_none_match": "bad\nval"}); err == nil {
		t.Fatal("expected error for CRLF in if_none_match")
	}
	if _, err := buildMutationHeaders(map[string]any{"idempotency_key": "bad\nval"}); err == nil {
		t.Fatal("expected error for CRLF in idempotency_key")
	}
	if _, err := buildMutationHeaders(map[string]any{"approval_id": "bad\nval"}); err == nil {
		t.Fatal("expected error for CRLF in approval_id")
	}

	plainErr := (&backendHTTPError{Status: http.StatusBadGateway, Body: []byte("upstream down"), ETag: `"rev-1"`}).toPayload()
	if plainErr["detail"] != "upstream down" || plainErr["etag"] != `"rev-1"` {
		t.Fatalf("unexpected plainErr payload: %v", plainErr)
	}
	emptyErr := (&backendHTTPError{Status: http.StatusInternalServerError}).toPayload()
	if emptyErr["title"] != http.StatusText(http.StatusInternalServerError) {
		t.Fatalf("unexpected emptyErr payload: %v", emptyErr)
	}

	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			hdr := make(http.Header)
			hdr.Set("ETag", `"rev-9"`)
			return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`[1,2,3]`)}, nil
		},
	})
	resp := callToolForTest(t, srv, "whoami", map[string]any{})
	sc := resp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["etag"] != `"rev-9"` {
		t.Fatalf("expected wrapped array with etag, got %v", sc)
	}
}
