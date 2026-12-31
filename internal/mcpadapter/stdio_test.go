package mcpadapter

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestServeStdio(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "1.0.0",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			hdr := make(http.Header)
			hdr.Set("ETag", `"rev-2"`)
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    hdr,
				Body:       []byte(`{"path":"` + req.Path + `"}`),
			}, nil
		},
	})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"whoami"}}`,
		`not-valid-json`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d response lines, want 4:\n%s", len(lines), out.String())
	}
	initResp := decodeJSONMap(t, []byte(lines[0]))
	if initResp["id"] != float64(1) {
		t.Fatalf("init id = %v, want 1", initResp["id"])
	}
	pingResp := decodeJSONMap(t, []byte(lines[1]))
	if pingResp["id"] != float64(2) {
		t.Fatalf("ping id = %v, want 2", pingResp["id"])
	}
	callResp := decodeJSONMap(t, []byte(lines[2]))
	sc := callResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["path"] != "/v1/control/whoami" || sc["etag"] != `"rev-2"` {
		t.Fatalf("unexpected whoami result: %v", sc)
	}
	parseErrResp := decodeJSONMap(t, []byte(lines[3]))
	if parseErrResp["error"].(map[string]any)["code"] != float64(codeParseError) {
		t.Fatalf("expected parse error, got %v", parseErrResp)
	}
}

func TestServeStdioReadOnlyMode(t *testing.T) {
	dispatched := 0
	srv := NewServer(ServerConfig{
		Version:  "1.0.0",
		ReadOnly: true,
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			dispatched++
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    make(http.Header),
				Body:       []byte(`{"path":"` + req.Path + `"}`),
			}, nil
		},
	})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"whoami"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"delete_system","arguments":{"system_id":"sys_1","if_match":"rev-1"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"approve_registration","arguments":{"registration_id":"reg_1","system_id":"sys_1","system_revision":1,"if_match":"rev-1","idempotency_key":"k1"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio read-only: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("got %d lines, want 5:\n%s", len(lines), out.String())
	}

	initResp := decodeJSONMap(t, []byte(lines[0]))
	instr, _ := initResp["result"].(map[string]any)["instructions"].(string)
	if !strings.Contains(strings.ToLower(instr), "read-only") {
		t.Fatalf("expected read-only mention in initialize instructions, got %q", instr)
	}

	listResp := decodeJSONMap(t, []byte(lines[1]))
	tools := listResp["result"].(map[string]any)["tools"].([]any)
	if len(tools) == 0 {
		t.Fatal("expected read tools in read-only mode")
	}
	for _, entry := range tools {
		toolMap := entry.(map[string]any)
		ann := toolMap["annotations"].(map[string]any)
		if ann["readOnlyHint"] != true {
			t.Errorf("read-only mode leaked non-read tool %q (annotations=%v)", toolMap["name"], ann)
		}
	}

	whoamiResp := decodeJSONMap(t, []byte(lines[2]))
	if whoamiResp["result"].(map[string]any)["isError"] != false {
		t.Fatalf("expected whoami to succeed in read-only mode, got %v", whoamiResp)
	}

	for idx, toolName := range map[int]string{3: "delete_system", 4: "approve_registration"} {
		resp := decodeJSONMap(t, []byte(lines[idx]))
		res := resp["result"].(map[string]any)
		if res["isError"] != true {
			t.Fatalf("%s: expected isError=true, got %v", toolName, res)
		}
		sc := res["structuredContent"].(map[string]any)
		if sc["code"] != "read_only_mode" || sc["retryable"] != false || sc["hint"] == "" {
			t.Fatalf("%s: unexpected read_only_mode payload: %v", toolName, sc)
		}
	}
	if dispatched != 1 {
		t.Fatalf("backend dispatched = %d, want 1 (only whoami)", dispatched)
	}
}
