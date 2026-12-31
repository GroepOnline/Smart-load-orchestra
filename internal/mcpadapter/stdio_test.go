package mcpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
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

func TestServeStdioReadOnlyGuardrail(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version:  "1.0.0",
		ReadOnly: true,
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"ok":true}`)}, nil
		},
	})
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"resume_system","arguments":{"system_id":"sys_1"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"whoami"}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4", len(lines))
	}
	initRes := decodeJSONMap(t, []byte(lines[0]))["result"].(map[string]any)
	if !strings.Contains(strings.ToLower(initRes["instructions"].(string)), "read-only") {
		t.Fatalf("expected read-only notice in initialize instructions: %v", initRes["instructions"])
	}
	tools := decodeJSONMap(t, []byte(lines[1]))["result"].(map[string]any)["tools"].([]any)
	for _, entry := range tools {
		name := entry.(map[string]any)["name"].(string)
		if srv.byName[name].Scope != ScopeRead {
			t.Fatalf("read-only tools/list leaked non-read tool %q", name)
		}
	}
	writeSC := decodeJSONMap(t, []byte(lines[2]))["result"].(map[string]any)["structuredContent"].(map[string]any)
	if writeSC["code"] != errCodeReadOnlyMode || writeSC["retryable"] != false {
		t.Fatalf("unexpected read-only rejection: %v", writeSC)
	}
	readRes := decodeJSONMap(t, []byte(lines[3]))["result"].(map[string]any)
	if readRes["isError"] != false {
		t.Fatalf("expected read tool to succeed in read-only mode, got %v", readRes)
	}
}

func TestRunDoctorAndRenderClientConfig(t *testing.T) {
	t.Run("render client config includes read-only and split telemetry endpoint", func(t *testing.T) {
		raw, err := RenderClientConfig(ClientConfigOptions{
			ControlEndpoint:   "https://control.example",
			TelemetryEndpoint: "https://telemetry.example",
			ReadOnly:          true,
		})
		if err != nil {
			t.Fatalf("RenderClientConfig: %v", err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		srv := doc["mcpServers"].(map[string]any)["smart-load-orchestra"].(map[string]any)
		args := srv["args"].([]any)
		if len(args) != 2 || args[0] != "mcp" || args[1] != "--read-only" {
			t.Fatalf("unexpected args: %v", args)
		}
		env := srv["env"].(map[string]any)
		if env["CHEF_CONTROL_ENDPOINT"] != "https://control.example" || env["CHEF_TELEMETRY_ENDPOINT"] != "https://telemetry.example" {
			t.Fatalf("unexpected env: %v", env)
		}
	})

	t.Run("doctor reports failures and rejects combined flags", func(t *testing.T) {
		var out bytes.Buffer
		err := RunCLIMCP(context.Background(), CLIRunConfig{Doctor: true, PrintConfig: true, Stdout: &out})
		if err == nil {
			t.Fatal("expected error when combining --doctor and --print-config")
		}

		out.Reset()
		err = RunDoctor(context.Background(), DoctorConfig{
			ControlEndpoint:   "https://control.example",
			TelemetryEndpoint: "https://telemetry.example",
			TokenSource:       failingTokenSource{err: errors.New("Bearer leaked-token-123")},
			RequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
				if req.Plane == PlaneControl {
					return APIResponse{StatusCode: http.StatusUnauthorized, Headers: make(http.Header)}, nil
				}
				return APIResponse{}, ErrTelemetryUnavailable
			},
		}, &out)
		if err == nil {
			t.Fatal("expected RunDoctor to fail when checks fail")
		}
		if strings.Contains(out.String(), "leaked-token-123") {
			t.Fatalf("RunDoctor leaked token: %s", out.String())
		}
		var report DoctorReport
		if err := json.Unmarshal(out.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v", err)
		}
		if report.OK || len(report.Checks) != 4 {
			t.Fatalf("unexpected failing report: %+v", report)
		}
	})

	t.Run("doctor succeeds with valid control and telemetry endpoints", func(t *testing.T) {
		var out bytes.Buffer
		err := RunDoctor(context.Background(), DoctorConfig{
			ControlEndpoint:   "https://control.example",
			TelemetryEndpoint: "https://telemetry.example",
			TokenSource:       auth.NewStaticTokenSource("tok-ok"),
			RequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
				if req.Path == "/v1/control/whoami" {
					return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"subject":"alice","scopes":["control:read"]}`)}, nil
				}
				return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"queued_jobs":0}`)}, nil
			},
		}, &out)
		if err != nil {
			t.Fatalf("RunDoctor: %v", err)
		}
		if strings.Contains(out.String(), "tok-ok") {
			t.Fatalf("RunDoctor leaked static token: %s", out.String())
		}
	})
}
