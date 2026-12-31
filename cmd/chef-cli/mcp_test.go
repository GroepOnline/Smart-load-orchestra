package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMCPCmdStdioEndToEnd(t *testing.T) {
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-cli/") {
			t.Errorf("unexpected User-Agent = %q", r.Header.Get("User-Agent"))
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-7"`)
		switch r.URL.Path {
		case "/v1/control/jobs":
			_, _ = w.Write([]byte(`{"items":[{"id":"job_1","state":"queued"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer controlSrv.Close()

	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/telemetry/overview" {
			_, _ = w.Write([]byte(`{"queued_jobs":1}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer telemetrySrv.Close()

	t.Setenv(envAuthToken, "cli-secret-token")
	t.Setenv("CHEF_AUTH_TOKEN_URL", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_HELPER", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_STORE", "file")
	t.Setenv("CHEF_AUTH_CREDENTIAL_FILE", t.TempDir()+"/missing-creds.json")

	stdin := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_jobs"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`,
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	err := run([]string{"mcp", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(stdin), &stdout, &stderr)
	if err != nil {
		t.Fatalf("chef-cli mcp failed: %v (stderr=%s)", err, stderr.String())
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4:\n%s", len(lines), stdout.String())
	}

	var jobsResp map[string]any
	if err := json.Unmarshal([]byte(lines[2]), &jobsResp); err != nil {
		t.Fatalf("unmarshal list_jobs response: %v", err)
	}
	jobsSC := jobsResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if jobsSC["etag"] != `"rev-7"` {
		t.Fatalf("expected etag rev-7, got %v", jobsSC)
	}

	var overviewResp map[string]any
	if err := json.Unmarshal([]byte(lines[3]), &overviewResp); err != nil {
		t.Fatalf("unmarshal overview response: %v", err)
	}
	overviewSC := overviewResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if overviewSC["queued_jobs"] != float64(1) {
		t.Fatalf("expected queued_jobs=1, got %v", overviewSC)
	}
}

func TestMCPCmdReadOnlyDoctorAndPrintConfig(t *testing.T) {
	const secretToken = "cli-secret-token-xyz"
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+secretToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/control/whoami" {
			_, _ = w.Write([]byte(`{"subject":"op-1","scopes":["control:read"]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer controlSrv.Close()

	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/telemetry/overview" {
			_, _ = w.Write([]byte(`{"queued_jobs":0}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer telemetrySrv.Close()

	t.Setenv(envAuthToken, secretToken)
	t.Setenv("CHEF_AUTH_TOKEN_URL", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_HELPER", "")
	t.Setenv("CHEF_AUTH_CREDENTIAL_STORE", "file")
	t.Setenv("CHEF_AUTH_CREDENTIAL_FILE", t.TempDir()+"/missing-creds.json")

	t.Run("read-only mode hides write tools and rejects writes", func(t *testing.T) {
		stdin := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cancel_job","arguments":{"job_id":"job_1"}}}`,
		}, "\n") + "\n"
		var stdout, stderr bytes.Buffer
		if err := run([]string{"mcp", "--read-only", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(stdin), &stdout, &stderr); err != nil {
			t.Fatalf("chef-cli mcp --read-only: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("got %d lines, want 2", len(lines))
		}
		var listResp map[string]any
		_ = json.Unmarshal([]byte(lines[0]), &listResp)
		for _, item := range listResp["result"].(map[string]any)["tools"].([]any) {
			name := item.(map[string]any)["name"].(string)
			if name == "cancel_job" || name == "delete_system" || name == "approve_registration" {
				t.Fatalf("read-only leaked mutating tool %q", name)
			}
		}
		var callResp map[string]any
		_ = json.Unmarshal([]byte(lines[1]), &callResp)
		sc := callResp["result"].(map[string]any)["structuredContent"].(map[string]any)
		if sc["code"] != "read_only_mode" {
			t.Fatalf("code = %v, want read_only_mode", sc["code"])
		}
	})

	t.Run("doctor succeeds and never prints raw token", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if err := run([]string{"mcp", "--doctor", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
			t.Fatalf("chef-cli mcp --doctor: %v (stdout=%s)", err, stdout.String())
		}
		if strings.Contains(stdout.String(), secretToken) {
			t.Fatalf("doctor leaked secret token in stdout")
		}
		var report map[string]any
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal doctor report: %v", err)
		}
		if report["ok"] != true || report["subject"] != "op-1" {
			t.Fatalf("unexpected doctor report: %v", report)
		}
	})

	t.Run("print-config outputs valid client JSON without secrets", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if err := run([]string{"mcp", "--print-config", "--read-only", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
			t.Fatalf("chef-cli mcp --print-config: %v", err)
		}
		if strings.Contains(stdout.String(), secretToken) {
			t.Fatalf("print-config leaked secret token")
		}
		var doc map[string]any
		if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
			t.Fatalf("unmarshal print-config: %v", err)
		}
		entry := doc["mcpServers"].(map[string]any)["smart-load-orchestra"].(map[string]any)
		if entry["command"] != "chef-cli" {
			t.Fatalf("unexpected command: %v", entry["command"])
		}
	})
}
