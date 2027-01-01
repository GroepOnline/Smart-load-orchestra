package cliapp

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
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"detail":"invalid token"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/whoami":
			_, _ = w.Write([]byte(`{"subject":"operator@chefgroep","scopes":["control:read"]}`))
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
			_, _ = w.Write([]byte(`{"queued_jobs":0}`))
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

	t.Run("--read-only hides write tools and rejects write calls", func(t *testing.T) {
		stdin := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"cancel_job","arguments":{"job_id":"job_1"}}}`,
		}, "\n") + "\n"
		var stdout, stderr bytes.Buffer
		err := run([]string{"mcp", "--read-only", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(stdin), &stdout, &stderr)
		if err != nil {
			t.Fatalf("chef-cli mcp --read-only failed: %v (stderr=%s)", err, stderr.String())
		}
		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("got %d lines, want 2:\n%s", len(lines), stdout.String())
		}
		var listResp map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &listResp); err != nil {
			t.Fatalf("unmarshal tools/list: %v", err)
		}
		for _, entry := range listResp["result"].(map[string]any)["tools"].([]any) {
			name := entry.(map[string]any)["name"].(string)
			if name == "cancel_job" || name == "delete_system" || name == "approve_registration" {
				t.Errorf("--read-only leaked mutating tool %q", name)
			}
		}
		var callResp map[string]any
		if err := json.Unmarshal([]byte(lines[1]), &callResp); err != nil {
			t.Fatalf("unmarshal tools/call: %v", err)
		}
		sc := callResp["result"].(map[string]any)["structuredContent"].(map[string]any)
		if sc["code"] != "read_only_mode" {
			t.Fatalf("code = %v, want read_only_mode", sc["code"])
		}
	})

	t.Run("--doctor succeeds against healthy control and telemetry endpoints", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"mcp", "--doctor", "--read-only", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("chef-cli mcp --doctor failed: %v (stdout=%s stderr=%s)", err, stdout.String(), stderr.String())
		}
		var report map[string]any
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal doctor report: %v", err)
		}
		if report["ok"] != true || report["read_only"] != true {
			t.Fatalf("unexpected doctor report: %v", report)
		}
		if strings.Contains(stdout.String(), "cli-secret-token") {
			t.Fatalf("doctor output leaked auth token")
		}
	})

	t.Run("--doctor fails with non-zero exit when unauthorized", func(t *testing.T) {
		t.Setenv(envAuthToken, "wrong-token")
		var stdout, stderr bytes.Buffer
		err := run([]string{"mcp", "--doctor", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err == nil {
			t.Fatalf("expected --doctor to fail on 401")
		}
		var report map[string]any
		if jsonErr := json.Unmarshal(stdout.Bytes(), &report); jsonErr != nil {
			t.Fatalf("unmarshal failed doctor report: %v", jsonErr)
		}
		if report["ok"] != false {
			t.Fatalf("expected ok=false, got %v", report)
		}
	})

	t.Run("--print-config outputs valid client JSON without secrets", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"mcp", "--print-config", "--read-only", "--endpoint", controlSrv.URL, "--telemetry-endpoint", telemetrySrv.URL}, strings.NewReader(""), &stdout, &stderr)
		if err != nil {
			t.Fatalf("chef-cli mcp --print-config failed: %v", err)
		}
		var cfg map[string]any
		if err := json.Unmarshal(stdout.Bytes(), &cfg); err != nil {
			t.Fatalf("unmarshal print-config: %v", err)
		}
		servers := cfg["mcpServers"].(map[string]any)
		entry := servers["smart-load-orchestra"].(map[string]any)
		args := entry["args"].([]any)
		if len(args) != 2 || args[0] != "mcp" || args[1] != "--read-only" {
			t.Fatalf("unexpected args = %v", args)
		}
		if strings.Contains(stdout.String(), "cli-secret-token") {
			t.Fatalf("print-config leaked auth token")
		}
	})
}
