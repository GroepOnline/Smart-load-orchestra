package mcpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestRunDoctor(t *testing.T) {
	t.Run("all checks pass", func(t *testing.T) {
		report := RunDoctor(context.Background(), DoctorConfig{
			ControlEndpoint:   "https://orchestra.example",
			TelemetryEndpoint: "https://telemetry.example",
			ReadOnly:          true,
			RequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
				switch {
				case req.Plane == PlaneControl && req.Path == "/v1/control/whoami":
					return APIResponse{
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
						Body:       []byte(`{"subject":"op@example","scopes":["control:read"]}`),
					}, nil
				case req.Plane == PlaneTelemetry && req.Path == "/v1/telemetry/overview":
					return APIResponse{
						StatusCode: http.StatusOK,
						Headers:    make(http.Header),
						Body:       []byte(`{"queued_jobs":0}`),
					}, nil
				default:
					return APIResponse{StatusCode: http.StatusNotFound}, nil
				}
			},
		})
		if !report.OK || !report.ReadOnly || len(report.Checks) != 2 {
			t.Fatalf("unexpected healthy report: %+v", report)
		}
		if report.Checks[0].Subject != "op@example" || len(report.Checks[0].Scopes) != 1 {
			t.Fatalf("unexpected whoami check: %+v", report.Checks[0])
		}
	})

	t.Run("unauthorized control and missing telemetry fail with hints", func(t *testing.T) {
		report := RunDoctor(context.Background(), DoctorConfig{
			ControlEndpoint: "https://orchestra.example",
			RequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
				return APIResponse{
					StatusCode: http.StatusUnauthorized,
					Headers:    make(http.Header),
					Body:       []byte(`{"detail":"token expired"}`),
				}, nil
			},
		})
		if report.OK {
			t.Fatalf("expected unhealthy report: %+v", report)
		}
		if report.Checks[0].Code != errCodeAuthError || report.Checks[0].Hint == "" {
			t.Fatalf("unexpected whoami failure: %+v", report.Checks[0])
		}
		if report.Checks[1].Code != errCodeTelemetryUnavailable {
			t.Fatalf("unexpected telemetry failure: %+v", report.Checks[1])
		}
	})

	t.Run("transport error classified without secret leakage", func(t *testing.T) {
		const secret = "tok-super-secret-xyz"
		report := RunDoctor(context.Background(), DoctorConfig{
			ControlEndpoint:   "https://orchestra.example",
			TelemetryEndpoint: "https://orchestra.example",
			RequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
				return APIResponse{}, errors.New("dial failed Bearer " + secret)
			},
		})
		if report.OK {
			t.Fatalf("expected failure report")
		}
		for _, chk := range report.Checks {
			if strings.Contains(chk.Detail, secret) || strings.Contains(chk.Hint, secret) {
				t.Fatalf("secret leaked in doctor check: %+v", chk)
			}
		}
	})
}

func TestRenderClientConfig(t *testing.T) {
	raw, err := RenderClientConfig(ClientConfigSpec{
		ControlEndpoint:   "https://orchestra.chefgroep.online",
		TelemetryEndpoint: "https://telemetry.chefgroep.online",
		ReadOnly:          true,
	})
	if err != nil {
		t.Fatalf("RenderClientConfig: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid json: %v\n%s", err, string(raw))
	}
	servers := doc["mcpServers"].(map[string]any)
	entry := servers["smart-load-orchestra"].(map[string]any)
	if entry["command"] != "chef-cli" {
		t.Fatalf("command = %v, want chef-cli", entry["command"])
	}
	args := entry["args"].([]any)
	if len(args) != 2 || args[0] != "mcp" || args[1] != "--read-only" {
		t.Fatalf("args = %v, want [mcp --read-only]", args)
	}
	env := entry["env"].(map[string]any)
	if env["CHEF_CONTROL_ENDPOINT"] != "https://orchestra.chefgroep.online" {
		t.Fatalf("CHEF_CONTROL_ENDPOINT = %v", env["CHEF_CONTROL_ENDPOINT"])
	}
	if env["CHEF_TELEMETRY_ENDPOINT"] != "https://telemetry.chefgroep.online" {
		t.Fatalf("CHEF_TELEMETRY_ENDPOINT = %v", env["CHEF_TELEMETRY_ENDPOINT"])
	}
	if _, hasTok := env["CHEF_AUTH_TOKEN"]; hasTok {
		t.Fatalf("config snippet must never embed CHEF_AUTH_TOKEN")
	}
}

func TestRunCLIMCP(t *testing.T) {
	validate := func(_, raw string) (string, error) {
		if !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
			return "", errors.New("invalid url")
		}
		return strings.TrimRight(raw, "/"), nil
	}
	baseCfg := func(args []string, stdin string, reqFn RequestFunc) (CLIMCPConfig, *bytes.Buffer, *bytes.Buffer) {
		var stdout, stderr bytes.Buffer
		return CLIMCPConfig{
			Args:             args,
			Stdin:            strings.NewReader(stdin),
			Stdout:           &stdout,
			Stderr:           &stderr,
			Version:          "1.0.0",
			ControlEnvName:   "TEST_MCP_CONTROL_ENDPOINT",
			TelemetryEnvName: "TEST_MCP_TELEMETRY_ENDPOINT",
			ValidateEndpoint: validate,
			NewRequestFunc: func(context.Context, string, string) (RequestFunc, error) {
				return reqFn, nil
			},
		}, &stdout, &stderr
	}

	t.Run("help returns nil", func(t *testing.T) {
		cfg, _, _ := baseCfg([]string{"--help"}, "", nil)
		if err := RunCLIMCP(context.Background(), cfg); err != nil {
			t.Fatalf("RunCLIMCP --help: %v", err)
		}
	})

	t.Run("rejects positional args and conflicting flags", func(t *testing.T) {
		cfg, _, _ := baseCfg([]string{"extra"}, "", nil)
		if err := RunCLIMCP(context.Background(), cfg); err == nil {
			t.Fatal("expected error for positional args")
		}
		cfg2, _, _ := baseCfg([]string{"--doctor", "--print-config"}, "", nil)
		if err := RunCLIMCP(context.Background(), cfg2); err == nil {
			t.Fatal("expected error for --doctor + --print-config")
		}
	})

	t.Run("print-config validates endpoints and writes JSON", func(t *testing.T) {
		cfg, stdout, _ := baseCfg([]string{"--print-config", "--read-only", "--endpoint", "https://orchestra.example/", "--telemetry-endpoint", "https://telemetry.example/"}, "", nil)
		if err := RunCLIMCP(context.Background(), cfg); err != nil {
			t.Fatalf("print-config: %v", err)
		}
		if !strings.Contains(stdout.String(), `"--read-only"`) {
			t.Fatalf("unexpected print-config output: %s", stdout.String())
		}
		badCfg, _, _ := baseCfg([]string{"--print-config", "--endpoint", "not-a-url"}, "", nil)
		if err := RunCLIMCP(context.Background(), badCfg); err == nil {
			t.Fatal("expected invalid endpoint error")
		}
	})

	t.Run("doctor pass and fail", func(t *testing.T) {
		okFn := func(_ context.Context, req APIRequest) (APIResponse, error) {
			if req.Plane == PlaneControl {
				return APIResponse{StatusCode: http.StatusOK, Body: []byte(`{"subject":"op","scopes":["control:read"]}`)}, nil
			}
			return APIResponse{StatusCode: http.StatusOK, Body: []byte(`{"queued_jobs":0}`)}, nil
		}
		cfg, stdout, _ := baseCfg([]string{"--doctor", "--endpoint", "https://orchestra.example"}, "", okFn)
		if err := RunCLIMCP(context.Background(), cfg); err != nil {
			t.Fatalf("doctor ok: %v (stdout=%s)", err, stdout.String())
		}

		failFn := func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusUnauthorized}, nil
		}
		cfgFail, _, _ := baseCfg([]string{"--doctor", "--endpoint", "https://orchestra.example"}, "", failFn)
		if err := RunCLIMCP(context.Background(), cfgFail); !errors.Is(err, ErrDoctorFailed) {
			t.Fatalf("doctor fail err = %v, want ErrDoctorFailed", err)
		}
	})

	t.Run("stdio read-only session", func(t *testing.T) {
		reqFn := func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{StatusCode: http.StatusOK, Body: []byte(`{"subject":"op"}`)}, nil
		}
		cfg, stdout, _ := baseCfg([]string{"--read-only", "--endpoint", "https://orchestra.example"}, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n", reqFn)
		if err := RunCLIMCP(context.Background(), cfg); err != nil {
			t.Fatalf("stdio: %v", err)
		}
		if !strings.Contains(stdout.String(), `"id":1`) {
			t.Fatalf("unexpected stdio stdout: %s", stdout.String())
		}
	})
}

func TestDoctorCheckFromHTTPProblemDetailAndScopeHints(t *testing.T) {
	longProblem := []byte(`{"type":"https://orchestra.chefgroep.online/problems/forbidden","title":"Forbidden","status":403,"instance":"/v1/telemetry/overview","detail":"missing required telemetry read scope"}`)
	if len(longProblem) <= 120 {
		t.Fatalf("expected test problem body > 120 bytes, got %d", len(longProblem))
	}

	telCheck := doctorCheckFromHTTP("telemetry_overview", http.StatusForbidden, longProblem)
	if telCheck.Detail != "missing required telemetry read scope" {
		t.Fatalf("telemetry detail = %q, want extracted JSON detail", telCheck.Detail)
	}
	if strings.Contains(telCheck.Hint, "control:read") || !strings.Contains(telCheck.Hint, "telemetry") {
		t.Fatalf("telemetry 403 hint = %q, want telemetry-specific hint", telCheck.Hint)
	}

	ctrlCheck := doctorCheckFromHTTP("control_whoami", http.StatusForbidden, longProblem)
	if !strings.Contains(ctrlCheck.Hint, "control") {
		t.Fatalf("control 403 hint = %q, want control-plane hint", ctrlCheck.Hint)
	}
}

func TestResolveCLIEndpointsFallbackPrecedence(t *testing.T) {
	t.Setenv("TEST_MCP_CONTROL", "")
	t.Setenv("TEST_MCP_TELEMETRY", "")
	cfg := CLIMCPConfig{
		ControlEnvName:   "TEST_MCP_CONTROL",
		TelemetryEnvName: "TEST_MCP_TELEMETRY",
		ValidateEndpoint: func(_, raw string) (string, error) { return strings.TrimRight(raw, "/"), nil },
		FallbackEndpoints: func() (string, string, error) {
			return "https://ctx-ctrl.internal", "https://ctx-tel.internal", nil
		},
	}

	ctrl, tel, err := resolveCLIEndpoints(cfg, "", "")
	if err != nil || ctrl != "https://ctx-ctrl.internal" || tel != "https://ctx-tel.internal" {
		t.Fatalf("context fallback = %q, %q, %v", ctrl, tel, err)
	}

	t.Setenv("TEST_MCP_CONTROL", "https://env-ctrl.internal")
	ctrl, tel, err = resolveCLIEndpoints(cfg, "", "")
	if err != nil || ctrl != "https://env-ctrl.internal" || tel != "https://env-ctrl.internal" {
		t.Fatalf("env override = %q, %q, %v", ctrl, tel, err)
	}

	ctrl, tel, err = resolveCLIEndpoints(cfg, "https://flag-ctrl.internal", "https://flag-tel.internal")
	if err != nil || ctrl != "https://flag-ctrl.internal" || tel != "https://flag-tel.internal" {
		t.Fatalf("flag override = %q, %q, %v", ctrl, tel, err)
	}
}
