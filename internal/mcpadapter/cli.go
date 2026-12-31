package mcpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

// ClientConfigOptions configures RenderClientConfig output.
type ClientConfigOptions struct {
	Binary            string
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadOnly          bool
}

// DoctorConfig configures RunDoctor preflight checks.
type DoctorConfig struct {
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadOnly          bool
	TokenSource       auth.TokenSource
	RequestFn         RequestFunc
}

// DoctorCheck records the outcome of one preflight diagnostic check.
type DoctorCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
	Hint   string `json:"hint,omitempty"`
}

// DoctorReport summarizes MCP endpoint, credential, and plane readiness checks.
type DoctorReport struct {
	OK                bool          `json:"ok"`
	ReadOnly          bool          `json:"read_only"`
	ControlEndpoint   string        `json:"control_endpoint"`
	TelemetryEndpoint string        `json:"telemetry_endpoint,omitempty"`
	Subject           string        `json:"subject,omitempty"`
	Scopes            []string      `json:"scopes,omitempty"`
	Checks            []DoctorCheck `json:"checks"`
}

// CLIRunConfig configures chef-cli mcp execution modes.
type CLIRunConfig struct {
	Version           string
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadOnly          bool
	Doctor            bool
	PrintConfig       bool
	TokenSource       auth.TokenSource
	RequestFn         RequestFunc
	Stdin             io.Reader
	Stdout            io.Writer
}

// RenderClientConfig returns a formatted MCP host configuration snippet (never containing secrets).
func RenderClientConfig(opts ClientConfigOptions) ([]byte, error) {
	bin := strings.TrimSpace(opts.Binary)
	if bin == "" {
		bin = "chef-cli"
	}
	controlEP := strings.TrimSpace(opts.ControlEndpoint)
	if controlEP == "" {
		controlEP = "https://orchestra.chefgroep.online"
	}
	args := []string{"mcp"}
	if opts.ReadOnly {
		args = append(args, "--read-only")
	}
	env := map[string]string{
		"CHEF_CONTROL_ENDPOINT": controlEP,
	}
	telEP := strings.TrimSpace(opts.TelemetryEndpoint)
	if telEP != "" && telEP != controlEP {
		env["CHEF_TELEMETRY_ENDPOINT"] = telEP
	}
	doc := map[string]any{
		"mcpServers": map[string]any{
			"smart-load-orchestra": map[string]any{
				"command": bin,
				"args":    args,
				"env":     env,
			},
		},
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// RunDoctor verifies MCP endpoints, credentials, /v1/control/whoami, and /v1/telemetry/overview.
func RunDoctor(ctx context.Context, cfg DoctorConfig, stdout io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	report := DoctorReport{
		OK:                true,
		ReadOnly:          cfg.ReadOnly,
		ControlEndpoint:   strings.TrimSpace(cfg.ControlEndpoint),
		TelemetryEndpoint: strings.TrimSpace(cfg.TelemetryEndpoint),
		Checks:            make([]DoctorCheck, 0, 4),
	}

	if report.ControlEndpoint == "" {
		report.OK = false
		report.Checks = append(report.Checks, DoctorCheck{
			Name:   "endpoints",
			Status: "fail",
			Detail: "control endpoint is not configured",
			Hint:   "Set CHEF_CONTROL_ENDPOINT or pass --endpoint.",
		})
	} else {
		detail := "control=" + report.ControlEndpoint
		if report.TelemetryEndpoint != "" {
			detail += ", telemetry=" + report.TelemetryEndpoint
		}
		report.Checks = append(report.Checks, DoctorCheck{
			Name:   "endpoints",
			Status: "ok",
			Detail: detail,
		})
	}

	credCheck := checkDoctorCredentials(ctx, cfg.TokenSource)
	if credCheck.Status == "fail" {
		report.OK = false
	}
	report.Checks = append(report.Checks, credCheck)

	whoamiCheck, subject, scopes := checkDoctorWhoami(ctx, cfg.RequestFn)
	if whoamiCheck.Status == "fail" {
		report.OK = false
	}
	report.Subject = subject
	report.Scopes = scopes
	report.Checks = append(report.Checks, whoamiCheck)

	telCheck := checkDoctorTelemetry(ctx, report.TelemetryEndpoint, cfg.RequestFn)
	if telCheck.Status == "fail" {
		report.OK = false
	}
	report.Checks = append(report.Checks, telCheck)

	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if _, err := stdout.Write(append(raw, '\n')); err != nil {
		return err
	}
	if !report.OK {
		return errors.New("mcp doctor found one or more failing checks")
	}
	return nil
}

func checkDoctorCredentials(ctx context.Context, ts auth.TokenSource) DoctorCheck {
	if ts == nil {
		return DoctorCheck{
			Name:   "credentials",
			Status: "warn",
			Detail: "no credential source configured",
			Hint:   "Run 'chef-cli login' or set CHEF_AUTH_TOKEN / OAuth client credentials.",
		}
	}
	tok, err := ts.Token(ctx)
	if err != nil {
		return DoctorCheck{
			Name:   "credentials",
			Status: "fail",
			Detail: sanitizeErrorDetail(err.Error()),
			Hint:   defaultHintForCode(errCodeAuth),
		}
	}
	if strings.TrimSpace(tok) == "" {
		return DoctorCheck{
			Name:   "credentials",
			Status: "warn",
			Detail: "credential source returned an empty token",
			Hint:   "Run 'chef-cli login' or set CHEF_AUTH_TOKEN / OAuth client credentials.",
		}
	}
	return DoctorCheck{
		Name:   "credentials",
		Status: "ok",
		Detail: "credential acquired",
	}
}

func checkDoctorWhoami(ctx context.Context, reqFn RequestFunc) (DoctorCheck, string, []string) {
	if reqFn == nil {
		return DoctorCheck{
			Name:   "control_whoami",
			Status: "fail",
			Detail: "no backend request dispatcher configured",
		}, "", nil
	}
	resp, err := reqFn(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/whoami",
	})
	if err != nil {
		payload := classifyToolError(err)
		return DoctorCheck{
			Name:   "control_whoami",
			Status: "fail",
			Detail: fmt.Sprintf("%v", payload["detail"]),
			Hint:   fmt.Sprintf("%v", payload["hint"]),
		}, "", nil
	}
	if resp.StatusCode >= http.StatusBadRequest {
		hint := "Verify CHEF_CONTROL_ENDPOINT and server health."
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			hint = defaultHintForCode(errCodeAuth)
		}
		return DoctorCheck{
			Name:   "control_whoami",
			Status: "fail",
			Detail: fmt.Sprintf("HTTP %d from /v1/control/whoami", resp.StatusCode),
			Hint:   hint,
		}, "", nil
	}
	var identity struct {
		Subject string   `json:"subject"`
		Scopes  []string `json:"scopes"`
	}
	_ = json.Unmarshal(resp.Body, &identity)
	detail := "control plane reachable"
	if identity.Subject != "" {
		detail = fmt.Sprintf("authenticated as %s (%d scopes)", identity.Subject, len(identity.Scopes))
	}
	return DoctorCheck{
		Name:   "control_whoami",
		Status: "ok",
		Detail: detail,
	}, identity.Subject, identity.Scopes
}

func checkDoctorTelemetry(ctx context.Context, telemetryEP string, reqFn RequestFunc) DoctorCheck {
	if strings.TrimSpace(telemetryEP) == "" {
		return DoctorCheck{
			Name:   "telemetry_overview",
			Status: "warn",
			Detail: "telemetry endpoint is not configured",
			Hint:   defaultHintForCode(errCodeTelemetryUnavailable),
		}
	}
	if reqFn == nil {
		return DoctorCheck{
			Name:   "telemetry_overview",
			Status: "fail",
			Detail: "no backend request dispatcher configured",
		}
	}
	resp, err := reqFn(ctx, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   "/v1/telemetry/overview",
	})
	if err != nil {
		payload := classifyToolError(err)
		return DoctorCheck{
			Name:   "telemetry_overview",
			Status: "fail",
			Detail: fmt.Sprintf("%v", payload["detail"]),
			Hint:   fmt.Sprintf("%v", payload["hint"]),
		}
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return DoctorCheck{
			Name:   "telemetry_overview",
			Status: "fail",
			Detail: fmt.Sprintf("HTTP %d from /v1/telemetry/overview", resp.StatusCode),
			Hint:   defaultHintForCode(errCodeTelemetryUnavailable),
		}
	}
	return DoctorCheck{
		Name:   "telemetry_overview",
		Status: "ok",
		Detail: "telemetry plane reachable",
	}
}

// RunCLIMCP executes chef-cli mcp in print-config, doctor, or stdio server mode.
func RunCLIMCP(ctx context.Context, cfg CLIRunConfig) error {
	if cfg.Doctor && cfg.PrintConfig {
		return errors.New("--doctor and --print-config cannot be combined")
	}
	if cfg.PrintConfig {
		raw, err := RenderClientConfig(ClientConfigOptions{
			ControlEndpoint:   cfg.ControlEndpoint,
			TelemetryEndpoint: cfg.TelemetryEndpoint,
			ReadOnly:          cfg.ReadOnly,
		})
		if err != nil {
			return err
		}
		_, err = cfg.Stdout.Write(raw)
		return err
	}
	if cfg.Doctor {
		return RunDoctor(ctx, DoctorConfig{
			ControlEndpoint:   cfg.ControlEndpoint,
			TelemetryEndpoint: cfg.TelemetryEndpoint,
			ReadOnly:          cfg.ReadOnly,
			TokenSource:       cfg.TokenSource,
			RequestFn:         cfg.RequestFn,
		}, cfg.Stdout)
	}
	return NewServer(ServerConfig{
		Version:          cfg.Version,
		DefaultRequestFn: cfg.RequestFn,
		ReadOnly:         cfg.ReadOnly,
	}).ServeStdio(ctx, cfg.Stdin, cfg.Stdout)
}
