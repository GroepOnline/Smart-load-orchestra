package mcpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

// ErrDoctorFailed is returned by RunCLIMCP when --doctor checks fail after
// printing the JSON diagnostic report to stdout.
var ErrDoctorFailed = errors.New("mcp doctor checks failed")

// CLIMCPConfig injects CLI-owned endpoint validation and transport builders
// into the reusable RunCLIMCP entry point.
type CLIMCPConfig struct {
	Args              []string
	Stdin             io.Reader
	Stdout            io.Writer
	Stderr            io.Writer
	Version           string
	ControlEnvName    string
	TelemetryEnvName  string
	ValidateEndpoint  func(kind, raw string) (string, error)
	FallbackEndpoints func() (controlEP, telemetryEP string, err error)
	NewRequestFunc    func(ctx context.Context, controlEP, telemetryEP string) (RequestFunc, error)
}

// RunCLIMCP parses chef-cli mcp flags and executes --print-config, --doctor,
// or the stdio MCP server.
func RunCLIMCP(ctx context.Context, cfg CLIMCPConfig) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(cfg.Stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+cfg.ControlEnvName+")")
	telemetryEndpoint := fs.String("telemetry-endpoint", "", "telemetry plane base URL (env "+cfg.TelemetryEnvName+"; falls back to control endpoint)")
	readOnly := fs.Bool("read-only", false, "expose only read-only MCP tools and reject mutating or approval calls")
	doctor := fs.Bool("doctor", false, "verify endpoints, credentials, /v1/control/whoami, and telemetry reachability then exit")
	printConfig := fs.Bool("print-config", false, "print an MCP client configuration JSON snippet and exit")
	if err := fs.Parse(cfg.Args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("mcp does not accept positional arguments: %v", fs.Args())
	}
	if *doctor && *printConfig {
		return errors.New("--doctor and --print-config cannot be combined")
	}
	if *printConfig {
		return runPrintConfig(cfg, *endpoint, *telemetryEndpoint, *readOnly)
	}
	controlEP, telemetryEP, err := resolveCLIEndpoints(cfg, *endpoint, *telemetryEndpoint)
	if err != nil {
		return err
	}
	reqFn, err := cfg.NewRequestFunc(ctx, controlEP, telemetryEP)
	if err != nil {
		return err
	}
	if *doctor {
		report := RunDoctor(ctx, DoctorConfig{
			ControlEndpoint:   controlEP,
			TelemetryEndpoint: telemetryEP,
			ReadOnly:          *readOnly,
			RequestFn:         reqFn,
		})
		out, marshalErr := json.MarshalIndent(report, "", "  ")
		if marshalErr != nil {
			return marshalErr
		}
		if err := writeJSONLine(cfg.Stdout, out); err != nil {
			return err
		}
		if !report.OK {
			return ErrDoctorFailed
		}
		return nil
	}
	srv := NewServer(ServerConfig{
		Version:          cfg.Version,
		DefaultRequestFn: reqFn,
		ReadOnly:         *readOnly,
	})
	return srv.ServeStdio(ctx, cfg.Stdin, cfg.Stdout)
}

func resolveCLIEndpoints(cfg CLIMCPConfig, controlFlag, telemetryFlag string) (string, string, error) {
	rawControl := strings.TrimSpace(controlFlag)
	controlFromExplicit := rawControl != ""
	if rawControl == "" {
		rawControl = strings.TrimSpace(os.Getenv(cfg.ControlEnvName))
		controlFromExplicit = rawControl != ""
	}
	rawTelemetry := strings.TrimSpace(telemetryFlag)
	if rawTelemetry == "" {
		rawTelemetry = strings.TrimSpace(os.Getenv(cfg.TelemetryEnvName))
	}
	if !controlFromExplicit && cfg.FallbackEndpoints != nil {
		fbControl, fbTelemetry, err := cfg.FallbackEndpoints()
		if err != nil {
			return "", "", err
		}
		rawControl = strings.TrimSpace(fbControl)
		if rawTelemetry == "" {
			rawTelemetry = strings.TrimSpace(fbTelemetry)
		}
	}
	if rawControl == "" {
		return "", "", fmt.Errorf("no control endpoint: pass --endpoint or set %s", cfg.ControlEnvName)
	}
	controlEP, err := cfg.ValidateEndpoint("control", rawControl)
	if err != nil {
		return "", "", err
	}
	telemetryEP := controlEP
	if rawTelemetry != "" {
		telemetryEP, err = cfg.ValidateEndpoint("telemetry", rawTelemetry)
		if err != nil {
			return "", "", err
		}
	}
	return controlEP, telemetryEP, nil
}

func runPrintConfig(cfg CLIMCPConfig, controlFlag, telemetryFlag string, readOnly bool) error {
	rawControl := strings.TrimSpace(controlFlag)
	controlFromExplicit := rawControl != ""
	if rawControl == "" {
		rawControl = strings.TrimSpace(os.Getenv(cfg.ControlEnvName))
		controlFromExplicit = rawControl != ""
	}
	rawTelemetry := strings.TrimSpace(telemetryFlag)
	if rawTelemetry == "" {
		rawTelemetry = strings.TrimSpace(os.Getenv(cfg.TelemetryEnvName))
	}
	if !controlFromExplicit && cfg.FallbackEndpoints != nil {
		fbControl, fbTelemetry, err := cfg.FallbackEndpoints()
		if err != nil {
			return err
		}
		rawControl = strings.TrimSpace(fbControl)
		if rawTelemetry == "" {
			rawTelemetry = strings.TrimSpace(fbTelemetry)
		}
	}
	controlEP := ""
	if rawControl != "" {
		var err error
		controlEP, err = cfg.ValidateEndpoint("control", rawControl)
		if err != nil {
			return err
		}
	}
	telemetryEP := ""
	if rawTelemetry != "" {
		var err error
		telemetryEP, err = cfg.ValidateEndpoint("telemetry", rawTelemetry)
		if err != nil {
			return err
		}
	}
	snippet, err := RenderClientConfig(ClientConfigSpec{
		ControlEndpoint:   controlEP,
		TelemetryEndpoint: telemetryEP,
		ReadOnly:          readOnly,
	})
	if err != nil {
		return err
	}
	return writeJSONLine(cfg.Stdout, snippet)
}

func writeJSONLine(w io.Writer, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	if !bytes.HasSuffix(body, []byte("\n")) {
		_, err := fmt.Fprintln(w)
		return err
	}
	return nil
}

// DoctorConfig configures an MCP preflight diagnostic check.
type DoctorConfig struct {
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadOnly          bool
	RequestFn         RequestFunc
}

// DoctorCheck records the outcome of one preflight check.
type DoctorCheck struct {
	Name       string   `json:"name"`
	OK         bool     `json:"ok"`
	StatusCode int      `json:"status_code,omitempty"`
	Code       string   `json:"code,omitempty"`
	Detail     string   `json:"detail,omitempty"`
	Hint       string   `json:"hint,omitempty"`
	Subject    string   `json:"subject,omitempty"`
	Scopes     []string `json:"scopes,omitempty"`
}

// DoctorReport summarizes MCP endpoint, credential, and reachability checks.
type DoctorReport struct {
	OK                bool          `json:"ok"`
	ReadOnly          bool          `json:"read_only"`
	ControlEndpoint   string        `json:"control_endpoint"`
	TelemetryEndpoint string        `json:"telemetry_endpoint,omitempty"`
	Checks            []DoctorCheck `json:"checks"`
}

// RunDoctor verifies control endpoint, authentication (/v1/control/whoami),
// and telemetry endpoint reachability without printing raw credentials.
func RunDoctor(ctx context.Context, cfg DoctorConfig) DoctorReport {
	if ctx == nil {
		ctx = context.Background()
	}
	report := DoctorReport{
		OK:                true,
		ReadOnly:          cfg.ReadOnly,
		ControlEndpoint:   strings.TrimSpace(cfg.ControlEndpoint),
		TelemetryEndpoint: strings.TrimSpace(cfg.TelemetryEndpoint),
		Checks:            make([]DoctorCheck, 0, 3),
	}
	if cfg.RequestFn == nil {
		report.OK = false
		report.Checks = append(report.Checks, DoctorCheck{
			Name:   "dispatcher",
			OK:     false,
			Code:   errCodeToolError,
			Detail: "no backend request dispatcher configured",
			Hint:   "Provide a valid HTTP client and control endpoint.",
		})
		return report
	}

	whoamiCheck := runWhoamiCheck(ctx, cfg.RequestFn)
	report.Checks = append(report.Checks, whoamiCheck)
	if !whoamiCheck.OK {
		report.OK = false
	}

	telemetryCheck := runTelemetryCheck(ctx, cfg.RequestFn, report.TelemetryEndpoint)
	report.Checks = append(report.Checks, telemetryCheck)
	if !telemetryCheck.OK {
		report.OK = false
	}

	return report
}

func runWhoamiCheck(ctx context.Context, do RequestFunc) DoctorCheck {
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/whoami",
	})
	if err != nil {
		return doctorCheckFromError("control_whoami", err)
	}
	if resp.StatusCode != http.StatusOK {
		return doctorCheckFromHTTP("control_whoami", resp.StatusCode, resp.Body)
	}
	var identity struct {
		Subject string   `json:"subject"`
		Scopes  []string `json:"scopes"`
	}
	if jsonErr := json.Unmarshal(resp.Body, &identity); jsonErr != nil {
		return DoctorCheck{
			Name:       "control_whoami",
			OK:         false,
			StatusCode: resp.StatusCode,
			Code:       errCodeToolError,
			Detail:     "invalid JSON returned from /v1/control/whoami",
			Hint:       "Verify CHEF_CONTROL_ENDPOINT points to an Orchestra Control Plane API.",
		}
	}
	return DoctorCheck{
		Name:       "control_whoami",
		OK:         true,
		StatusCode: resp.StatusCode,
		Detail:     "authenticated control-plane identity verified",
		Subject:    identity.Subject,
		Scopes:     identity.Scopes,
	}
}

func runTelemetryCheck(ctx context.Context, do RequestFunc, telemetryEndpoint string) DoctorCheck {
	if telemetryEndpoint == "" {
		return DoctorCheck{
			Name:   "telemetry_overview",
			OK:     false,
			Code:   errCodeTelemetryUnavailable,
			Detail: "telemetry endpoint is not configured",
			Hint:   hintForErrorCode(errCodeTelemetryUnavailable),
		}
	}
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   "/v1/telemetry/overview",
	})
	if err != nil {
		return doctorCheckFromError("telemetry_overview", err)
	}
	if resp.StatusCode != http.StatusOK {
		return doctorCheckFromHTTP("telemetry_overview", resp.StatusCode, resp.Body)
	}
	return DoctorCheck{
		Name:       "telemetry_overview",
		OK:         true,
		StatusCode: resp.StatusCode,
		Detail:     "telemetry plane overview reachable",
	}
}

func doctorCheckFromError(name string, err error) DoctorCheck {
	payload := classifyToolError(err)
	code, _ := payload["code"].(string)
	detail, _ := payload["detail"].(string)
	hint, _ := payload["hint"].(string)
	return DoctorCheck{
		Name:   name,
		OK:     false,
		Code:   code,
		Detail: detail,
		Hint:   hint,
	}
}

func doctorCheckFromHTTP(name string, status int, body []byte) DoctorCheck {
	code := errCodeToolError
	hint := "Inspect server status and endpoint configuration."
	switch status {
	case http.StatusUnauthorized:
		code = errCodeAuthError
		hint = hintForErrorCode(errCodeAuthError)
	case http.StatusForbidden:
		code = "insufficient_scope"
		if name == "telemetry_overview" {
			hint = "Verify the token includes the required read scope for the telemetry plane."
		} else {
			hint = "Verify the token includes the required read scope for the control plane."
		}
	case http.StatusServiceUnavailable:
		if name == "telemetry_overview" {
			code = errCodeTelemetryUnavailable
			hint = hintForErrorCode(errCodeTelemetryUnavailable)
		}
	}
	detail := fmt.Sprintf("HTTP %d %s", status, http.StatusText(status))
	var problemDoc map[string]any
	if len(body) > 0 && json.Unmarshal(body, &problemDoc) == nil {
		if d, ok := problemDoc["detail"].(string); ok {
			if sanitized := sanitizeErrorDetail(d); sanitized != "" {
				detail = sanitized
			}
		}
	}
	return DoctorCheck{
		Name:       name,
		OK:         false,
		StatusCode: status,
		Code:       code,
		Detail:     detail,
		Hint:       hint,
	}
}

// ClientConfigSpec configures the MCP host JSON snippet rendered by RenderClientConfig.
type ClientConfigSpec struct {
	ServerName        string
	Command           string
	ControlEndpoint   string
	TelemetryEndpoint string
	ReadOnly          bool
}

// RenderClientConfig returns a formatted MCP client configuration JSON snippet
// compatible with standard mcpServers host configs without embedding secrets.
func RenderClientConfig(spec ClientConfigSpec) ([]byte, error) {
	name := strings.TrimSpace(spec.ServerName)
	if name == "" {
		name = "smart-load-orchestra"
	}
	cmd := strings.TrimSpace(spec.Command)
	if cmd == "" {
		cmd = "chef-cli"
	}
	args := []string{"mcp"}
	if spec.ReadOnly {
		args = append(args, "--read-only")
	}
	env := map[string]string{}
	controlEP := strings.TrimSpace(spec.ControlEndpoint)
	if controlEP != "" {
		env["CHEF_CONTROL_ENDPOINT"] = controlEP
	}
	telemetryEP := strings.TrimSpace(spec.TelemetryEndpoint)
	if telemetryEP != "" && telemetryEP != controlEP {
		env["CHEF_TELEMETRY_ENDPOINT"] = telemetryEP
	}
	entry := map[string]any{
		"command": cmd,
		"args":    args,
	}
	if len(env) > 0 {
		entry["env"] = env
	}
	doc := map[string]any{
		"mcpServers": map[string]any{
			name: entry,
		},
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}
