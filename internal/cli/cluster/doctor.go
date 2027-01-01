package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// AuthStatusSummary is the non-secret summary returned by the CLI auth status
// probe for top-level doctor diagnostics.
type AuthStatusSummary struct {
	Source        string
	Authenticated bool
	Backend       string
	Issuer        string
	TokenType     string
	DPoPEnabled   bool
	Error         string
	Hint          string
}

// DoctorDeps injects CLI-owned transport, auth, and redaction helpers into
// the top-level `chef-cli doctor` command.
type DoctorDeps struct {
	Version          string
	ControlEnvName   string
	TelemetryEnvName string
	CheckAuth        func(ctx context.Context, issuer, storeMode, credFile string, allowFileStore bool) AuthStatusSummary
	NewRequestFunc   func(ctx context.Context, controlEP, telemetryEP string) (mcpadapter.RequestFunc, error)
	Redact           func(string) string
}

// CLIDoctorReport is the structured diagnostic report emitted by `chef-cli doctor`.
type CLIDoctorReport struct {
	OK                bool                     `json:"ok"`
	Context           string                   `json:"context,omitempty"`
	ContextSource     string                   `json:"context_source,omitempty"`
	ControlEndpoint   string                   `json:"control_endpoint,omitempty"`
	TelemetryEndpoint string                   `json:"telemetry_endpoint,omitempty"`
	Issuer            string                   `json:"issuer,omitempty"`
	Checks            []mcpadapter.DoctorCheck `json:"checks"`
}

// DoctorCommand returns the chef-cli command handler for top-level `chef-cli doctor`.
func DoctorCommand(deps DoctorDeps) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		return runDoctorCmd(ctx, deps, args, stdout, stderr)
	}
}

func runDoctorCmd(ctx context.Context, deps DoctorDeps, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("doctor", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpointFlag := fs.String("endpoint", "", "control plane base URL (env "+deps.ControlEnvName+")")
	telemetryFlag := fs.String("telemetry-endpoint", "", "telemetry plane base URL (env "+deps.TelemetryEnvName+")")
	contextFlag := fs.String("context", "", "named cluster context to inspect without mutating current_context (env "+EnvContext+")")
	issuerFlag := fs.String("issuer", "", "OAuth 2.1 issuer URL override (env "+auth.EnvAuthIssuer+")")
	storeMode := fs.String("credential-store", "", "credential store backend: auto, keychain, or file (env "+auth.EnvAuthCredentialStore+")")
	allowFileStore := fs.Bool("allow-file-store", false, "explicitly allow 0600 file fallback on headless hosts")
	credFile := fs.String("credential-file", "", "override file path when using the file credential store (env "+auth.EnvAuthCredentialFile+")")
	asJSON := fs.Bool("json", false, "emit doctor report as JSON (never prints tokens)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("doctor does not accept positional arguments: %v", fs.Args())
	}

	if strings.TrimSpace(*contextFlag) != "" {
		restore := SetContextOverride(*contextFlag)
		defer restore()
	}

	report := evaluateDoctor(ctx, deps, doctorFlags{
		endpoint:       *endpointFlag,
		telemetry:      *telemetryFlag,
		contextName:    *contextFlag,
		issuer:         *issuerFlag,
		storeMode:      *storeMode,
		allowFileStore: *allowFileStore,
		credFile:       *credFile,
	})
	redactDoctorReport(&report, deps.Redact)

	if *asJSON {
		if err := writeJSON(stdout, report); err != nil {
			return err
		}
	} else {
		if err := writeDoctorText(stdout, report); err != nil {
			return err
		}
	}
	if !report.OK {
		return mcpadapter.ErrDoctorFailed
	}
	return nil
}

type doctorFlags struct {
	endpoint       string
	telemetry      string
	contextName    string
	issuer         string
	storeMode      string
	allowFileStore bool
	credFile       string
}

func evaluateDoctor(ctx context.Context, deps DoctorDeps, fl doctorFlags) CLIDoctorReport {
	report := CLIDoctorReport{
		OK:     true,
		Checks: make([]mcpadapter.DoctorCheck, 0, 5),
	}

	active, ctxErr := ResolveActiveContext(fl.contextName)
	controlEP, ctrlErr := ResolveControlEndpoint(fl.endpoint, deps.ControlEnvName)
	telemetryEP, _, telErr := ResolveTelemetryEndpoint(fl.telemetry, deps.TelemetryEnvName, deps.ControlEnvName)
	if active != nil {
		report.Context = active.Name
		report.ContextSource = active.Source
	}
	if ctrlErr == nil {
		report.ControlEndpoint = controlEP
	}
	if telErr == nil {
		report.TelemetryEndpoint = telemetryEP
	}

	ctxCheck := buildContextCheck(active, ctxErr, controlEP, ctrlErr)
	appendDoctorCheck(&report, ctxCheck)

	var disc *DiscoveryResult
	if controlEP != "" {
		var discCheck mcpadapter.DoctorCheck
		disc, discCheck = runDiscoveryCheck(ctx, deps.Version, controlEP)
		appendDoctorCheck(&report, discCheck)
	}

	issuer := resolveDoctorIssuer(fl.issuer, fl.contextName, disc)
	report.Issuer = issuer

	if deps.CheckAuth != nil {
		authSummary := deps.CheckAuth(ctx, issuer, fl.storeMode, fl.credFile, fl.allowFileStore)
		appendDoctorCheck(&report, buildAuthSessionCheck(authSummary))
	}

	if controlEP != "" && deps.NewRequestFunc != nil {
		reqFn, err := deps.NewRequestFunc(ctx, controlEP, telemetryEP)
		if err != nil {
			appendDoctorCheck(&report, mcpadapter.DoctorCheck{
				Name:   "control_whoami",
				OK:     false,
				Code:   "auth_error",
				Detail: err.Error(),
				Hint:   "Check authentication configuration or re-run 'chef-cli login --endpoint <url>'.",
			})
		} else {
			mcpReport := mcpadapter.RunDoctor(ctx, mcpadapter.DoctorConfig{
				ControlEndpoint:   controlEP,
				TelemetryEndpoint: telemetryEP,
				RequestFn:         reqFn,
			})
			for _, chk := range mcpReport.Checks {
				appendDoctorCheck(&report, chk)
			}
		}
	}

	return report
}

func appendDoctorCheck(report *CLIDoctorReport, chk mcpadapter.DoctorCheck) {
	report.Checks = append(report.Checks, chk)
	if !chk.OK {
		report.OK = false
	}
}

func buildContextCheck(active *ResolvedContext, ctxErr error, controlEP string, ctrlErr error) mcpadapter.DoctorCheck {
	if ctxErr != nil {
		return mcpadapter.DoctorCheck{
			Name:   "context",
			OK:     false,
			Code:   "context_error",
			Detail: ctxErr.Error(),
			Hint:   "Run 'chef-cli context list' to inspect saved contexts or 'chef-cli login --endpoint <url>' to create one.",
		}
	}
	if active != nil {
		return mcpadapter.DoctorCheck{
			Name:   "context",
			OK:     true,
			Detail: fmt.Sprintf("active context %q (%s) -> %s", active.Name, active.Source, active.Profile.ControlEndpoint),
		}
	}
	if ctrlErr == nil && controlEP != "" {
		return mcpadapter.DoctorCheck{
			Name:   "context",
			OK:     true,
			Detail: fmt.Sprintf("using explicit control endpoint %s (no saved context)", controlEP),
		}
	}
	return mcpadapter.DoctorCheck{
		Name:   "context",
		OK:     false,
		Code:   "context_missing",
		Detail: "no active cluster context or control endpoint configured",
		Hint:   "Run 'chef-cli login --endpoint <url>' or 'chef-cli context set <name> --endpoint <url> --use'.",
	}
}

func runDiscoveryCheck(ctx context.Context, version, controlEP string) (*DiscoveryResult, mcpadapter.DoctorCheck) {
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = "dev"
	}
	client, err := httpclient.New("cli", ver)
	if err != nil {
		return nil, mcpadapter.DoctorCheck{
			Name:   "oauth_discovery",
			OK:     false,
			Code:   "discovery_error",
			Detail: err.Error(),
			Hint:   "Verify CLI HTTP client configuration.",
		}
	}
	disc, err := DiscoverProtectedResourceMetadata(ctx, client, controlEP)
	if err != nil {
		return nil, mcpadapter.DoctorCheck{
			Name:   "oauth_discovery",
			OK:     false,
			Code:   "discovery_error",
			Detail: err.Error(),
			Hint:   "Verify the control endpoint serves RFC 9728 metadata at /.well-known/oauth-protected-resource.",
		}
	}
	return disc, mcpadapter.DoctorCheck{
		Name:   "oauth_discovery",
		OK:     true,
		Detail: fmt.Sprintf("issuer=%s resource=%s", disc.Issuer, disc.Resource),
	}
}

func resolveDoctorIssuer(issuerFlag, contextName string, disc *DiscoveryResult) string {
	if v := strings.TrimSpace(issuerFlag); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthIssuer)); v != "" {
		return strings.TrimRight(v, "/")
	}
	if active, err := ResolveActiveContext(contextName); err == nil && active != nil && active.Profile.Issuer != "" {
		return strings.TrimRight(active.Profile.Issuer, "/")
	}
	if disc != nil && disc.Issuer != "" {
		return disc.Issuer
	}
	return auth.DefaultAuthIssuer
}

func buildAuthSessionCheck(summary AuthStatusSummary) mcpadapter.DoctorCheck {
	if summary.Authenticated {
		detail := fmt.Sprintf("authenticated via %s", summary.Source)
		if summary.Backend != "" {
			detail += fmt.Sprintf(" (%s)", summary.Backend)
		}
		if summary.TokenType != "" {
			detail += fmt.Sprintf(", token_type=%s", summary.TokenType)
		}
		return mcpadapter.DoctorCheck{
			Name:   "auth_session",
			OK:     true,
			Detail: detail,
		}
	}
	detail := summary.Error
	if detail == "" {
		detail = fmt.Sprintf("no active credentials (%s)", summary.Source)
	}
	hint := summary.Hint
	if hint == "" {
		hint = "Run 'chef-cli login --endpoint <url>' to authenticate."
	}
	return mcpadapter.DoctorCheck{
		Name:   "auth_session",
		OK:     false,
		Code:   "auth_error",
		Detail: detail,
		Hint:   hint,
	}
}

func redactDoctorReport(report *CLIDoctorReport, redact func(string) string) {
	if redact == nil {
		return
	}
	for i := range report.Checks {
		report.Checks[i].Detail = redact(report.Checks[i].Detail)
		report.Checks[i].Hint = redact(report.Checks[i].Hint)
	}
}

func writeDoctorText(w io.Writer, report CLIDoctorReport) error {
	if report.Context != "" {
		if _, err := fmt.Fprintf(w, "context: %s (%s)\n", report.Context, report.ContextSource); err != nil {
			return err
		}
	}
	if report.ControlEndpoint != "" {
		if _, err := fmt.Fprintf(w, "control_endpoint: %s\n", report.ControlEndpoint); err != nil {
			return err
		}
	}
	if report.TelemetryEndpoint != "" {
		if _, err := fmt.Fprintf(w, "telemetry_endpoint: %s\n", report.TelemetryEndpoint); err != nil {
			return err
		}
	}
	if report.Issuer != "" {
		if _, err := fmt.Fprintf(w, "issuer: %s\n", report.Issuer); err != nil {
			return err
		}
	}
	for _, chk := range report.Checks {
		status := "PASS"
		if !chk.OK {
			status = "FAIL"
		}
		if _, err := fmt.Fprintf(w, "[%s] %s: %s\n", status, chk.Name, chk.Detail); err != nil {
			return err
		}
		if chk.Hint != "" && !chk.OK {
			if _, err := fmt.Fprintf(w, "       hint: %s\n", chk.Hint); err != nil {
				return err
			}
		}
	}
	return nil
}
