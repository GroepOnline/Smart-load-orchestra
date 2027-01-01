// Command chef-cli is the headless, API-first control client for the
// Smart Workload Orchestrator (SPEC v2.4 A6.2). Every outbound request goes
// through internal/httpclient so the mandatory User-Agent header is always
// present, and mutations use the contract ETag preconditions.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"runtime/debug"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	cliilb "github.com/GroepOnline/Smart-load-orchestra/internal/cli/ilb"
	clionboard "github.com/GroepOnline/Smart-load-orchestra/internal/cli/onboard"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// version is the binary version reported to the control plane. Release
// builds override it with -ldflags "-X main.version=<semver>".
var version = "dev"

const (
	envControlEndpoint   = "CHEF_CONTROL_ENDPOINT"
	envTelemetryEndpoint = "CHEF_TELEMETRY_ENDPOINT"
	envAuthToken         = "CHEF_AUTH_TOKEN" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	whoamiPath           = "/v1/control/whoami"
	componentName        = "chef-cli"
	maxResponseBytes     = 8 << 20
)

// versionToken mirrors the User-Agent token rule enforced by
// internal/httpclient.New; cliVersion only returns values that satisfy it.
var versionToken = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)

type commandFunc func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

var commands = map[string]commandFunc{
	"version":             versionCmd,
	"login":               loginCmd,
	"logout":              logoutCmd,
	"auth":                authCmd,
	"context":             cluster.Command(),
	"doctor":              doctorCmd,
	"onboard":             clionboard.Command(resolveEndpoint, apiDo),
	"whoami":              whoamiCmd,
	"apply":               applyCmd,
	"validate":            validateCmd,
	"validate-bootstrap":  validateBootstrapCmd,
	"migrate-config":      migrateConfigCmd,
	"import-ci-runners":   importCIRunnersCmd,
	"insight":             insightCmd,
	"register-toolchains": registerToolchainsCmd,
	"health":              fixedGetCmd("/healthz"),
	"ready":               fixedGetCmd("/readyz"),
	"job":                 jobCmd,
	"schedule":            scheduleCmd,
	"event-trigger":       eventTriggerCmd,
	"attempt":             telemetryIDGetCmd("attempt", "/v1/telemetry/attempts/{id}"),
	"system":              systemCmd,
	"enrollment":          enrollmentCmd,
	"approval":            approvalCmd,
	"logs":                logsCmd,
	"overview":            overviewCmd,
	"events":              eventsCmd,
	"artifacts":           artifactsCmd,
	"dlq":                 dlqCmd,
	"webhook":             webhookCmd,
	"ilb":                 cliilb.Command(resolveEndpoint, apiDo),
	"export-config":       fixedGetCmd("/v1/control/config/export"),
	"import-config":       importConfigCmd,
	"mcp":                 mcpCmd,
	"meta":                metaCmd,
}

type exitCodeError struct {
	code   int
	msg    string
	silent bool
}

func (e *exitCodeError) Error() string { return e.msg }

func handleRunError(err error, stderr io.Writer) int {
	if err == nil {
		return 0
	}
	if exitErr, ok := errors.AsType[*exitCodeError](err); ok {
		code := exitErr.code
		if code <= 0 {
			code = 1
		}
		if !exitErr.silent {
			_, _ = fmt.Fprintln(stderr, "chef-cli:", err)
		}
		return code
	}
	_, _ = fmt.Fprintln(stderr, "chef-cli:", err)
	return 1
}

func main() {
	if code := handleRunError(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr), os.Stderr); code != 0 {
		os.Exit(code)
	}
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	ctxOverride, args, err := cluster.ExtractGlobalContextFlag(args)
	if err != nil {
		return err
	}
	if ctxOverride != "" {
		defer cluster.SetContextOverride(ctxOverride)()
	}
	if len(args) == 0 {
		usage(stderr)
		return fmt.Errorf("missing command")
	}
	name := args[0]
	if name == "help" || name == "-h" || name == "--help" {
		usage(stdout)
		return nil
	}
	cmd, ok := commands[name]
	if !ok {
		usage(stderr)
		return fmt.Errorf("unknown command %q", name)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return cmd(ctx, args[1:], stdin, stdout, stderr)
}

func usage(w io.Writer) {
	_, _ = fmt.Fprint(w, `chef-cli — headless control client for the Smart Workload Orchestrator

Usage:
  chef-cli [--context <name>] <command> [arguments]

Commands:
  version    Print binary version and build information
  login      Authenticate interactively via OAuth 2.1 PKCE (or --device) and store session in OS keychain
  logout     Revoke interactive OAuth tokens and remove stored keychain session
  auth       Inspect active authentication status (auth status)
  context    Manage named cluster contexts (list, current, use, set, delete)
  doctor     Verify active context, RFC 9728 metadata, credentials, whoami, and telemetry reachability
  onboard    Guided post-bootstrap onboarding wizard (first-job, github-ci)
  whoami     Call GET `+whoamiPath+` on the control plane
  apply      PUT a JSON document with ETag preconditions
  validate   Validate a JSON document against a JSON schema
  validate-bootstrap   Validate bootstrap config semantics and lease invariants
  migrate-config   Upgrade a config document to the current schema version (dry-run only)
  import-ci-runners  Map source inventory documents into entities (--dry-run or --apply)
  insight      Aggregate error signals into deduplicated GitHub issue plans
  register-toolchains  Probe node/python/rust/go exactly and update one System with ETag CAS
  health       Read GET /healthz
  ready        Read GET /readyz
  job          List, inspect, create, template, list attempts for, cancel, or retry control-plane jobs
  schedule     List, inspect, create, pause, resume, trigger, backfill, or delete schedules
  event-trigger  List, inspect, create, update, delete, or dry-run evaluate event triggers
  attempt      Inspect one live runtime attempt
  system       Inspect, list, pause, resume, drain, approve, reject, or test a system
  enrollment   List, inspect, approve (with optional --preflight), or reject node enrollments
  approval     List, inspect, create, approve, or reject control-plane approval gates
  logs         Inspect or follow attempt logs (by attempt ID or --job)
  overview     Inspect telemetry overview (systems, queued jobs, snapshot cursor)
  events       List or stream (--follow) telemetry events
  artifacts    List or download build artifacts (by attempt ID or --job)
  dlq          List dead-lettered webhook deliveries or replay them
  webhook      List, inspect, preview connector templates, or test an outbound webhook destination
  ilb          Inspect and manage ILB policy rollouts (status, shadow, canary, guardrails, promote, rollback)
  export-config  Export the control config bundle
  import-config  Import a config bundle with an ETag precondition
  mcp          Run a local stdio MCP server (--read-only, --doctor, --print-config)
  meta         Forward to the shared meta-gate harness (chefgroep-meta-harness)
  help       Show this help

Environment:
  CHEF_CONFIG_FILE         Optional path to contexts.json (default <UserConfigDir>/chef-cli/contexts.json)
  CHEF_CONTEXT             Optional per-command context name override without mutating current_context
  CHEF_CONTROL_ENDPOINT    Default control plane base URL (--endpoint flag wins)
  CHEF_TELEMETRY_ENDPOINT  Default telemetry plane base URL for overview, events, attempt, logs, artifacts, and dlq (--endpoint overrides CHEF_TELEMETRY_ENDPOINT; falls back to CHEF_CONTROL_ENDPOINT)
  CHEF_AUTH_TOKEN_URL    Optional OAuth POST /oauth/token endpoint (private_key_jwt or client_credentials)
  CHEF_AUTH_CREDENTIAL_HELPER  Optional explicit absolute path to external JSON credential helper binary
  CHEF_AUTH_TOKEN        Optional static bearer token fallback when CHEF_AUTH_TOKEN_URL and CHEF_AUTH_CREDENTIAL_HELPER are unset; never printed
  CHEF_AUTH_ISSUER       Optional OAuth 2.1 issuer for interactive login/logout (default `+auth.DefaultAuthIssuer+`)
  CHEF_AUTH_CREDENTIAL_STORE  Interactive credential store backend: auto, keychain, or file
  CHEF_AUTH_CREDENTIAL_FILE   Optional credential file path when CHEF_AUTH_CREDENTIAL_STORE=file
  CHEF_AUTH_CLIENT_ID    OAuth client ID when CHEF_AUTH_TOKEN_URL or interactive login is used
  CHEF_AUTH_METHOD       OAuth client auth method (private_key_jwt preferred for production, or client_credentials)
  CHEF_AUTH_PRIVATE_KEY_FILE  PEM signing key path for private_key_jwt
  CHEF_AUTH_PRIVATE_KEY_ID    Optional JWT kid header for private_key_jwt
  CHEF_AUTH_DPOP_KEY_FILE     Optional PEM signing key path for RFC 9449 DPoP proof binding
  CHEF_AUTH_CLIENT_SECRET / CHEF_AUTH_CLIENT_SECRET_FILE  Secret for client_credentials
  CHEF_AUTH_RESOURCE / CHEF_AUTH_SCOPE  Optional dynamic OAuth resource and scope
`)
}

// hasCommandHelpArg reports whether args request command-level help (-h,
// --help, or leading help) before any positional ID or "--" terminator.
func hasCommandHelpArg(args []string, takesValue func(string) bool) bool {
	return scanCommandHelpArg(args, takesValue, false)
}

// scanCommandHelpArg reports whether args request command-level help (-h,
// --help, or first-positional help) before "--". When scanAfterPositional is
// false, scanning stops at the first positional token so subcommand help flags
// reach pflag; when true, -h/--help after positional tokens are still matched.
func scanCommandHelpArg(args []string, takesValue func(string) bool, scanAfterPositional bool) bool {
	seenPositional := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && takesValue != nil && takesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if !seenPositional && arg == "help" {
			return true
		}
		if !scanAfterPositional {
			return false
		}
		seenPositional = true
	}
	return false
}

// extractCommandAction scans args for the first positional token before "--",
// skipping value flags without "=". When isAction is non-nil, the token must
// satisfy isAction; when isAction is nil, any first positional token matches.
func extractCommandAction(args []string, takesValue func(string) bool, isAction func(string) bool) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && takesValue != nil && takesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isAction != nil && !isAction(arg) {
			return "", nil, false
		}
		remaining := make([]string, 0, len(args)-1)
		remaining = append(remaining, args[:i]...)
		remaining = append(remaining, args[i+1:]...)
		return arg, remaining, true
	}
	return "", nil, false
}

// cliVersion returns a User-Agent-safe version string: an ldflags-injected
// version when valid, else the module version from build info, else "dev".
func cliVersion() string {
	if version != "dev" && versionToken.MatchString(version) {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && versionToken.MatchString(info.Main.Version) {
		return info.Main.Version
	}
	return "dev"
}

func resolveEndpoint(flagValue string) (string, error) {
	return cluster.ResolveControlEndpoint(flagValue, envControlEndpoint)
}

func validateEndpointURL(kind, raw string) (string, error) {
	return cluster.ValidateURL(kind, raw)
}

// apiDo performs one control-plane request through the User-Agent-enforcing
// transport. Bearer credentials come from the shared pkgauth.TokenSource (OAuth
// when CHEF_AUTH_TOKEN_URL is set, or static CHEF_AUTH_TOKEN fallback) and are
// never included in errors or output.
func apiDo(ctx context.Context, method, rawurl string, body []byte, hdr http.Header, dryRun bool) (*http.Response, error) {
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	if dryRun {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	ts, err := cliTokenSource(ctx)
	if err != nil {
		return nil, fmt.Errorf("init auth token source: %w", err)
	}
	res, usedToken, err := pkgauth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
		var rdr io.Reader
		if len(body) > 0 {
			rdr = bytes.NewReader(body)
		}
		// #nosec G704 -- CLI targets operator-configured Orchestra API endpoint
		req, reqErr := http.NewRequestWithContext(ctx, method, rawurl, rdr)
		if reqErr != nil {
			return nil, fmt.Errorf("build %s %s request: %w", method, rawurl, reqErr)
		}
		if len(body) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		for name, values := range hdr {
			for _, value := range values {
				req.Header.Set(name, value)
			}
		}
		return req, nil
	}, client.Do)
	if err != nil {
		return nil, &transportError{
			msg:   fmt.Sprintf("%s request failed: %s", method, redactCredentialWith(ts, err.Error(), usedToken)),
			cause: sanitizedTransportCause(err),
		}
	}
	return res, nil
}

type transportError struct {
	msg   string
	cause error
}

func (e *transportError) Error() string { return e.msg }
func (e *transportError) Unwrap() error { return e.cause }

func sanitizedTransportCause(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return nil
	}
}

type httpStatusError struct {
	statusCode int
	msg        string
}

func (e *httpStatusError) Error() string { return e.msg }

// readBody drains a response body, always closing it, with a size cap so a
// misbehaving endpoint cannot exhaust memory.
func readBody(res *http.Response) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return nil, &transportError{
			msg:   fmt.Sprintf("read response body: %s", redactCredential(err.Error())),
			cause: sanitizedTransportCause(err),
		}
	}
	if len(body) > maxResponseBytes {
		return nil, fmt.Errorf("%w (%d bytes)", mcpadapter.ErrResponseTooLarge, maxResponseBytes)
	}
	return []byte(redactCredential(string(body))), nil
}

// apiDoRead executes an API call, drains and closes the body, and turns non-2xx
// responses into a diagnostic error.
func apiDoRead(ctx context.Context, method, rawurl, path string, payload []byte, hdr http.Header, dryRun bool) ([]byte, error) {
	res, err := apiDo(ctx, method, rawurl, payload, hdr, dryRun)
	if err != nil {
		return nil, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, responseError(method, path, res, body)
	}
	return body, nil
}

// responseError builds the diagnostic returned for a non-2xx control-plane
// response: status line plus a bounded snippet of the problem body.
func responseError(method, path string, res *http.Response, body []byte) error {
	msg := fmt.Sprintf("%s %s failed: %s", method, path, redactCredential(res.Status))
	if snippet := strings.TrimSpace(string(body)); snippet != "" {
		if len(snippet) > 512 {
			snippet = snippet[:512] + "..."
		}
		msg += ": " + snippet
	}
	return &httpStatusError{statusCode: res.StatusCode, msg: msg}
}

// readInput loads a JSON document from a file path, or stdin when path is "-".
func readInput(path string, stdin io.Reader) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(stdin)
	}
	return os.ReadFile(path) //nolint:gosec // CLI/server reads operator-specified file path
}

// writeBody copies a response body to stdout, ensuring a trailing newline.
func writeBody(w io.Writer, body []byte) error {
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

func newRemoteRequestFunc(ctx context.Context, controlEP, telemetryEP string) (mcpadapter.RequestFunc, error) {
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	ts, err := cliTokenSource(ctx)
	if err != nil {
		return nil, fmt.Errorf("init auth token source: %w", err)
	}
	return mcpadapter.NewRemoteRequestFunc(mcpadapter.RemoteRequestConfig{
		Client:            client,
		TokenSource:       ts,
		ControlEndpoint:   controlEP,
		TelemetryEndpoint: telemetryEP,
		ReadBody:          readBody,
		WrapTransportErr: func(method, usedToken string, err error) error {
			return &transportError{
				msg:   fmt.Sprintf("%s request failed: %s", method, redactCredentialWith(ts, err.Error(), usedToken)),
				cause: sanitizedTransportCause(err),
			}
		},
	}), nil
}

func doctorCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	handler := cluster.DoctorCommand(cluster.DoctorDeps{
		Version:          cliVersion(),
		ControlEnvName:   envControlEndpoint,
		TelemetryEnvName: envTelemetryEndpoint,
		CheckAuth: func(ctx context.Context, issuer, storeMode, credFile string, allowFileStore bool) cluster.AuthStatusSummary {
			rep := collectAuthStatus(ctx, issuer, storeMode, credFile, allowFileStore)
			return cluster.AuthStatusSummary{Source: rep.Source, Authenticated: rep.Authenticated, Backend: rep.Backend, Issuer: rep.Issuer, TokenType: rep.TokenType, DPoPEnabled: rep.DPoPEnabled, Error: rep.Error, Hint: rep.Hint}
		},
		NewRequestFunc: newRemoteRequestFunc,
		Redact:         redactCredential,
	})
	err := handler(ctx, args, stdin, stdout, stderr)
	if errors.Is(err, mcpadapter.ErrDoctorFailed) {
		return &exitCodeError{code: 1, msg: err.Error(), silent: true}
	}
	return err
}

func mcpCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	err := mcpadapter.RunCLIMCP(ctx, mcpadapter.CLIMCPConfig{
		Args:              args,
		Stdin:             stdin,
		Stdout:            stdout,
		Stderr:            stderr,
		Version:           cliVersion(),
		ControlEnvName:    envControlEndpoint,
		TelemetryEnvName:  envTelemetryEndpoint,
		ValidateEndpoint:  validateEndpointURL,
		FallbackEndpoints: cluster.ActiveFallbackEndpoints,
		NewRequestFunc:    newRemoteRequestFunc,
	})
	if errors.Is(err, mcpadapter.ErrDoctorFailed) {
		return &exitCodeError{code: 1, msg: err.Error(), silent: true}
	}
	return err
}
