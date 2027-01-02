// Command chef-cli is the headless, API-first control client for the
// Smart Workload Orchestrator (SPEC v2.4 A6.2). Every outbound request goes
// through internal/httpclient so the mandatory User-Agent header is always
// present, and mutations use the contract ETag preconditions.
package cliapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	cliilb "github.com/GroepOnline/Smart-load-orchestra/internal/cli/ilb"
	clionboard "github.com/GroepOnline/Smart-load-orchestra/internal/cli/onboard"
	cliresources "github.com/GroepOnline/Smart-load-orchestra/internal/cli/resources"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/authcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/clibase"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/offline"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/ops"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// version is overridden by release builds via -ldflags "-X main.version=<semver>".
var version = "dev"

const (
	envControlEndpoint   = clibase.EnvControlEndpoint
	envTelemetryEndpoint = clibase.EnvTelemetryEndpoint
	envAuthToken         = "CHEF_AUTH_TOKEN" //nolint:gosec // constant names an environment variable or OAuth URN, not a secret
	whoamiPath           = "/v1/control/whoami"
	componentName        = "chef-cli"
	maxResponseBytes     = clibase.MaxResponseBytes
)

type commandFunc func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

var commands = map[string]commandFunc{
	"version":             versionCmd,
	"login":               authcmd.LoginCommand(),
	"logout":              authcmd.LogoutCommand(),
	"auth":                authcmd.AuthCommand(),
	"context":             cluster.Command(),
	"doctor":              doctorCmd,
	"onboard":             clionboard.Command(resolveEndpoint, apiDo),
	"whoami":              whoamiCmd,
	"apply":               applyCmd,
	"validate":            validateCmd,
	"validate-bootstrap":  validateBootstrapCmd,
	"migrate-config":      offline.MigrateConfigCommand(),
	"import-ci-runners":   offline.ImportCIRunnersCommand(),
	"insight":             offline.InsightCommand(cliVersion),
	"register-toolchains": ops.RegisterToolchainsCommand(),
	"health":              fixedGetCmd("/healthz"),
	"ready":               fixedGetCmd("/readyz"),
	"job":                 jobCmd,
	"profile":             profileCmd,
	"cache-store":         cacheStoreCmd,
	"schedule":            scheduleCmd,
	"event-trigger":       eventTriggerCmd,
	"attempt":             telemetryIDGetCmd("attempt", "/v1/telemetry/attempts/{id}"),
	"system":              systemCmd,
	"enrollment":          ops.EnrollmentCommand(),
	"approval":            ops.ApprovalCommand(),
	"logs":                logsCmd,
	"overview":            overviewCmd,
	"events":              eventsCmd,
	"artifacts":           artifactsCmd,
	"dlq":                 ops.DLQCommand(),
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

// Main executes chef-cli with the build-stamped version string and returns
// the process exit code.
func Main(ver string, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if ver != "" {
		version = ver
		clibase.SetVersion(ver)
	}
	return handleRunError(run(args, stdin, stdout, stderr), stderr)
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
  onboard    Guided post-bootstrap onboarding wizard (status, first-job, github-ci)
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
  job          List, inspect, create, template, submit batch/retry-subgraph, list attempts for, cancel, or retry control-plane jobs
  profile      List or inspect execution profiles (service templates and cache store bindings)
  cache-store  List or inspect CAS build cache store configurations
  schedule     List, inspect, create, update, pause, resume, trigger, backfill, or delete schedules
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
  webhook      List, inspect, create, update, delete, preview connector templates, or test outbound webhook destinations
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

func newRemoteRequestFunc(ctx context.Context, controlEP, telemetryEP string) (mcpadapter.RequestFunc, error) {
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	ts, err := authcmd.TokenSource(ctx)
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
				Msg:   fmt.Sprintf("%s request failed: %s", method, redactCredentialWith(ts, err.Error(), usedToken)),
				Cause: sanitizedTransportCause(err),
			}
		},
	}), nil
}

func resourceDeps() cliresources.Deps {
	return cliresources.Deps{
		ControlEnvName:  envControlEndpoint,
		ResolveEndpoint: resolveEndpoint,
		Read: func(ctx context.Context, endpoint, path string) ([]byte, error) {
			return apiDoRead(ctx, "GET", endpoint+path, path, nil, nil, false)
		},
		ValidateID: resourceID,
	}
}

func profileCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return cliresources.ProfileCommand(resourceDeps())(ctx, args, stdin, stdout, stderr)
}

func cacheStoreCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return cliresources.CacheStoreCommand(resourceDeps())(ctx, args, stdin, stdout, stderr)
}

func doctorCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	handler := cluster.DoctorCommand(cluster.DoctorDeps{
		Version:          cliVersion(),
		ControlEnvName:   envControlEndpoint,
		TelemetryEnvName: envTelemetryEndpoint,
		CheckAuth: func(ctx context.Context, issuer, storeMode, credFile string, allowFileStore bool) cluster.AuthStatusSummary {
			rep := authcmd.CollectAuthStatus(ctx, issuer, storeMode, credFile, allowFileStore)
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
