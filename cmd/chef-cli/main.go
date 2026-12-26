// Command chef-cli is the headless, API-first control client for the
// Smart Workload Orchestrator (SPEC v2.4 A6.2). Every outbound request goes
// through internal/httpclient so the mandatory User-Agent header is always
// present, and mutations use the contract ETag preconditions.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"runtime/debug"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// version is the binary version reported to the control plane. Release
// builds override it with -ldflags "-X main.version=<semver>".
var version = "dev"

const (
	envControlEndpoint   = "CHEF_CONTROL_ENDPOINT"
	envTelemetryEndpoint = "CHEF_TELEMETRY_ENDPOINT"
	envAuthToken         = "CHEF_AUTH_TOKEN"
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
	"attempt":             telemetryIDGetCmd("attempt", "/v1/telemetry/attempts/{id}"),
	"system":              systemCmd,
	"enrollment":          enrollmentCmd,
	"approval":            approvalCmd,
	"logs":                logsCmd,
	"overview":            overviewCmd,
	"events":              eventsCmd,
	"artifacts":           artifactsCmd,
	"dlq":                 dlqCmd,
	"export-config":       fixedGetCmd("/v1/control/config/export"),
	"import-config":       importConfigCmd,
	"meta":                metaCmd,
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "chef-cli:", err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
  chef-cli <command> [arguments]

Commands:
  version    Print binary version and build information
  login      Authenticate interactively via OAuth 2.1 PKCE (or --device) and store session in OS keychain
  logout     Revoke interactive OAuth tokens and remove stored keychain session
  whoami     Call GET `+whoamiPath+` on the control plane
  apply      PUT a JSON document with ETag preconditions
  validate   Validate a JSON document against a JSON schema
  validate-bootstrap   Validate bootstrap config semantics and lease invariants
  migrate-config   Upgrade a config document to the current schema version (dry-run only)
  import-ci-runners  Map source inventory documents into entities (dry-run only)
  insight      Aggregate error signals into deduplicated GitHub issue plans
  register-toolchains  Probe node/python/rust/go exactly and update one System with ETag CAS
  health       Read GET /healthz
  ready        Read GET /readyz
  job          List, inspect, cancel, or retry control-plane jobs
  attempt      Inspect one live runtime attempt
  system       Inspect, list, pause, resume, drain, approve, reject, or test a system
  enrollment   List, inspect, approve (with optional --preflight), or reject node enrollments
  approval     List, inspect, create, approve, or reject control-plane approval gates
  logs         Inspect or follow attempt logs
  overview     Inspect telemetry overview (systems, queued jobs, snapshot cursor)
  events       List or stream (--follow) telemetry events
  artifacts    List or download attempt build artifacts
  dlq          List dead-lettered webhook deliveries or replay them
  export-config  Export the control config bundle
  import-config  Import a config bundle with an ETag precondition
  meta         Forward to the shared meta-gate harness (chefgroep-meta-harness)
  help       Show this help

Environment:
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
  CHEF_AUTH_CLIENT_SECRET / CHEF_AUTH_CLIENT_SECRET_FILE  Secret for client_credentials
  CHEF_AUTH_RESOURCE / CHEF_AUTH_SCOPE  Optional dynamic OAuth resource and scope
`)
}

// hasCommandHelpArg reports whether args request command-level help (-h,
// --help, or leading help) before any positional ID or "--" terminator.
func hasCommandHelpArg(args []string, takesValue func(string) bool) bool {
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
		return arg == "help"
	}
	return false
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

// resolveEndpoint returns the trimmed control-plane base URL. The endpoint
// comes from the --endpoint flag or CHEF_CONTROL_ENDPOINT (Class B config);
// it must be an absolute http(s) URL without embedded credentials.
func resolveEndpoint(flagValue string) (string, error) {
	endpoint := flagValue
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		return "", fmt.Errorf("no control endpoint: pass --endpoint or set %s", envControlEndpoint)
	}
	return validateEndpointURL("control", endpoint)
}

func validateEndpointURL(kind, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", fmt.Errorf("invalid %s endpoint: want an absolute http(s) URL without credentials", kind)
	}
	return strings.TrimRight(raw, "/"), nil
}

// apiDo performs one control-plane request through the User-Agent-enforcing
// transport. Bearer credentials come from the shared auth.TokenSource (OAuth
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
	res, usedToken, err := auth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
		var rdr io.Reader
		if len(body) > 0 {
			rdr = bytes.NewReader(body)
		}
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

type cliTokenCacheKey struct {
	kind                                                                            string
	tokenURL, clientID, secret, secretFile, keyFile, keyID, method, resource, scope string
	helper, endpoint, issuer, storeMode, storeFile                                  string
}

var (
	cliTokenMu    sync.Mutex
	cliTokenKey   cliTokenCacheKey
	cliTokenCache auth.TokenSource
)

func resetCLITokenCache() {
	cliTokenMu.Lock()
	cliTokenKey = cliTokenCacheKey{}
	cliTokenCache = nil
	cliTokenMu.Unlock()
}

// cliTokenSource resolves credentials in strict precedence order:
//  1. CHEF_AUTH_TOKEN_URL (M2M OAuth private_key_jwt or client_credentials)
//  2. CHEF_AUTH_CREDENTIAL_HELPER (external exec JSON helper)
//  3. CHEF_AUTH_TOKEN (static bearer token)
//  4. Keychain-backed interactive OAuth session (or empty static fallback if none)
func cliTokenSource(ctx context.Context) (auth.TokenSource, error) {
	if tokenURL := strings.TrimSpace(os.Getenv(auth.EnvAuthTokenURL)); tokenURL != "" {
		return cliOAuthTokenSource(tokenURL)
	}
	if helper := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialHelper)); helper != "" {
		return cliExecTokenSource(helper)
	}
	if tok := strings.TrimSpace(os.Getenv(envAuthToken)); tok != "" {
		return auth.NewStaticTokenSource(tok), nil
	}
	return cliSessionTokenSource(ctx)
}

func cliOAuthTokenSource(tokenURL string) (auth.TokenSource, error) {
	key := cliTokenCacheKey{
		kind:       "oauth",
		tokenURL:   tokenURL,
		clientID:   os.Getenv(auth.EnvAuthClientID),
		secret:     os.Getenv(auth.EnvAuthClientSecret),
		secretFile: os.Getenv(auth.EnvAuthClientSecretFile),
		keyFile:    os.Getenv(auth.EnvAuthPrivateKeyFile),
		keyID:      os.Getenv(auth.EnvAuthPrivateKeyID),
		method:     os.Getenv(auth.EnvAuthMethod),
		resource:   os.Getenv(auth.EnvAuthResource),
		scope:      os.Getenv(auth.EnvAuthScope),
	}
	return getOrCreateCLITokenSource(key, func() (auth.TokenSource, error) {
		return auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
			Component: "cli",
			Version:   cliVersion(),
		})
	})
}

func cliExecTokenSource(helper string) (auth.TokenSource, error) {
	key := cliTokenCacheKey{
		kind:     "exec",
		helper:   helper,
		resource: strings.TrimSpace(os.Getenv(auth.EnvAuthResource)),
		scope:    strings.TrimSpace(os.Getenv(auth.EnvAuthScope)),
		endpoint: strings.TrimSpace(os.Getenv(envControlEndpoint)),
	}
	return getOrCreateCLITokenSource(key, func() (auth.TokenSource, error) {
		return auth.NewExecTokenSource(auth.ExecTokenSourceConfig{
			Executable: helper,
			Resource:   key.resource,
			Scope:      key.scope,
			Endpoint:   key.endpoint,
		})
	})
}

func cliSessionTokenSource(ctx context.Context) (auth.TokenSource, error) {
	issuer := resolveAuthIssuer("")
	storeMode := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialStore))
	storeFile := strings.TrimSpace(os.Getenv(auth.EnvAuthCredentialFile))
	isAutoMode := storeMode == "" || strings.EqualFold(storeMode, auth.CredentialStoreModeAuto)
	store, err := credentialStoreOpener(auth.CredentialStoreOptions{
		Mode:     storeMode,
		FilePath: storeFile,
	})
	if err != nil {
		if isAutoMode && errors.Is(err, auth.ErrKeychainUnavailable) {
			return auth.NewStaticTokenSource(""), nil
		}
		return nil, err
	}
	if _, err := store.Load(ctx, issuer); err != nil {
		if errors.Is(err, auth.ErrCredentialsNotFound) || (isAutoMode && errors.Is(err, auth.ErrKeychainUnavailable)) {
			return auth.NewStaticTokenSource(""), nil
		}
		return nil, err
	}
	key := cliTokenCacheKey{
		kind:      "session",
		issuer:    issuer,
		storeMode: storeMode,
		storeFile: storeFile,
	}
	return getOrCreateCLITokenSource(key, func() (auth.TokenSource, error) {
		return auth.NewSessionTokenSource(auth.SessionTokenSourceConfig{
			Store:     store,
			Key:       issuer,
			Component: "cli",
			Version:   cliVersion(),
		})
	})
}

func getOrCreateCLITokenSource(key cliTokenCacheKey, build func() (auth.TokenSource, error)) (auth.TokenSource, error) {
	cliTokenMu.Lock()
	defer cliTokenMu.Unlock()
	if cliTokenCache != nil && cliTokenKey == key {
		return cliTokenCache, nil
	}
	ts, err := build()
	if err != nil {
		return nil, err
	}
	cliTokenKey = key
	cliTokenCache = ts
	return ts, nil
}

func redactCredential(value string) string {
	cliTokenMu.Lock()
	cached := cliTokenCache
	cliTokenMu.Unlock()
	return redactCredentialWith(cached, value, strings.TrimSpace(os.Getenv(envAuthToken)))
}

func redactCredentialWith(ts auth.TokenSource, value, token string) string {
	out := value
	if token != "" {
		encoded, _ := json.Marshal(token)
		escaped := string(encoded[1 : len(encoded)-1])
		out = strings.NewReplacer(token, "[REDACTED]", escaped, "[REDACTED]").Replace(out)
	}
	if ts == nil {
		return out
	}
	redacted := auth.RedactTokenSource(ts, out, "")
	if redacted == out {
		return out
	}
	return strings.ReplaceAll(redacted, "[redacted]", "[REDACTED]")
}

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
		return nil, fmt.Errorf("response body exceeds %d bytes", maxResponseBytes)
	}
	return []byte(redactCredential(string(body))), nil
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
	return os.ReadFile(path)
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
