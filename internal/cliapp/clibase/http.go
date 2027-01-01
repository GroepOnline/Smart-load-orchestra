// Package clibase provides shared HTTP transport, endpoint resolution,
// idempotency, and CLI argument helpers used by chef-cli command packages.
package clibase

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"runtime/debug"
	"strings"
	"sync/atomic"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/cluster"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/authcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/spf13/pflag"
)

const (
	// EnvControlEndpoint is the control plane base URL environment variable.
	EnvControlEndpoint = "CHEF_CONTROL_ENDPOINT"
	// EnvTelemetryEndpoint is the telemetry plane base URL environment variable.
	EnvTelemetryEndpoint = "CHEF_TELEMETRY_ENDPOINT"
	// MaxResponseBytes caps response body reads from remote endpoints.
	MaxResponseBytes = 8 << 20
	// TelemetryEndpointFlagHelp describes the --endpoint flag on telemetry commands.
	TelemetryEndpointFlagHelp = "telemetry plane base URL (overrides " + EnvTelemetryEndpoint + "; falls back to " + EnvControlEndpoint + ")"
	// Telemetry404Hint is appended to telemetry 404 errors after control-endpoint fallback.
	Telemetry404Hint = "hint: this request fell back to " + EnvControlEndpoint + "; in split-plane deployments set " + EnvTelemetryEndpoint + " or pass --endpoint"
)

// CommandFunc matches chef-cli's top-level command handler signature.
type CommandFunc = func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

var (
	versionToken    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)
	versionValue    atomic.Value
	versionProvider atomic.Value
)

// SetVersion updates the build-stamped CLI version reported in User-Agent headers.
func SetVersion(ver string) {
	if ver != "" {
		versionValue.Store(ver)
	}
}

// SetVersionProvider registers a dynamic version getter used by RawVersion.
func SetVersionProvider(fn func() string) {
	if fn != nil {
		versionProvider.Store(fn)
	}
}

// RawVersion returns the configured version string (or "dev").
func RawVersion() string {
	if fn, ok := versionProvider.Load().(func() string); ok && fn != nil {
		if v := fn(); v != "" {
			return v
		}
	}
	if v, ok := versionValue.Load().(string); ok && v != "" {
		return v
	}
	return "dev"
}

// CLIVersion returns a User-Agent-safe version string.
func CLIVersion() string {
	if v := RawVersion(); v != "dev" && versionToken.MatchString(v) {
		return v
	}
	if info, ok := debug.ReadBuildInfo(); ok && versionToken.MatchString(info.Main.Version) {
		return info.Main.Version
	}
	return "dev"
}

// ResolveEndpoint resolves the control-plane endpoint URL.
func ResolveEndpoint(flagValue string) (string, error) {
	return cluster.ResolveControlEndpoint(flagValue, EnvControlEndpoint)
}

// ValidateEndpointURL validates an operator-supplied endpoint URL.
func ValidateEndpointURL(kind, raw string) (string, error) {
	return cluster.ValidateURL(kind, raw)
}

// TransportError wraps transport-level failures with sanitized messages.
type TransportError struct {
	Msg   string
	Cause error
}

func (e *TransportError) Error() string { return e.Msg }
func (e *TransportError) Unwrap() error { return e.Cause }

// SanitizedTransportCause preserves only context cancellation/deadline causes.
func SanitizedTransportCause(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// HTTPStatusError represents a non-2xx HTTP response from an Orchestra plane.
type HTTPStatusError struct {
	StatusCode int
	Msg        string
}

func (e *HTTPStatusError) Error() string { return e.Msg }

// APIDo performs one authenticated HTTP request through internal/httpclient.
func APIDo(ctx context.Context, method, rawurl string, body []byte, hdr http.Header, dryRun bool) (*http.Response, error) {
	client, err := httpclient.New("cli", CLIVersion())
	if err != nil {
		return nil, fmt.Errorf("init http client: %w", err)
	}
	if dryRun {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	ts, err := authcmd.TokenSource(ctx)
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
		return nil, &TransportError{
			Msg:   fmt.Sprintf("%s request failed: %s", method, authcmd.RedactCredentialWith(ts, err.Error(), usedToken)),
			Cause: SanitizedTransportCause(err),
		}
	}
	return res, nil
}

// ReadBody drains and closes a response body with a size cap and credential redaction.
func ReadBody(res *http.Response) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil {
		return nil, &TransportError{
			Msg:   fmt.Sprintf("read response body: %s", authcmd.RedactCredential(err.Error())),
			Cause: SanitizedTransportCause(err),
		}
	}
	if len(body) > MaxResponseBytes {
		return nil, fmt.Errorf("%w (%d bytes)", mcpadapter.ErrResponseTooLarge, MaxResponseBytes)
	}
	return []byte(authcmd.RedactCredential(string(body))), nil
}

// ResponseError formats a bounded diagnostic error for a non-2xx response.
func ResponseError(method, path string, res *http.Response, body []byte) error {
	msg := fmt.Sprintf("%s %s failed: %s", method, path, authcmd.RedactCredential(res.Status))
	if snippet := strings.TrimSpace(string(body)); snippet != "" {
		if len(snippet) > 512 {
			snippet = snippet[:512] + "..."
		}
		msg += ": " + snippet
	}
	return &HTTPStatusError{StatusCode: res.StatusCode, Msg: msg}
}

// APIDoRead executes an API call, drains the body, and turns non-2xx responses into errors.
func APIDoRead(ctx context.Context, method, rawurl, path string, payload []byte, hdr http.Header, dryRun bool) ([]byte, error) {
	res, err := APIDo(ctx, method, rawurl, payload, hdr, dryRun)
	if err != nil {
		return nil, err
	}
	body, err := ReadBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, ResponseError(method, path, res, body)
	}
	return body, nil
}

// ReadInput loads a JSON document from a file path, or stdin when path is "-".
func ReadInput(path string, stdin io.Reader) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(stdin)
	}
	return os.ReadFile(path) //nolint:gosec // CLI reads operator-specified file path
}

// WriteBody copies a response body to w, ensuring a trailing newline.
func WriteBody(w io.Writer, body []byte) error {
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

// WriteJSONLine marshals v as JSON and writes it with a trailing newline.
func WriteJSONLine(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return WriteBody(w, raw)
}

// ResolvedEndpoint captures a resolved telemetry endpoint and whether it fell back to control.
type ResolvedEndpoint struct {
	BaseURL         string
	ControlFallback bool
}

// ResolveTelemetryEndpoint resolves the telemetry plane endpoint URL.
func ResolveTelemetryEndpoint(flagValue string) (ResolvedEndpoint, error) {
	baseURL, controlFallback, err := cluster.ResolveTelemetryEndpoint(flagValue, EnvTelemetryEndpoint, EnvControlEndpoint)
	if err != nil {
		return ResolvedEndpoint{}, err
	}
	return ResolvedEndpoint{BaseURL: baseURL, ControlFallback: controlFallback}, nil
}

// AnnotateTelemetry404 appends split-plane guidance on 404 responses after control fallback.
func AnnotateTelemetry404(err error, controlFallback bool) error {
	if !controlFallback || err == nil {
		return err
	}
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusNotFound {
		return err
	}
	return &HTTPStatusError{
		StatusCode: statusErr.StatusCode,
		Msg:        statusErr.Msg + " (" + Telemetry404Hint + ")",
	}
}

// TelemetryGetPath GETs a telemetry path and writes the response body to stdout.
func TelemetryGetPath(ctx context.Context, endpoint string, controlFallback bool, path string, stdout io.Writer) error {
	return AnnotateTelemetry404(GetPath(ctx, endpoint, path, stdout), controlFallback)
}

// TelemetryGetJSONBody GETs a telemetry path and returns the raw response body.
func TelemetryGetJSONBody(ctx context.Context, endpoint string, controlFallback bool, path string) ([]byte, error) {
	body, err := GetJSONBody(ctx, endpoint, path)
	return body, AnnotateTelemetry404(err, controlFallback)
}

// TelemetryIDGetCmd builds a `<cmd> <id>` telemetry GET subcommand.
func TelemetryIDGetCmd(name, template string) CommandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
		fs.SetOutput(stderr)
		endpoint := fs.String("endpoint", "", TelemetryEndpointFlagHelp)
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, pflag.ErrHelp) {
				return nil
			}
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("%s requires exactly one id", name)
		}
		id, err := ResourceID(fs.Arg(0), name+" id")
		if err != nil {
			return err
		}
		ep, err := ResolveTelemetryEndpoint(*endpoint)
		if err != nil {
			return err
		}
		return TelemetryGetPath(ctx, ep.BaseURL, ep.ControlFallback, strings.Replace(template, "{id}", id, 1), stdout)
	}
}
