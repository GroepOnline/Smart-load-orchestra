// Package controlcmd implements modular, pkg/sdk/control-backed CLI commands
// for control-plane automation surfaces (event triggers, webhooks, schedule
// updates, and DAG job batch/retry-subgraph operations).
package controlcmd

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

const (
	envControlEndpoint = "CHEF_CONTROL_ENDPOINT"
	envAuthToken       = "CHEF_AUTH_TOKEN" //nolint:gosec // environment variable name, not a credential
	maxPayloadBytes    = 8 << 20
)

// ResolveEndpointFunc resolves the control-plane base URL from flag or environment.
type ResolveEndpointFunc func(flagVal string) (string, error)

// APIDoFunc dispatches an authenticated control-plane HTTP request with
// User-Agent, OAuth 2.1 / DPoP auth, and dry-run redirect suppression.
type APIDoFunc func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, dryRun bool) (*http.Response, error)

// RedactFunc redacts active CLI credentials from diagnostic text.
type RedactFunc func(string) string

// Option configures optional Runner behavior.
type Option func(*Runner)

// WithRedactor attaches a credential redactor (such as chef-cli's redactCredential)
// to sanitize response bodies and error diagnostics.
func WithRedactor(fn RedactFunc) Option {
	return func(r *Runner) {
		r.redact = fn
	}
}

// Runner binds controlcmd subcommands to chef-cli's endpoint resolver and HTTP dispatcher.
type Runner struct {
	resolveEndpoint ResolveEndpointFunc
	apiDo           APIDoFunc
	redact          RedactFunc
}

// NewRunner constructs a Runner backed by chef-cli's resolveEndpoint and apiDo functions.
func NewRunner(resolveEndpoint ResolveEndpointFunc, apiDo APIDoFunc, opts ...Option) *Runner {
	r := &Runner{
		resolveEndpoint: resolveEndpoint,
		apiDo:           apiDo,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

type sdkDoer struct {
	apiDo  APIDoFunc
	dryRun bool
}

func (d sdkDoer) Do(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		raw, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("read sdk request body: %w", err)
		}
		body = raw
	}
	return d.apiDo(req.Context(), req.Method, req.URL.String(), body, req.Header.Clone(), d.dryRun)
}

func (r *Runner) newClient(endpoint string, dryRun bool) (*controlsdk.Client, error) {
	return controlsdk.NewClient(endpoint, controlsdk.WithHTTPClient(sdkDoer{
		apiDo:  r.apiDo,
		dryRun: dryRun,
	}))
}

type httpStatusError struct {
	statusCode int
	msg        string
}

func (e *httpStatusError) Error() string { return e.msg }

var ifMatchRevision = regexp.MustCompile(`^[0-9]+$`)

func normalizeIfMatch(value string) (string, error) {
	v := strings.Trim(strings.TrimSpace(value), `"`)
	v = strings.TrimPrefix(v, "rev-")
	if !ifMatchRevision.MatchString(v) {
		return "", fmt.Errorf("invalid --if-match %q: want rev-<n>", value)
	}
	return `"rev-` + v + `"`, nil
}

func resourceID(raw, label string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" {
		return "", fmt.Errorf("%s must not be empty", label)
	}
	if strings.ContainsAny(id, "/?#\\") || id == "." || id == ".." {
		return "", fmt.Errorf("invalid %s %q", label, raw)
	}
	return id, nil
}

func readJSONPayload(path, label string, stdin io.Reader) ([]byte, error) {
	var r io.Reader
	if path == "-" {
		if stdin == nil {
			stdin = strings.NewReader("")
		}
		r = stdin
	} else {
		f, err := os.Open(path) //nolint:gosec // CLI reads operator-specified file path
		if err != nil {
			return nil, fmt.Errorf("read %s payload %s: %w", label, path, err)
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxPayloadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s payload %s: %w", label, path, err)
	}
	if len(raw) > maxPayloadBytes {
		return nil, fmt.Errorf("%s payload %s exceeds %d bytes", label, path, maxPayloadBytes)
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("%s payload %s is not valid JSON", label, path)
	}
	return raw, nil
}

func resolveIdempotencyKey(action string, raw string, explicit bool) (string, error) {
	if explicit {
		key := strings.TrimSpace(raw)
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "\r\n") {
			return "", fmt.Errorf("invalid --idempotency-key %q", raw)
		}
		return key, nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return fmt.Sprintf("cli-%s-%s", action, hex.EncodeToString(buf[:])), nil
}

func shouldIncludeGeneratedKeyHint(err error) bool {
	if statusErr, ok := errors.AsType[*httpStatusError](err); ok {
		return statusErr.statusCode >= http.StatusInternalServerError || statusErr.statusCode == http.StatusTooManyRequests
	}
	return true
}

func withGeneratedKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun || !shouldIncludeGeneratedKeyHint(err) {
		return err
	}
	return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
}

func withCommittedWriteKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun {
		return err
	}
	return fmt.Errorf("%w (request may have been applied; retry safely with --idempotency-key %s)", err, key)
}

var (
	bearerTokenPattern                 = regexp.MustCompile(`(?i)\b(bearer|dpop)\s+[A-Za-z0-9._~+/=-]+`)
	sensitiveJSONHeaderPattern         = regexp.MustCompile(`(?i)("(?:authorization|proxy-authorization|x-api-key|cookie|set-cookie)"\s*[:=]\s*")((?:\\.|[^"\r\n])*)(")`)
	sensitiveSingleQuotedHeaderPattern = regexp.MustCompile(`(?i)('(?:authorization|proxy-authorization|x-api-key|cookie|set-cookie)'\s*[:=]\s*')((?:\\.|[^'\r\n])*)(')`)
	sensitiveHeaderPattern             = regexp.MustCompile(`(?i)(\b(?:authorization|proxy-authorization|x-api-key|cookie|set-cookie)\s*[:=]\s*)([^\r\n]+)`)
)

func (r *Runner) redactCredential(value string) string {
	out := value
	if r != nil && r.redact != nil {
		out = r.redact(out)
	}
	if token := strings.TrimSpace(os.Getenv(envAuthToken)); token != "" {
		encoded, _ := json.Marshal(token)
		escaped := string(encoded[1 : len(encoded)-1])
		out = strings.NewReplacer(token, "[REDACTED]", escaped, "[REDACTED]").Replace(out)
	}
	return out
}

func redactSensitiveTokens(value string) string {
	out := bearerTokenPattern.ReplaceAllString(value, "$1 [REDACTED]")
	out = sensitiveJSONHeaderPattern.ReplaceAllString(out, "${1}[REDACTED]${3}")
	out = sensitiveSingleQuotedHeaderPattern.ReplaceAllString(out, "${1}[REDACTED]${3}")
	out = sensitiveHeaderPattern.ReplaceAllString(out, "${1}[REDACTED]")
	return out
}

func (r *Runner) readResponseBody(res *http.Response) ([]byte, error) {
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxPayloadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response body: %s", redactSensitiveTokens(r.redactCredential(err.Error())))
	}
	if len(body) > maxPayloadBytes {
		return nil, fmt.Errorf("response body exceeds %d bytes", maxPayloadBytes)
	}
	return []byte(redactSensitiveTokens(r.redactCredential(string(body)))), nil
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.ToValidUTF8(s[:cut], "")
}

func (r *Runner) responseError(method, path string, res *http.Response, body []byte) error {
	status := redactSensitiveTokens(r.redactCredential(res.Status))
	msg := fmt.Sprintf("%s %s failed: %s", method, path, status)
	if snippet := strings.TrimSpace(redactSensitiveTokens(r.redactCredential(string(body)))); snippet != "" {
		if len(snippet) > 512 {
			snippet = truncateUTF8(snippet, 512) + "..."
		}
		msg += ": " + snippet
	}
	return &httpStatusError{statusCode: res.StatusCode, msg: msg}
}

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

func extractETagFromResponse(res *http.Response, body []byte, label, id string) (string, error) {
	if raw := strings.TrimSpace(res.Header.Get("ETag")); raw != "" {
		return normalizeIfMatch(raw)
	}
	var doc struct {
		Revision int64 `json:"revision"`
	}
	if err := json.Unmarshal(body, &doc); err == nil && doc.Revision >= 1 {
		return fmt.Sprintf(`"rev-%d"`, doc.Revision), nil
	}
	return "", fmt.Errorf("%s %s response is missing an ETag or positive revision", label, id)
}

func extractCommandAction(args []string, takesValue func(string) bool, isAction func(string) bool) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && takesValue != nil && takesValue(arg) {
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

func hasCommandHelpArg(args []string, takesValue func(string) bool) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" || arg == "help" {
			return true
		}
		if strings.HasPrefix(arg, "-") && !strings.Contains(arg, "=") && takesValue != nil && takesValue(arg) {
			i++
		}
	}
	return false
}
