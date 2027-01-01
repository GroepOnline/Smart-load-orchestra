package clibase

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/spf13/pflag"
)

// ErrHelpShown signals that a flag parser printed help text and exited cleanly.
var ErrHelpShown = errors.New("help shown")

var ifMatchRevision = regexp.MustCompile(`^[0-9]+$`)

// HasCommandHelpArg reports whether args request command-level help before any positional token.
func HasCommandHelpArg(args []string, takesValue func(string) bool) bool {
	return ScanCommandHelpArg(args, takesValue, false)
}

// ScanCommandHelpArg scans args for -h/--help or leading help before "--".
func ScanCommandHelpArg(args []string, takesValue func(string) bool, scanAfterPositional bool) bool {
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

// ExtractCommandAction extracts the first positional token before "--".
func ExtractCommandAction(args []string, takesValue func(string) bool, isAction func(string) bool) (string, []string, bool) {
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

// ResourceID validates and URL-escapes a path segment resource identifier.
func ResourceID(value, name string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || strings.ContainsAny(value, "/?#") || strings.Contains(value, "..") {
		return "", fmt.Errorf("invalid %s %q", name, value)
	}
	return url.PathEscape(value), nil
}

// NormalizeIfMatch normalizes rev-<n>, "rev-<n>", or <n> to the strong ETag `"rev-<n>"`.
func NormalizeIfMatch(value string) (string, error) {
	v := strings.Trim(strings.TrimSpace(value), `"`)
	v = strings.TrimPrefix(v, "rev-")
	if !ifMatchRevision.MatchString(v) {
		return "", fmt.Errorf("invalid --if-match %q: want rev-<n>", value)
	}
	return `"rev-` + v + `"`, nil
}

// ApplyURL resolves the control endpoint and joins it with path (and dry_run=true when requested).
func ApplyURL(endpointFlag, path string, dryRun bool) (string, error) {
	endpoint, err := ResolveEndpoint(endpointFlag)
	if err != nil {
		return "", err
	}
	if !dryRun {
		return endpoint + path, nil
	}
	base, err := url.Parse(endpoint)
	if err != nil || base.Path != "" || base.RawQuery != "" || base.ForceQuery || strings.Contains(endpoint, "#") {
		return "", fmt.Errorf("dry-run requires a control endpoint without a path, query, or fragment")
	}
	return endpoint + path + "?dry_run=true", nil
}

// GetPath GETs endpoint+path and writes the response body to stdout.
func GetPath(ctx context.Context, endpoint, path string, stdout io.Writer) error {
	body, err := GetJSONBody(ctx, endpoint, path)
	if err != nil {
		return err
	}
	return WriteBody(stdout, body)
}

// GetJSONBody GETs endpoint+path and returns the response body bytes.
func GetJSONBody(ctx context.Context, endpoint, path string) ([]byte, error) {
	return APIDoRead(ctx, http.MethodGet, endpoint+path, path, nil, nil, false)
}

// GetJSON GETs endpoint+path and unmarshals the JSON response into dst.
func GetJSON(ctx context.Context, endpoint, path string, dst any) error {
	body, err := GetJSONBody(ctx, endpoint, path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}

// IDGetCmd builds a `<cmd> <id>` control-plane GET subcommand.
func IDGetCmd(name, template string) CommandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
		fs.SetOutput(stderr)
		endpoint := fs.String("endpoint", "", "control plane base URL (env "+EnvControlEndpoint+")")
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
		ep, err := ResolveEndpoint(*endpoint)
		if err != nil {
			return err
		}
		return GetPath(ctx, ep, strings.Replace(template, "{id}", id, 1), stdout)
	}
}

// ResolveIdempotencyKey validates an explicit key or generates a safe default.
func ResolveIdempotencyKey(action, id string, dryRun bool, raw string, explicit bool) (string, error) {
	if explicit {
		key := strings.TrimSpace(raw)
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "\r\n") {
			return "", fmt.Errorf("invalid --idempotency-key %q", raw)
		}
		return key, nil
	}
	if action == "cancel" {
		sum := sha256.Sum256([]byte(fmt.Sprintf("cancel\x00%s\x00%t", id, dryRun)))
		return fmt.Sprintf("cli-cancel-%s", hex.EncodeToString(sum[:16])), nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return fmt.Sprintf("cli-%s-%s", action, hex.EncodeToString(buf[:])), nil
}

// IsRetryableHTTPStatus reports whether an HTTP status code is retryable.
func IsRetryableHTTPStatus(statusCode int) bool {
	return (statusCode >= http.StatusInternalServerError && statusCode < 600 &&
		statusCode != http.StatusNotImplemented &&
		statusCode != http.StatusHTTPVersionNotSupported) ||
		statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooManyRequests
}

// WithGeneratedKeyHint annotates retryable mutation failures with the generated idempotency key.
func WithGeneratedKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun {
		return err
	}
	if statusErr, ok := errors.AsType[*HTTPStatusError](err); ok {
		if IsRetryableHTTPStatus(statusErr.StatusCode) {
			return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
		}
		return err
	}
	return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
}

// WithCommittedWriteKeyHint annotates post-write failures with the generated idempotency key.
func WithCommittedWriteKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun {
		return err
	}
	return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
}
