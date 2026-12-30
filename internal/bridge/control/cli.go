package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"unicode"
)

var buildVersion atomic.Value

// SetVersion records the release build version injected into cmd/chef-bridge.
func SetVersion(v string) {
	if v != "" {
		buildVersion.Store(v)
	}
}

// Version returns the active chef-bridge version string.
func Version() string {
	if v, ok := buildVersion.Load().(string); ok && v != "" {
		return v
	}
	return "dev"
}

// NewFlagSet creates a subcommand FlagSet that writes diagnostics to stderr.
func NewFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// ParseFlags returns -1 when parsing succeeded so callers can write
// `if code := ParseFlags(fs, args); code >= 0 { return code }`. Flag parse
// failures and -h already printed their text; ErrHelp maps to exit 0.
func ParseFlags(fs *flag.FlagSet, args []string) int {
	err := fs.Parse(args)
	switch {
	case err == nil:
		return -1
	case errors.Is(err, flag.ErrHelp):
		return 0
	default:
		return 1
	}
}

// PrintJSON writes v as indented JSON to w.
func PrintJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// Warn writes diagnostics to w. A failed write must not change the exit path.
func Warn(w io.Writer, format string, a ...any) {
	_, _ = fmt.Fprintf(w, format, a...)
}

// ReadSecretFile reads a non-empty secret or token file with trailing newlines stripped.
func ReadSecretFile(path string) ([]byte, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return nil, fmt.Errorf("read webhook secret file: %w", err)
	}
	secret := strings.TrimRight(string(raw), "\r\n")
	if secret == "" {
		return nil, errors.New("webhook secret file is empty")
	}
	return []byte(secret), nil
}

// SecureGitHubAPIURL reports whether raw uses https, or http on loopback for tests.
func SecureGitHubAPIURL(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" {
		return false
	}
	if parsed.Scheme == "https" {
		return true
	}
	if parsed.Scheme != "http" {
		return false
	}
	host := parsed.Hostname()
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// CredentialScrubbedEnv returns environ with credential-like variables removed.
func CredentialScrubbedEnv(environ []string) []string {
	env := make([]string, 0, len(environ))
	for _, item := range environ {
		name, _, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		upper := strings.ToUpper(name)
		sensitive := false
		for _, marker := range []string{"TOKEN", "SECRET", "PASSWORD", "KEY", "CREDENTIAL", "AUTH"} {
			if strings.Contains(upper, marker) {
				sensitive = true
				break
			}
		}
		if !sensitive {
			env = append(env, item)
		}
	}
	return env
}

// ValidateExactExecutableCommandPath checks that path is an exact, readable, executable file.
func ValidateExactExecutableCommandPath(kind, path string) error {
	if path == "" || strings.TrimSpace(path) != path || !filepath.IsAbs(path) {
		return fmt.Errorf("%s must be an exact absolute path", kind)
	}
	for _, r := range path {
		if unicode.IsControl(r) {
			return fmt.Errorf("%s must not contain control characters", kind)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%s is not readable: %w", kind, err)
	}
	if info.IsDir() || info.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("%s must be an executable file", kind)
	}
	return nil
}

// BoundedWriter buffers up to Limit bytes and tracks overflow.
type BoundedWriter struct {
	Limit    int
	Buf      bytes.Buffer
	Overflow bool
}

// Write appends p to the buffer unless it would exceed Limit.
func (w *BoundedWriter) Write(p []byte) (int, error) {
	if w.Buf.Len()+len(p) > w.Limit {
		w.Overflow = true
		return 0, fmt.Errorf("bounded output exceeds %d bytes", w.Limit)
	}
	return w.Buf.Write(p)
}
