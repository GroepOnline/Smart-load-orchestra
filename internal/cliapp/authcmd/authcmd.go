// Package authcmd implements chef-cli authentication commands (login, logout,
// auth status), cached token-source resolution, and credential redaction.
package authcmd

import (
	"context"
	"io"
	"sync/atomic"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

const (
	envControlEndpoint = "CHEF_CONTROL_ENDPOINT"
	envAuthToken       = "CHEF_AUTH_TOKEN" //nolint:gosec // constant names an environment variable, not a secret
)

// CommandFunc matches chef-cli's top-level command handler signature.
type CommandFunc = func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

// StatusReport aliases the structured `chef-cli auth status` payload for doctor wiring.
type StatusReport = authStatusReport

var versionProvider atomic.Value

// SetVersionProvider registers the CLI version lookup function used in User-Agent headers.
func SetVersionProvider(fn func() string) {
	if fn != nil {
		versionProvider.Store(fn)
	}
}

func cliVersion() string {
	if fn, ok := versionProvider.Load().(func() string); ok && fn != nil {
		return fn()
	}
	return "dev"
}

func writeBody(w io.Writer, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	if body[len(body)-1] != '\n' {
		_, err := w.Write([]byte{'\n'})
		return err
	}
	return nil
}

// LoginCommand returns the command handler for `chef-cli login`.
func LoginCommand() CommandFunc { return loginCmd }

// LogoutCommand returns the command handler for `chef-cli logout`.
func LogoutCommand() CommandFunc { return logoutCmd }

// AuthCommand returns the command handler for `chef-cli auth`.
func AuthCommand() CommandFunc { return authCmd }

// TokenSource returns the active CLI token source from environment or cached session.
func TokenSource(ctx context.Context) (pkgauth.TokenSource, error) { return cliTokenSource(ctx) }

// ResetTokenCache clears the in-process cached CLI token source (used in tests).
func ResetTokenCache() { resetCLITokenCache() }

// RedactCredential scrubs the active credential value from text.
func RedactCredential(value string) string { return redactCredential(value) }

// RedactCredentialWith scrubs active and explicit credential values from text.
func RedactCredentialWith(ts pkgauth.TokenSource, value, token string) string {
	return redactCredentialWith(ts, value, token)
}

// CollectAuthStatus inspects active credentials and returns a structured status report.
func CollectAuthStatus(ctx context.Context, issuer, storeMode, credFile string, allowFileStore bool) StatusReport {
	return collectAuthStatus(ctx, issuer, storeMode, credFile, allowFileStore)
}

// SetOpenBrowserForTest replaces the browser-launch hook and returns a restore function.
func SetOpenBrowserForTest(fn func(string) error) func() {
	orig := openBrowserFunc
	openBrowserFunc = fn
	return func() { openBrowserFunc = orig }
}
