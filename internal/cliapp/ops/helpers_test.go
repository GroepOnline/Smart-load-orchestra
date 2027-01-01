package ops

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/authcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/clibase"
)

const envAuthToken = "CHEF_AUTH_TOKEN" //nolint:gosec // env var name, not a secret

type failingWriter struct{ err error }

func (f failingWriter) Write([]byte) (int, error) { return 0, f.err }

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv(clibase.EnvControlEndpoint, "")
	t.Setenv(clibase.EnvTelemetryEndpoint, "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_CREDENTIAL_STORE", "file")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CHEF_CONFIG_FILE", filepath.Join(t.TempDir(), "contexts.json"))
	t.Setenv("CHEF_CONTEXT", "")
	authcmd.ResetTokenCache()
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing command")
	}
	ctx := context.Background()
	switch args[0] {
	case "approval":
		return approvalCmd(ctx, args[1:], stdin, stdout, stderr)
	case "dlq":
		return dlqCmd(ctx, args[1:], stdin, stdout, stderr)
	case "enrollment":
		return enrollmentCmd(ctx, args[1:], stdin, stdout, stderr)
	case "register-toolchains":
		return registerToolchainsCmd(ctx, args[1:], stdin, stdout, stderr)
	case "help":
		_, err := fmt.Fprintln(stdout, "approval dlq enrollment register-toolchains")
		return err
	default:
		return fmt.Errorf("unknown ops test command %q", args[0])
	}
}

func runCLI(t *testing.T, args []string, stdin string) (string, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), err
}
