package authcmd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"github.com/spf13/pflag"
)

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CHEF_CONTROL_ENDPOINT", "")
	t.Setenv("CHEF_TELEMETRY_ENDPOINT", "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_CREDENTIAL_STORE", "file")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
	resetCLITokenCache()
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing command")
	}
	ctx := context.Background()
	switch args[0] {
	case "login":
		return loginCmd(ctx, args[1:], stdin, stdout, stderr)
	case "logout":
		return logoutCmd(ctx, args[1:], stdin, stdout, stderr)
	case "auth":
		return authCmd(ctx, args[1:], stdin, stdout, stderr)
	case "whoami":
		return testWhoamiCmd(ctx, args[1:], stdout, stderr)
	default:
		return fmt.Errorf("unknown authcmd test command %q", args[0])
	}
}

func runCLI(t *testing.T, args []string, stdin string) (string, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), err
}

func testWhoamiCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("whoami", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control endpoint")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ts, err := cliTokenSource(ctx)
	if err != nil {
		return err
	}
	client, err := httpclient.New("chef-cli", cliVersion())
	if err != nil {
		return err
	}
	res, _, err := auth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(*endpoint, "/")+"/v1/control/whoami", nil)
		if reqErr != nil {
			return nil, reqErr
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	}, client.Do)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= http.StatusBadRequest {
		return fmt.Errorf("whoami failed: %s: %s", res.Status, string(body))
	}
	return writeBody(stdout, body)
}
