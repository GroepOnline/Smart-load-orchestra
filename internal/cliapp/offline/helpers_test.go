package offline

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func insightCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return runInsightCmd(ctx, func() string { return "dev" }, args, stdin, stdout, stderr)
}

func runCLI(t *testing.T, args []string, stdin string) (string, string, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	var err error
	switch args[0] {
	case "import-ci-runners":
		err = ImportCIRunnersCommand()(context.Background(), args[1:], strings.NewReader(stdin), &stdout, &stderr)
	case "migrate-config":
		err = MigrateConfigCommand()(context.Background(), args[1:], strings.NewReader(stdin), &stdout, &stderr)
	case "insight":
		err = InsightCommand(func() string { return "dev" })(context.Background(), args[1:], strings.NewReader(stdin), &stdout, &stderr)
	default:
		err = fmt.Errorf("unknown offline command %q", args[0])
	}
	return stdout.String(), stderr.String(), err
}

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CHEF_CONTROL_ENDPOINT", "")
	t.Setenv("CHEF_TELEMETRY_ENDPOINT", "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_CREDENTIAL_STORE", "file")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
}

func writeTempJSON(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "doc.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp json: %v", err)
	}
	return path
}
