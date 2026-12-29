package parity

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

const testRepo = "org-alpha/service-a"

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func invoke(t *testing.T, args []string, _ io.Reader) (int, string, string) {
	t.Helper()
	if len(args) == 0 {
		t.Fatal("empty args")
	}
	var stdout, stderr bytes.Buffer
	switch args[0] {
	case "parity-report":
		return CmdParityReport(args[1:], &stdout, &stderr), stdout.String(), stderr.String()
	case "project-parity-evidence":
		return CmdProjectParityEvidence(args[1:], &stdout, &stderr), stdout.String(), stderr.String()
	default:
		t.Fatalf("unexpected parity command %q", args[0])
		return 1, "", ""
	}
}
