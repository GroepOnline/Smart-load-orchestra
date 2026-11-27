package tests

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func runTodoDebtGate(t *testing.T, paths ...string) (string, error) {
	t.Helper()
	args := append([]string{"../tools/check-todo-debt.sh"}, paths...)
	cmd := exec.Command("bash", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTodoDebtGateIgnoresQuotedMarkdownEvidence(t *testing.T) {
	todo, fixme := debtMarkerParts()
	evidence := fmt.Sprintf("| `tools/check-todo-debt.sh` | **PASS** | `OK: all %s/%s markers reference a 1GR issue` |\n\n```\n%s: quoted command output\n```\n", todo, fixme, todo)
	path := writeTempFile(t, "evidence.md", evidence)
	out, err := runTodoDebtGate(t, path)
	if err != nil {
		t.Fatalf("quoted markdown evidence was rejected: %v\n%s", err, out)
	}
}

func TestTodoDebtGateStillRejectsPlainMarkdownMarkers(t *testing.T) {
	todo, _ := debtMarkerParts()
	path := writeTempFile(t, "plain.md", fmt.Sprintf("%s: write the rollout note before enabling this\n", todo))
	out, err := runTodoDebtGate(t, path)
	if err == nil {
		t.Fatalf("plain markdown debt marker was accepted: %s", out)
	}
}

func TestTodoDebtGateAcceptsIssueLinkedMarkers(t *testing.T) {
	todo, _ := debtMarkerParts()
	path := writeTempFile(t, "linked.go", fmt.Sprintf("// %s(1GR-1234): replace the temporary fixture\npackage fixture\n", todo))
	out, err := runTodoDebtGate(t, path)
	if err != nil {
		t.Fatalf("issue-linked marker was rejected: %v\n%s", err, out)
	}
}

func debtMarkerParts() (string, string) {
	return "TO" + "DO", "FIX" + "ME"
}
