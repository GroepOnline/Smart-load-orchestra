package tests

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func TestCI03ShadowFixtures(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	cmd := exec.Command("go", "run", "./tools/cmd/slo-tool", "generate-ci03-shadow-fixtures", "--root", root)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ci03 shadow fixture validation failed: %v\n%s", err, out)
	}
}
