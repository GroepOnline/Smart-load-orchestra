package tests

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

// TestAgentToolingSuite runs the Python tests for scripts/cloud-agent-learn.py
// and scripts/cloud-agent-chrome.sh. Those scripts handle secrets, learn-log
// rewrites and Chrome profile tarballs, and no Go phase would look at them, so
// the standard gate runs their suite from here. The Chrome tests read /proc and
// therefore only run on Linux.
func TestAgentToolingSuite(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("scripts/tests read /proc; they only run on Linux")
	}
	if os.Getenv("VERIFY_SKIP_PYTHON_TESTS") == "1" {
		t.Skip("skipping architecture-independent Python suite (VERIFY_SKIP_PYTHON_TESTS=1)")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	cmd := exec.Command("python3", "-m", "unittest", "discover", "-s", "scripts/tests")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("scripts/tests failed: %v\n%s", err, out)
	}
}

func TestCI03ShadowFixtures(t *testing.T) {
	if os.Getenv("VERIFY_SKIP_PYTHON_TESTS") == "1" {
		t.Skip("skipping architecture-independent Python fixture check (VERIFY_SKIP_PYTHON_TESTS=1)")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	cmd := exec.Command("python3", "tools/generate-ci03-shadow-fixtures.py")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ci03 shadow fixture validation failed: %v\n%s", err, out)
	}
}
