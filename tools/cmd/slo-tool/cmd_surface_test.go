package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerateMCPToolsAndCheckSurfaceParityCLI(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	var stdout, stderr bytes.Buffer
	if rc := run([]string{"check-surface-parity", "--repo-root", root}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("check-surface-parity rc=%d stdout=%s stderr=%s", rc, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "check-surface-parity: PASS") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}

	tmpRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmpRoot, "internal", "mcpadapter"), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "api", "openapi", "control-surface-manifest.yaml"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	specAbs := filepath.Join(root, "api", "openapi", "control-v1.yaml")
	tmpManifest := filepath.Join(tmpRoot, "manifest.yaml")
	patched := strings.Replace(string(raw), "spec: api/openapi/control-v1.yaml", "spec: "+specAbs, 1)
	if err := os.WriteFile(tmpManifest, []byte(patched), 0o600); err != nil {
		t.Fatalf("write tmp manifest: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"generate-mcp-tools", "--repo-root", tmpRoot, "--manifest", tmpManifest}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("generate-mcp-tools rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "tools_event_triggers.gen.go") {
		t.Fatalf("unexpected generate-mcp-tools stdout: %s", stdout.String())
	}

	// Missing directory / bad manifest returns non-zero.
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"check-surface-parity", "--repo-root", t.TempDir()}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatal("expected non-zero exit code for missing manifest")
	}
}
