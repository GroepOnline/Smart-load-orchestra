package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWaveACommands(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if rc := run([]string{"check-ci03-catalog",
		"--catalog", filepath.Join(root, "docs", "ci03", "workload-catalog.json"),
		"--schema", filepath.Join(root, "docs", "ci03", "workload-catalog.schema.json"),
		"--sample", filepath.Join(root, "docs", "ci03", "workload-sample.json"),
	}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("check-ci03-catalog rc=%d stderr=%s", rc, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"check-ci03-shadow-canary",
		"--cohort", filepath.Join(root, "docs", "ci03", "shadow-cohort.json"),
		"--policy", filepath.Join(root, "configs", "canary", "chefgroep-status.json"),
	}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("check-ci03-shadow-canary rc=%d stderr=%s", rc, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"check-ci03-shadow-coverage",
		"--cohort", filepath.Join(root, "docs", "ci03", "shadow-cohort.json"),
		"--incumbent", filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl"),
		"--orchestrator", filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl"),
	}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("check-ci03-shadow-coverage rc=%d stderr=%s", rc, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"generate-ci03-shadow-fixtures", "--root", root}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("generate-ci03-shadow-fixtures rc=%d stderr=%s", rc, stderr.String())
	}

	// Success paths in temp copies for codegen commands
	tmpRoot := t.TempDir()
	tmpControl := filepath.Join(tmpRoot, "internal", "httpapi", "control")
	if err := os.MkdirAll(tmpControl, 0o755); err != nil {
		t.Fatal(err)
	}
	serverSrc, err := os.ReadFile(filepath.Join(root, "internal", "httpapi", "control", "server.gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpControl, "server.gen.go"), serverSrc, 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"generate-httpapi-tests", "--dir", tmpControl}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("generate-httpapi-tests rc=%d stderr=%s", rc, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"generate-control-crud-adapters", "--repo-root", tmpRoot}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("generate-control-crud-adapters rc=%d stderr=%s", rc, stderr.String())
	}
	if found, err := findRepoRootFromWD(); err != nil || found == "" {
		t.Fatalf("findRepoRootFromWD failed: %v", err)
	}

	// Argument validation error paths
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"ci03-workload-scan"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Fatalf("expected rc=2 for missing args, got %d", rc)
	}
	if rc := run([]string{"ci03-workload-scan", "--repos-root", t.TempDir(), "--output", filepath.Join(t.TempDir(), "cat.json")}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatalf("expected non-zero rc for empty repos-root")
	}
	if rc := run([]string{"generate-httpapi-tests", "--dir", t.TempDir()}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatalf("expected non-zero rc for empty dir")
	}
	if rc := run([]string{"generate-control-crud-adapters", "--repo-root", t.TempDir()}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatalf("expected non-zero rc for empty dir")
	}
	if rc := run([]string{"bench-dispatch-truncated", "--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("expected rc=0 for bench --help, got %d", rc)
	}
}
