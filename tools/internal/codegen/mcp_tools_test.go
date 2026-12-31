package codegen

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRootForTest(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not find repo root containing go.mod")
		}
		dir = parent
	}
}

func TestGenerateMCPToolsDeterministicAndFresh(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	manifestPath := filepath.Join(root, filepath.FromSlash(DefaultSurfaceManifestPath))

	first, err := GenerateMCPTools(root, manifestPath)
	if err != nil {
		t.Fatalf("GenerateMCPTools(1): %v", err)
	}
	second, err := GenerateMCPTools(root, manifestPath)
	if err != nil {
		t.Fatalf("GenerateMCPTools(2): %v", err)
	}
	if len(first) != 4 {
		t.Fatalf("generated file count = %d, want 4", len(first))
	}
	for name, content := range first {
		if !bytes.Equal(content, second[name]) {
			t.Errorf("non-deterministic output for %s", name)
		}
		diskPath := filepath.Join(root, "internal", "mcpadapter", name)
		diskBytes, err := os.ReadFile(diskPath)
		if err != nil {
			t.Fatalf("read committed %s: %v", diskPath, err)
		}
		if !bytes.Equal(content, diskBytes) {
			t.Errorf("committed %s is stale; run slo-tool generate-mcp-tools", name)
		}
		if lines := bytes.Count(content, []byte("\n")); lines > 500 {
			t.Errorf("%s has %d lines, exceeds 500-line budget", name, lines)
		}
	}
}

func TestWriteMCPToolsToTempRoot(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	tmpRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmpRoot, "internal", "mcpadapter"), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	manifestPath := filepath.Join(root, filepath.FromSlash(DefaultSurfaceManifestPath))
	// Copy manifest with absolute spec path so WriteMCPTools writes into tmpRoot.
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	specAbs := filepath.Join(root, "api", "openapi", "control-v1.yaml")
	patched := strings.Replace(string(raw), "spec: api/openapi/control-v1.yaml", "spec: "+specAbs, 1)
	tmpManifest := filepath.Join(tmpRoot, "manifest.yaml")
	if err := os.WriteFile(tmpManifest, []byte(patched), 0o600); err != nil {
		t.Fatalf("write tmp manifest: %v", err)
	}
	written, err := WriteMCPTools(tmpRoot, tmpManifest)
	if err != nil {
		t.Fatalf("WriteMCPTools: %v", err)
	}
	if len(written) != 4 {
		t.Fatalf("written = %d, want 4", len(written))
	}
}

func TestCheckSurfaceParityPassesOnRepo(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	report, err := CheckSurfaceParity(root, "")
	if err != nil {
		t.Fatalf("CheckSurfaceParity: %v", err)
	}
	if len(report.Violations) > 0 {
		t.Fatalf("unexpected parity violations:\n%s", strings.Join(report.Violations, "\n"))
	}
	if report.TotalOperations < 100 || report.CoveredMCP < 50 || report.CoveredCLI < 50 {
		t.Fatalf("unexpected parity counts: %+v", report)
	}
}

func TestEvaluateParityDetectsUncoveredOperationsAndMissingSurface(t *testing.T) {
	t.Parallel()
	ops := map[string]resolvedOperation{
		"CreateEventTrigger": {OperationID: "CreateEventTrigger", Method: "POST", Path: "/v1/control/event-triggers"},
		"RetryJobSubgraph":   {OperationID: "RetryJobSubgraph", Method: "POST", Path: "/v1/control/jobs/{id}/retry-subgraph"},
		"NewUncoveredOp":     {OperationID: "NewUncoveredOp", Method: "POST", Path: "/v1/control/new-thing"},
	}
	manifest := SurfaceManifest{
		Version: 1,
		Spec:    "api/openapi/control-v1.yaml",
		Operations: map[string]OperationPolicy{
			"CreateEventTrigger": {MCPTool: "create_event_trigger", CLICommand: "event-trigger create"},
			"RetryJobSubgraph":   {MCPTool: "retry_job_subgraph", CLICommand: "job retry-subgraph"},
			"StaleOp":            {ExcludedReason: "no longer exists"},
		},
	}
	// Simulate removing create_event_trigger from MCP and job retry-subgraph from CLI.
	mcpTools := map[string]bool{"retry_job_subgraph": true}
	cliCmds := map[string]bool{"event-trigger create": true}

	report := evaluateParity(manifest, ops, mcpTools, cliCmds)
	joined := strings.Join(report.Violations, "\n")
	for _, want := range []string{
		"uncovered operationId NewUncoveredOp",
		"uncovered operationId CreateEventTrigger: MCP tool \"create_event_trigger\"",
		"uncovered operationId RetryJobSubgraph: CLI command \"job retry-subgraph\"",
		"stale manifest operationId StaleOp",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("violations missing %q; got:\n%s", want, joined)
		}
	}
}
