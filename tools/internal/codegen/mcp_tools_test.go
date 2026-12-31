package codegen

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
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

func TestBuildToolInputSchemaIdempotencyOrderAndHeaderOverrides(t *testing.T) {
	t.Parallel()
	// Idempotency-Key declared BEFORE dry_run must still stay optional when dry_run exists.
	op := resolvedOperation{
		OperationID: "CreateWidget",
		Method:      "POST",
		Path:        "/v1/control/widgets",
		Op: openAPIOperation{
			OperationID: "CreateWidget",
			Parameters: []openAPIParameter{
				{Name: "Idempotency-Key", In: "header", Required: true},
				{Name: "If-Match", In: "header", Required: true},
				{Name: "dry_run", In: "query", Schema: map[string]any{"type": "boolean"}},
			},
		},
	}
	spec := generatedSpecData{ToolName: "create_widget", Method: "POST", PathTemplate: op.Path}
	schema, err := buildToolInputSchema(&spec, MCPGeneratedTool{ToolName: "create_widget"}, op, nil)
	if err != nil {
		t.Fatalf("buildToolInputSchema: %v", err)
	}
	if !spec.HasDryRun || spec.RequireIdempotencyKey {
		t.Fatalf("expected HasDryRun=true and RequireIdempotencyKey=false, got %+v", spec)
	}
	req, _ := schema["required"].([]string)
	if slices.Contains(req, "idempotency_key") {
		t.Fatalf("idempotency_key should not be required when dry_run exists; required=%v", req)
	}
	if !slices.Contains(req, "if_match") {
		t.Fatalf("if_match should be required; required=%v", req)
	}

	// Overriding RequireIfMatch=false must remove if_match from required.
	falseVal := false
	trueVal := true
	specFalse := generatedSpecData{ToolName: "create_widget", Method: "POST", PathTemplate: op.Path}
	schemaFalse, err := buildToolInputSchema(&specFalse, MCPGeneratedTool{
		ToolName: "create_widget",
		Headers:  &MCPHeaderOverrides{RequireIfMatch: &falseVal, RequireIdempotencyKey: &falseVal},
	}, op, nil)
	if err != nil {
		t.Fatalf("buildToolInputSchema override false: %v", err)
	}
	if specFalse.RequireIfMatch || specFalse.RequireIdempotencyKey {
		t.Fatalf("expected header requirements false, got %+v", specFalse)
	}
	if reqFalse, _ := schemaFalse["required"].([]string); slices.Contains(reqFalse, "if_match") || slices.Contains(reqFalse, "idempotency_key") {
		t.Fatalf("override false left header in required: %v", reqFalse)
	}

	// Overriding RequireIfMatch=true on an operation without If-Match must not add a phantom required field.
	noHeaderOp := resolvedOperation{OperationID: "GetWidget", Method: "GET", Path: "/v1/control/widgets"}
	specNoHdr := generatedSpecData{ToolName: "get_widget", Method: "GET", PathTemplate: noHeaderOp.Path}
	schemaNoHdr, err := buildToolInputSchema(&specNoHdr, MCPGeneratedTool{
		ToolName: "get_widget",
		Headers:  &MCPHeaderOverrides{RequireIfMatch: &trueVal, RequireIdempotencyKey: &trueVal},
	}, noHeaderOp, nil)
	if err != nil {
		t.Fatalf("buildToolInputSchema no-header override: %v", err)
	}
	if specNoHdr.RequireIfMatch || specNoHdr.RequireIdempotencyKey {
		t.Fatalf("expected header requirements false without declared headers, got %+v", specNoHdr)
	}
	if _, hasReq := schemaNoHdr["required"]; hasReq {
		t.Fatalf("expected no required fields, got %v", schemaNoHdr["required"])
	}
}

func TestBuildToolInputSchemaMultiplePathParams(t *testing.T) {
	t.Parallel()
	op := resolvedOperation{
		OperationID: "GetJobAttempt",
		Method:      "GET",
		Path:        "/v1/control/jobs/{id}/attempts/{attempt_id}",
		Op: openAPIOperation{
			OperationID: "GetJobAttempt",
			Parameters: []openAPIParameter{
				{Name: "id", In: "path", Required: true},
				{Name: "attempt_id", In: "path", Required: true},
			},
		},
	}
	spec := generatedSpecData{ToolName: "get_job_attempt", Method: "GET", PathTemplate: op.Path, IDParam: "job_id"}
	schema, err := buildToolInputSchema(&spec, MCPGeneratedTool{ToolName: "get_job_attempt", IDParam: "job_id"}, op, nil)
	if err != nil {
		t.Fatalf("buildToolInputSchema: %v", err)
	}
	props := schema["properties"].(map[string]any)
	if _, ok := props["job_id"]; !ok {
		t.Fatalf("missing first path param job_id in props: %v", props)
	}
	if _, ok := props["attempt_id"]; !ok {
		t.Fatalf("missing second path param attempt_id in props: %v", props)
	}
	req := schema["required"].([]string)
	if !slices.Contains(req, "job_id") || !slices.Contains(req, "attempt_id") {
		t.Fatalf("required = %v, want job_id and attempt_id", req)
	}
	if len(spec.PathParams) != 2 {
		t.Fatalf("PathParams = %+v, want 2 bindings", spec.PathParams)
	}
}

func TestASTDiscoveryIgnoresNonToolDefAndNestedSwitches(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	src := `package sample
type doctorCheck struct { Name string }
type ToolDef struct { Name string }
func dummy() {
	_ = doctorCheck{Name: "not_a_tool"}
	_ = ToolDef{Name: "direct_tool"}
	_ = []ToolDef{{Name: "slice_tool"}}
}
func isWidgetSubcommand(arg string) bool {
	switch arg {
	case "list", "get":
		switch "nested" {
		case "inner_only":
			return true
		}
		return true
	default:
		return false
	}
}
`
	file, err := parser.ParseFile(fset, "sample.go", src, 0)
	if err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	tools := map[string]bool{}
	collectMCPToolsFromAST(file, tools)
	if !tools["direct_tool"] || !tools["slice_tool"] {
		t.Fatalf("missing expected ToolDef names: %v", tools)
	}
	if tools["not_a_tool"] {
		t.Fatalf("collected non-ToolDef struct literal Name: %v", tools)
	}
	nonToolLit := &ast.CompositeLit{
		Type: ast.NewIdent("doctorCheck"),
		Elts: []ast.Expr{
			&ast.KeyValueExpr{
				Key:   ast.NewIdent("Name"),
				Value: &ast.BasicLit{Kind: token.STRING, Value: `"not_a_tool"`},
			},
		},
	}
	if got := extractToolDefName(nonToolLit); got != "" {
		t.Fatalf("extractToolDefName(doctorCheck) = %q, want empty", got)
	}

	cmds := map[string]bool{}
	collectSubcommandsFromFunc(file, "widget", "isWidgetSubcommand", cmds)
	if !cmds["widget list"] || !cmds["widget get"] {
		t.Fatalf("missing expected outer switch subcommands: %v", cmds)
	}
	if cmds["widget inner_only"] {
		t.Fatalf("collected nested switch case as subcommand: %v", cmds)
	}
}

func TestEvaluateParityRejectsContradictoryExcludedPolicy(t *testing.T) {
	t.Parallel()
	ops := map[string]resolvedOperation{
		"LegacyOp": {OperationID: "LegacyOp", Method: "POST", Path: "/v1/control/legacy"},
	}
	manifest := SurfaceManifest{
		Version: 1,
		Spec:    "api/openapi/control-v1.yaml",
		Operations: map[string]OperationPolicy{
			"LegacyOp": {
				MCPTool:        "missing_legacy_tool",
				ExcludedReason: "deprecated",
			},
		},
	}
	report := evaluateParity(manifest, ops, map[string]bool{}, map[string]bool{})
	joined := strings.Join(report.Violations, "\n")
	if !strings.Contains(joined, "contradictory manifest operationId LegacyOp") {
		t.Errorf("expected contradictory manifest violation, got:\n%s", joined)
	}
	if !strings.Contains(joined, "MCP tool \"missing_legacy_tool\" not registered") {
		t.Errorf("expected missing MCP tool violation, got:\n%s", joined)
	}
}

func TestLoadOpenAPIPathItemAndResolveSchemaRefErrors(t *testing.T) {
	t.Parallel()
	specYAML := `openapi: 3.1.0
paths:
  /v1/control/widgets/{id}:
    summary: Widget resource
    description: Path-level description
    servers:
      - url: https://control.example.test
    parameters:
      - name: id
        in: path
        required: true
        schema:
          type: string
      - name: cursor
        in: query
        schema:
          type: string
    get:
      operationId: GetWidget
      parameters:
        - name: cursor
          in: query
          description: Operation override
          schema:
            type: string
components:
  schemas:
    CycleA:
      $ref: "#/components/schemas/CycleB"
    CycleB:
      $ref: "#/components/schemas/CycleA"
`
	specFile := filepath.Join(t.TempDir(), "spec.yaml")
	if err := os.WriteFile(specFile, []byte(specYAML), 0o600); err != nil {
		t.Fatalf("write spec: %v", err)
	}
	ops, components, err := loadOpenAPIOperations(specFile)
	if err != nil {
		t.Fatalf("loadOpenAPIOperations: %v", err)
	}
	op, ok := ops["GetWidget"]
	if !ok {
		t.Fatalf("missing GetWidget operation: %+v", ops)
	}
	if len(op.Op.Parameters) != 2 {
		t.Fatalf("expected 2 merged parameters (path id + overridden cursor), got %+v", op.Op.Parameters)
	}
	if _, err := resolveSchemaRef(map[string]any{"$ref": "#/components/schemas/CycleA"}, components, 0); err == nil {
		t.Fatal("expected error on cyclic $ref exceeding max depth")
	}
	if _, err := resolveSchemaRef(map[string]any{"$ref": "#/components/schemas/DoesNotExist"}, components, 0); err == nil {
		t.Fatal("expected error on unresolved $ref")
	}
}
