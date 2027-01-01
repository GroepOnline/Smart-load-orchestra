package codegen

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// ParityReport summarizes OpenAPI-to-MCP/CLI surface verification findings.
type ParityReport struct {
	TotalOperations int
	CoveredMCP      int
	CoveredCLI      int
	Excluded        int
	Violations      []string
}

// CheckSurfaceParity verifies that every control-plane operation in the OpenAPI
// contract is accounted for in the surface manifest, and that every declared
// MCP tool and chef-cli command actually exists in Go source.
func CheckSurfaceParity(repoRoot, manifestPath string) (ParityReport, error) {
	if strings.TrimSpace(manifestPath) == "" {
		manifestPath = filepath.Join(repoRoot, filepath.FromSlash(DefaultSurfaceManifestPath))
	}
	manifest, err := LoadSurfaceManifest(manifestPath)
	if err != nil {
		return ParityReport{}, err
	}
	ops, _, err := loadOpenAPIOperations(resolveSpecPath(repoRoot, manifest))
	if err != nil {
		return ParityReport{}, err
	}
	mcpTools, err := discoverMCPTools(filepath.Join(repoRoot, "internal", "mcpadapter"))
	if err != nil {
		return ParityReport{}, err
	}
	cliCmds, err := discoverCLICommands(repoRoot)
	if err != nil {
		return ParityReport{}, err
	}
	return evaluateParity(manifest, ops, mcpTools, cliCmds), nil
}

func evaluateParity(manifest SurfaceManifest, ops map[string]resolvedOperation, mcpTools, cliCmds map[string]bool) ParityReport {
	report := ParityReport{TotalOperations: len(ops)}
	opIDs := make([]string, 0, len(ops))
	for id := range ops {
		opIDs = append(opIDs, id)
	}
	slices.Sort(opIDs)
	for _, opID := range opIDs {
		evaluateOperationParity(opID, ops[opID], manifest, mcpTools, cliCmds, &report)
	}
	checkStaleAndGenerated(manifest, ops, mcpTools, &report)
	return report
}

func evaluateOperationParity(opID string, op resolvedOperation, manifest SurfaceManifest, mcpTools, cliCmds map[string]bool, report *ParityReport) {
	policy, ok := manifest.Operations[opID]
	if !ok {
		report.Violations = append(report.Violations, fmt.Sprintf("uncovered operationId %s (%s %s): missing from %s", opID, op.Method, op.Path, DefaultSurfaceManifestPath))
		return
	}
	mcpName := strings.TrimSpace(policy.MCPTool)
	cliName := strings.TrimSpace(policy.CLICommand)
	excl := strings.TrimSpace(policy.ExcludedReason)
	if mcpName == "" && cliName == "" && excl == "" {
		report.Violations = append(report.Violations, fmt.Sprintf("uncovered operationId %s: manifest declares neither mcp_tool, cli_command, nor excluded_reason", opID))
		return
	}
	if excl != "" {
		if mcpName != "" || cliName != "" {
			report.Violations = append(report.Violations, fmt.Sprintf("contradictory manifest operationId %s: excluded_reason cannot be combined with mcp_tool or cli_command", opID))
		} else {
			report.Excluded++
			return
		}
	}
	if mcpName != "" {
		report.CoveredMCP++
		if !mcpTools[mcpName] {
			report.Violations = append(report.Violations, fmt.Sprintf("uncovered operationId %s: MCP tool %q not registered in internal/mcpadapter", opID, mcpName))
		}
	}
	if cliName != "" {
		report.CoveredCLI++
		if !cliCmds[cliName] {
			report.Violations = append(report.Violations, fmt.Sprintf("uncovered operationId %s: CLI command %q not registered in internal/cliapp or internal/cli", opID, cliName))
		}
	}
}

func checkStaleAndGenerated(manifest SurfaceManifest, ops map[string]resolvedOperation, mcpTools map[string]bool, report *ParityReport) {
	manifestIDs := make([]string, 0, len(manifest.Operations))
	for id := range manifest.Operations {
		manifestIDs = append(manifestIDs, id)
	}
	slices.Sort(manifestIDs)
	for _, id := range manifestIDs {
		if _, exists := ops[id]; !exists {
			report.Violations = append(report.Violations, fmt.Sprintf("stale manifest operationId %s: not found in OpenAPI spec", id))
		}
	}
	for _, group := range manifest.MCPGeneratedGroups {
		for _, tool := range group.Tools {
			if !mcpTools[tool.ToolName] {
				report.Violations = append(report.Violations, fmt.Sprintf("generated MCP tool %q (operationId %s) is not registered in internal/mcpadapter", tool.ToolName, tool.OperationID))
			}
		}
	}
}

func discoverMCPTools(dir string) (map[string]bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read mcpadapter dir %s: %w", dir, err)
	}
	tools := map[string]bool{}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", name, err)
		}
		collectMCPToolsFromAST(file, tools)
	}
	return tools, nil
}

func collectMCPToolsFromAST(file *ast.File, out map[string]bool) {
	helperFuncs := map[string]bool{
		"listTool":             true,
		"getByIDTool":          true,
		"bulkJobActionTool":    true,
		"scheduleActionTool":   true,
		"approvalDecisionTool": true,
		"systemPostActionTool": true,
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CompositeLit:
			if isToolDefType(node.Type) {
				if name := extractToolDefName(node); name != "" {
					out[name] = true
				}
			} else if isToolDefSliceType(node.Type) {
				for _, elt := range node.Elts {
					if elemLit, ok := elt.(*ast.CompositeLit); ok {
						if name := extractToolDefName(elemLit); name != "" {
							out[name] = true
						}
					}
				}
			}
		case *ast.CallExpr:
			ident, ok := node.Fun.(*ast.Ident)
			if !ok || !helperFuncs[ident.Name] || len(node.Args) == 0 {
				return true
			}
			if s, ok := stringLitValue(node.Args[0]); ok && s != "" {
				out[s] = true
			}
		}
		return true
	})
}

func isToolDefType(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name == "ToolDef"
	case *ast.SelectorExpr:
		return t.Sel != nil && t.Sel.Name == "ToolDef"
	default:
		return false
	}
}

func isToolDefSliceType(expr ast.Expr) bool {
	arr, ok := expr.(*ast.ArrayType)
	if !ok {
		return false
	}
	return isToolDefType(arr.Elt)
}

func extractToolDefName(lit *ast.CompositeLit) string {
	if lit.Type != nil && !isToolDefType(lit.Type) {
		return ""
	}
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok || key.Name != "Name" {
			continue
		}
		if val, ok := stringLitValue(kv.Value); ok {
			return val
		}
	}
	return ""
}

func discoverCLICommands(repoRoot string) (map[string]bool, error) {
	cmds := map[string]bool{}
	fset := token.NewFileSet()

	mainFile, err := parser.ParseFile(fset, filepath.Join(repoRoot, "internal", "cliapp", "main.go"), nil, 0)
	if err != nil {
		return nil, fmt.Errorf("parse internal/cliapp/main.go: %w", err)
	}
	collectTopLevelCLICommands(mainFile, cmds)

	subcommandSources := []struct {
		prefix   string
		relPath  string
		funcName string
	}{
		{"job", "internal/cliapp/job_attempts.go", "isJobSubcommand"},
		{"schedule", "internal/cliapp/schedule.go", "isScheduleSubcommand"},
		{"system", "internal/cliapp/system.go", "isSystemSubcommand"},
		{"enrollment", "internal/cliapp/ops/enrollment.go", "isEnrollmentSubcommand"},
		{"approval", "internal/cliapp/ops/approval.go", "isApprovalSubcommand"},
		{"ilb", "internal/cli/ilb/ilb.go", "isILBSubcommand"},
		{"event-trigger", "internal/cli/eventtrigger/event_trigger.go", "isEventTriggerSubcommand"},
		{"webhook", "internal/cliapp/webhook.go", "isWebhookSubcommand"},
		{"onboard", "internal/cli/onboard/onboard.go", "run"},
	}
	for _, src := range subcommandSources {
		if !cmds[src.prefix] {
			continue
		}
		fullPath := filepath.Join(repoRoot, filepath.FromSlash(src.relPath))
		file, err := parser.ParseFile(fset, fullPath, nil, 0)
		if err != nil {
			continue
		}
		collectSubcommandsFromFunc(file, src.prefix, src.funcName, cmds)
	}
	return cmds, nil
}

func collectTopLevelCLICommands(file *ast.File, out map[string]bool) {
	ast.Inspect(file, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok || len(vs.Names) == 0 || vs.Names[0].Name != "commands" || len(vs.Values) == 0 {
			return true
		}
		lit, ok := vs.Values[0].(*ast.CompositeLit)
		if !ok {
			return true
		}
		for _, elt := range lit.Elts {
			kv, ok := elt.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			if key, ok := stringLitValue(kv.Key); ok && key != "" {
				out[key] = true
			}
		}
		return false
	})
}

func collectSubcommandsFromFunc(file *ast.File, prefix, funcName string, out map[string]bool) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name == nil || fn.Name.Name != funcName || fn.Body == nil {
			continue
		}
		for _, stmt := range fn.Body.List {
			sw, ok := stmt.(*ast.SwitchStmt)
			if !ok || sw.Body == nil {
				continue
			}
			for _, clause := range sw.Body.List {
				cc, ok := clause.(*ast.CaseClause)
				if !ok {
					continue
				}
				for _, expr := range cc.List {
					if val, ok := stringLitValue(expr); ok && val != "" {
						out[prefix+" "+val] = true
					}
				}
			}
		}
	}
}

func stringLitValue(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	val, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return val, true
}
