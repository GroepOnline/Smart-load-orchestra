package main

import (
	"fmt"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/codegen"
)

func runGenerateMCPTools(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("generate-mcp-tools", stderr)
	repoRoot := fs.String("repo-root", "", "Repository root directory (defaults to nearest ancestor containing go.mod)")
	manifest := fs.String("manifest", "", "Path to control-surface-manifest.yaml (defaults to api/openapi/control-surface-manifest.yaml)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	root := *repoRoot
	if root == "" {
		found, err := findRepoRootFromWD()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "generate-mcp-tools: %v\n", err)
			return 1
		}
		root = found
	}
	written, err := codegen.WriteMCPTools(root, *manifest)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "generate-mcp-tools: %v\n", err)
		return 1
	}
	for _, path := range written {
		_, _ = fmt.Fprintf(stdout, "Generated %s\n", path)
	}
	return 0
}

func runCheckSurfaceParity(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check-surface-parity", stderr)
	repoRoot := fs.String("repo-root", "", "Repository root directory (defaults to nearest ancestor containing go.mod)")
	manifest := fs.String("manifest", "", "Path to control-surface-manifest.yaml (defaults to api/openapi/control-surface-manifest.yaml)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	root := *repoRoot
	if root == "" {
		found, err := findRepoRootFromWD()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "check-surface-parity: %v\n", err)
			return 1
		}
		root = found
	}
	report, err := codegen.CheckSurfaceParity(root, *manifest)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-surface-parity: %v\n", err)
		return 1
	}
	if len(report.Violations) > 0 {
		for _, v := range report.Violations {
			_, _ = fmt.Fprintf(stderr, "check-surface-parity: FAIL: %s\n", v)
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "check-surface-parity: PASS (%d operations: %d MCP, %d CLI, %d excluded)\n",
		report.TotalOperations, report.CoveredMCP, report.CoveredCLI, report.Excluded)
	return 0
}
