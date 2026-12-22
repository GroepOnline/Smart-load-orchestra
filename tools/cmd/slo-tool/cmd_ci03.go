package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/ci03"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/codegen"
)

func runGenerateHTTPAPITests(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("generate-httpapi-tests", stderr)
	dir := fs.String("dir", "", "Target plane directory (defaults to current working directory)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	targetDir := *dir
	if targetDir == "" {
		wd, err := os.Getwd()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "generate-httpapi-tests: %v\n", err)
			return 1
		}
		targetDir = wd
	}
	if err := codegen.WriteHTTPAPITests(targetDir); err != nil {
		_, _ = fmt.Fprintf(stderr, "generate-httpapi-tests: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "Generated %s\n", filepath.Join(targetDir, "transport_gen_test.go"))
	return 0
}

func runGenerateControlCRUDAdapters(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("generate-control-crud-adapters", stderr)
	repoRoot := fs.String("repo-root", "", "Repository root directory (defaults to nearest ancestor containing go.mod)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	root := *repoRoot
	if root == "" {
		found, err := findRepoRootFromWD()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "generate-control-crud-adapters: %v\n", err)
			return 1
		}
		root = found
	}
	if err := codegen.WriteControlCRUDAdapters(root); err != nil {
		_, _ = fmt.Fprintf(stderr, "generate-control-crud-adapters: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "Generated control CRUD adapters under %s\n", filepath.Join(root, "internal", "httpapi", "control"))
	return 0
}

func findRepoRootFromWD() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not locate go.mod from working directory")
		}
		dir = parent
	}
}

func runCI03WorkloadScan(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("ci03-workload-scan", stderr)
	reposRoot := fs.String("repos-root", "", "Workspace directory containing GroepOnline repositories")
	output := fs.String("output", filepath.Join("docs", "ci03", "workload-catalog.json"), "Output catalog JSON path")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *reposRoot == "" {
		_, _ = fmt.Fprintln(stderr, "ci03-workload-scan: --repos-root is required")
		return 2
	}
	return ci03.RunWorkloadScan(*reposRoot, *output, stdout, stderr)
}

func runCheckCI03Catalog(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check-ci03-catalog", stderr)
	catalog := fs.String("catalog", filepath.Join("docs", "ci03", "workload-catalog.json"), "Catalog index JSON path")
	schema := fs.String("schema", filepath.Join("docs", "ci03", "workload-catalog.schema.json"), "Catalog JSON schema path")
	sample := fs.String("sample", "", "Optional workload sample JSON path")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if fs.NArg() > 0 && !fs.Changed("catalog") {
		*catalog = fs.Arg(0)
	}
	return ci03.RunCheckCatalog(*catalog, *schema, *sample, stdout, stderr)
}
