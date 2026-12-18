package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type targetSpec struct {
	label string
	path  string
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("check-ci03-catalog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	schemaFlag := fs.String("schema", "", "schema path (default: workload-catalog.schema.json next to the catalog)")
	sampleFlag := fs.String("sample", "", "also validate this sample catalog against the same schema and checks")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	catalogPath := "docs/ci03/workload-catalog.json"
	if fs.NArg() > 0 {
		catalogPath = fs.Arg(0)
	}
	targets := []targetSpec{{label: "catalog", path: catalogPath}}
	if *sampleFlag != "" {
		targets = append(targets, targetSpec{label: "sample", path: *sampleFlag})
	}
	var allErrors []string
	for _, t := range targets {
		schemaPath := *schemaFlag
		if schemaPath == "" {
			schemaPath = filepath.Join(filepath.Dir(t.path), "workload-catalog.schema.json")
		}
		catalog, errs, err := validateCatalog(t.path, schemaPath)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "%s: cannot validate: %v\n", t.label, err)
			return 2
		}
		if len(errs) > 0 {
			for _, e := range errs {
				allErrors = append(allErrors, fmt.Sprintf("%s: %s", t.label, e))
			}
		} else {
			workloads, _ := catalog["workloads"].([]any)
			_, _ = fmt.Fprintf(stdout, "ci03 %s ok: workloads=%d counts=%v\n", t.label, len(workloads), catalog["counts"])
		}
	}
	if len(allErrors) > 0 {
		_, _ = fmt.Fprintln(stderr, strings.Join(allErrors, "\n"))
		return 1
	}
	return 0
}

func resolveShardPath(dir, shardName string) (string, error) {
	if filepath.IsAbs(shardName) || containsParentTraversal(shardName) {
		return "", fmt.Errorf("path must stay inside the catalog directory")
	}
	absDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(filepath.Join(absDir, shardName))
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absDir, resolved)
	if err != nil || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path must stay inside the catalog directory")
	}
	return resolved, nil
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
