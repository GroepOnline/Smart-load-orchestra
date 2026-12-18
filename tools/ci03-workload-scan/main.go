package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/tools/ci03"
)

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ci03-workload-scan", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reposRoot := fs.String("repos-root", "", "root directory containing repository checkouts")
	output := fs.String("output", "", "output path for the sharded catalog manifest JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *reposRoot == "" || *output == "" {
		_, _ = fmt.Fprintln(stderr, "error: --repos-root and --output are required")
		return 2
	}
	rows, errs, sourceRepos, required := ci03.Scan(*reposRoot)
	counts := map[string]int{
		"conditional":    0,
		"go-candidate":   0,
		"no-go-excluded": 0,
		"review-gap":     0,
	}
	for _, row := range rows {
		if fit, ok := row["fit"].(string); ok {
			if _, known := counts[fit]; known {
				counts[fit]++
			}
		}
	}
	if errs == nil {
		errs = []ci03.ScanError{}
	}
	catalog := map[string]any{
		"catalog_version": "ci03-o1-o3/v3",
		"scope":           "evidence snapshot only; no runtime cutover, deployment, secret, DNS, Cloudflare, or host mutation",
		"admission_semantics": map[string]any{
			"catalog_role":               "workload_inventory_only",
			"runtime_authority":          "ci-runners exact-head workflow trust/capability classification",
			"required_contract":          "READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION",
			"event_semantics_duplicated": false,
		},
		"required_source_repositories": required,
		"source_repositories":          sourceRepos,
		"counts":                       counts,
		"workload_count":               len(rows),
		"errors":                       errs,
		"workloads":                    rows,
	}
	if err := ci03.WriteShardedCatalog(catalog, *output); err != nil {
		_, _ = fmt.Fprintf(stderr, "error writing catalog: %v\n", err)
		return 2
	}
	_, _ = fmt.Fprintf(stdout, "workloads=%d errors=%d counts=%v\n", len(rows), len(errs), counts)
	if len(errs) > 0 {
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
