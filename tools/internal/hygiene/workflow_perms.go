// Package hygiene implements repository and workflow hygiene checks.
package hygiene

import (
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v3"
)

// CheckWorkflowPermissions validates that none of the provided GitHub Actions
// workflow YAML files declare top-level write permissions.
// Returns 0 if all files pass, 1 if any file has top-level write permissions,
// or 2 if any file cannot be read or is invalid YAML.
func CheckWorkflowPermissions(paths []string, stderr io.Writer) int {
	exitCode := 0
	for _, path := range paths {
		rc := checkSingleWorkflow(path, stderr)
		if rc == 2 {
			exitCode = 2
		} else if rc != 0 && exitCode == 0 {
			exitCode = 1
		}
	}
	return exitCode
}

func checkSingleWorkflow(path string, stderr io.Writer) int {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "FAIL: cannot read %s: %v\n", path, err)
		return 2
	}
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		_, _ = fmt.Fprintf(stderr, "FAIL: %s is not valid YAML: %v\n", path, err)
		return 2
	}
	root, ok := doc.(map[string]any)
	if !ok {
		return 0
	}
	if hasTopLevelWrite(root["permissions"]) {
		_, _ = fmt.Fprintf(
			stderr,
			"FAIL: %s declares workflow-level write permissions; set top-level permissions: {} and scope write permissions to the narrowest job with comments\n",
			path,
		)
		return 1
	}
	return 0
}

func hasTopLevelWrite(perms any) bool {
	if s, ok := perms.(string); ok {
		return s == "write-all"
	}
	m, ok := perms.(map[string]any)
	if !ok {
		return false
	}
	for _, val := range m {
		if s, ok := val.(string); ok && s == "write" {
			return true
		}
	}
	return false
}
