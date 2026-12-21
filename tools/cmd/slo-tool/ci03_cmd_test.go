package main

import (
	"bytes"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func sloRepoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to resolve caller path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", ".."))
}

func TestCI03AndRatchetSubcommands(t *testing.T) {
	t.Parallel()
	root := sloRepoRoot(t)

	cases := []struct {
		name     string
		args     []string
		wantRC   int
		wantOut  string
		checkErr bool
	}{
		{
			name:   "check-no-new-python passes on repo root",
			args:   []string{"check-no-new-python", "--root", root},
			wantRC: 0,
		},
		{
			name:   "check-no-new-python help",
			args:   []string{"check-no-new-python", "--help"},
			wantRC: 0,
		},
		{
			name: "check-ci03-shadow-canary passes on repo fixtures",
			args: []string{
				"check-ci03-shadow-canary",
				"--cohort", filepath.Join(root, "docs", "ci03", "shadow-cohort.json"),
				"--policy", filepath.Join(root, "configs", "canary", "chefgroep-status.json"),
			},
			wantRC:  0,
			wantOut: "ci03 shadow canary alignment ok:",
		},
		{
			name:   "check-ci03-shadow-canary bad flag",
			args:   []string{"check-ci03-shadow-canary", "--unknown-flag"},
			wantRC: 2,
		},
		{
			name: "check-ci03-shadow-coverage passes on repo fixtures",
			args: []string{
				"check-ci03-shadow-coverage",
				"--cohort", filepath.Join(root, "docs", "ci03", "shadow-cohort.json"),
				"--incumbent", filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl"),
				"--orchestrator", filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl"),
			},
			wantRC:  0,
			wantOut: "ci03 shadow coverage ok:",
		},
		{
			name:   "check-ci03-shadow-coverage bad flag",
			args:   []string{"check-ci03-shadow-coverage", "--unknown-flag"},
			wantRC: 2,
		},
		{
			name:    "generate-ci03-shadow-fixtures validates repo fixtures",
			args:    []string{"generate-ci03-shadow-fixtures", "--root", root},
			wantRC:  0,
			wantOut: "ci03 shadow fixtures ok:",
		},
		{
			name:   "generate-ci03-shadow-fixtures bad flag",
			args:   []string{"generate-ci03-shadow-fixtures", "--unknown-flag"},
			wantRC: 2,
		},
		{
			name:   "bench-dispatch-truncated help",
			args:   []string{"bench-dispatch-truncated", "--help"},
			wantRC: 0,
		},
		{
			name:   "bench-dispatch-truncated bad flag",
			args:   []string{"bench-dispatch-truncated", "--unknown-flag"},
			wantRC: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var stdout, stderr bytes.Buffer
			rc := run(tc.args, strings.NewReader(""), &stdout, &stderr)
			if rc != tc.wantRC {
				t.Fatalf("args=%v: expected rc=%d, got %d; stdout=%q stderr=%q", tc.args, tc.wantRC, rc, stdout.String(), stderr.String())
			}
			if tc.wantOut != "" && !strings.Contains(stdout.String(), tc.wantOut) {
				t.Fatalf("args=%v: expected stdout containing %q, got %q", tc.args, tc.wantOut, stdout.String())
			}
		})
	}
}
