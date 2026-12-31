package workflow

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

func TestPortableWorkflowBindingAllowsStrategyAndNeeds(t *testing.T) {
	workflowYAML := []byte(`name: Matrix CI
on: [push]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
        with:
          persist-credentials: false
      - run: go build ./...
  test:
    needs: [build]
    if: github.event_name == 'push' && matrix.os == 'linux' && needs.build.result == 'success'
    runs-on: ubuntu-latest
    strategy:
      fail-fast: true
      max-parallel: 2
      matrix:
        os: [linux, darwin]
        go: ["1.25", "1.26"]
        include:
          - os: linux
            go: "1.26"
            race: "true"
        exclude:
          - os: darwin
            go: "1.25"
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
        with:
          persist-credentials: false
      - run: go test ./...
`)
	blobSHA := gitBlobSHA1(workflowYAML)
	root, err := ParseWorkflowYAMLDocument(workflowYAML)
	if err != nil {
		t.Fatalf("ParseWorkflowYAMLDocument: %v", err)
	}
	pushEvent := policy.DirectTriggerEvent{Event: "push", Repo: "GroepOnline/Smart-load-orchestra", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	if err := ValidateDirectWorkflowJobIf(root, "test", pushEvent); err != nil {
		t.Fatalf("ValidateDirectWorkflowJobIf(matrix/needs): %v", err)
	}

	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(workflowYAML, blobSHA, "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBindingWithSecondaryResolver: %v", err)
	}
	if len(binding.Needs) != 1 || binding.Needs[0] != "build" {
		t.Fatalf("binding.Needs = %v, want [build]", binding.Needs)
	}
	if binding.Strategy == nil || binding.Strategy.Matrix == nil {
		t.Fatalf("binding.Strategy = %+v, want non-nil matrix", binding.Strategy)
	}
	if binding.Strategy.FailFast == nil || !*binding.Strategy.FailFast {
		t.Fatalf("FailFast = %v, want true", binding.Strategy.FailFast)
	}
	if binding.Strategy.MaxParallel == nil || *binding.Strategy.MaxParallel != 2 {
		t.Fatalf("MaxParallel = %v, want 2", binding.Strategy.MaxParallel)
	}
	if len(binding.Strategy.Matrix.Dimensions["os"]) != 2 || len(binding.Strategy.Matrix.Include) != 1 || len(binding.Strategy.Matrix.Exclude) != 1 {
		t.Fatalf("Matrix = %+v, want 2 os dims, 1 include, 1 exclude", binding.Strategy.Matrix)
	}
}

func TestPortableWorkflowStrategyAndNeedsValidationFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		snippet string
		wantErr string
	}{
		{
			name:    "unknown needs target",
			snippet: "    needs: [nonexistent]\n",
			wantErr: "unknown workflow job",
		},
		{
			name:    "self needs reference",
			snippet: "    needs: test\n",
			wantErr: "depend on itself",
		},
		{
			name:    "invalid max-parallel",
			snippet: "    strategy:\n      max-parallel: 0\n",
			wantErr: "positive integer",
		},
		{
			name:    "unsupported strategy key",
			snippet: "    strategy:\n      unknown-key: true\n",
			wantErr: "unsupported",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content := []byte("name: CI\non: [push]\njobs:\n  test:\n" + tc.snippet + "    runs-on: ubuntu-latest\n    steps:\n      - run: go test ./...\n")
			_, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestEvaluateWorkflowIfExpressionWithMatrixStrategyNeedsContext(t *testing.T) {
	pushEvent := policy.DirectTriggerEvent{Event: "push", Repo: "GroepOnline/Smart-load-orchestra", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	evalCtx := &WorkflowIfEvalContext{
		Matrix:   map[string]string{"os": "linux", "go": "1.26"},
		Strategy: map[string]string{"fail-fast": "true", "job-index": "0"},
		Needs:    map[string]string{"build.result": "success"},
	}

	ok, err := EvaluateWorkflowIfExpressionWithContext(
		"github.event_name == 'push' && matrix.os == 'linux' && strategy.fail-fast == 'true' && needs.build.result == 'success'",
		pushEvent,
		evalCtx,
	)
	if err != nil || !ok {
		t.Fatalf("eval matching context = (%v, %v), want (true, nil)", ok, err)
	}

	ok, err = EvaluateWorkflowIfExpressionWithContext("matrix.os == 'darwin'", pushEvent, evalCtx)
	if err != nil || ok {
		t.Fatalf("eval non-matching matrix = (%v, %v), want (false, nil)", ok, err)
	}

	// Short-circuit: false github.event_name skips even before evaluating matrix.*.
	root, err := ParseWorkflowYAMLDocument([]byte(workflowBindingIfTestContent("github.event_name == 'pull_request' && matrix.os == 'linux'", "")))
	if err != nil {
		t.Fatalf("ParseWorkflowYAMLDocument: %v", err)
	}
	if err := ValidateDirectWorkflowJobIf(root, "test", pushEvent); err == nil || !strings.Contains(err.Error(), "skipped") {
		t.Fatalf("short-circuit skip err = %v, want skipped", err)
	}
}
