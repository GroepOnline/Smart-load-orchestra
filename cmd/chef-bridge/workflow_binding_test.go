package main

import (
	"strings"
	"testing"
)

func TestValidatePortableWorkflowCommandAcceptsExactRunStep(t *testing.T) {
	content := directWorkflowBlobForTests()
	if err := validatePortableWorkflowCommand(content, gitBlobSHA1(content), "test", "go test ./..."); err != nil {
		t.Fatalf("exact portable command rejected: %v", err)
	}
}

func TestValidatePortableWorkflowCommandFailClosed(t *testing.T) {
	valid := directWorkflowBlobForTests()
	cases := map[string]struct {
		content []byte
		jobID   string
		command string
	}{
		"command missing":                    {content: valid, jobID: "test", command: "go test ./pkg/..."},
		"job missing":                        {content: valid, jobID: "missing", command: "go test ./..."},
		"multiline command":                  {content: valid, jobID: "test", command: "go test ./...\n"},
		"github expression command":          {content: valid, jobID: "test", command: "go test ${{ inputs.pkg }}"},
		"duplicate run step":                 {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"unsupported env step":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        env:\n          X: y\n"), jobID: "test", command: "go test ./..."},
		"valid plus unsupported duplicate":   {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n        env:\n          X: y\n"), jobID: "test", command: "go test ./..."},
		"workflow env unsupported":           {content: []byte("env:\n  X: y\njobs:\n  test:\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"job env unsupported":                {content: []byte("jobs:\n  test:\n    env:\n      X: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"job defaults unsupported":           {content: []byte("jobs:\n  test:\n    defaults:\n      run:\n        shell: bash\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"malformed yaml":                     {content: []byte("jobs:\n  test: [\n"), jobID: "test", command: "go test ./..."},
		"second yaml document":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n---\njobs: {}\n"), jobID: "test", command: "go test ./..."},
		"step shell unsupported":             {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        shell: bash\n"), jobID: "test", command: "go test ./..."},
		"step working directory unsupported": {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: pkg\n"), jobID: "test", command: "go test ./..."},
		"step if unsupported":                {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        if: github.event_name == 'push'\n"), jobID: "test", command: "go test ./..."},
		"duplicate yaml key":                 {content: []byte("jobs:\n  test:\n    steps: []\n    steps: []\n"), jobID: "test", command: "go test ./..."},
		"alias unsupported":                  {content: []byte("x: &a yes\njobs:\n  test:\n    steps:\n      - *a\n"), jobID: "test", command: "go test ./..."},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := validatePortableWorkflowCommand(tc.content, gitBlobSHA1(tc.content), tc.jobID, tc.command); err == nil {
				t.Fatal("invalid workflow command binding accepted")
			}
		})
	}
}

func TestValidatePortableWorkflowCommandRejectsBlobMismatch(t *testing.T) {
	content := directWorkflowBlobForTests()
	if err := validatePortableWorkflowCommand(content, strings.Repeat("0", 40), "test", "go test ./..."); err == nil {
		t.Fatal("blob identity mismatch accepted")
	}
}

func TestValidatePortableWorkflowCommandAcceptsLiveLikeWorkflowShape(t *testing.T) {
	content := []byte(`name: UI Anti-Slop Gate
on:
  pull_request:
    branches: [dev, main]
permissions:
  contents: read
concurrency:
  group: ui-slop-gate-${{ github.ref }}
  cancel-in-progress: true
jobs:
  ui-slop-gate:
    name: Verify anti-slop UI contract & linter tests
    runs-on:
      group: chefgroep-ci-ephemeral
      labels: chefgroep-ci-oci
    timeout-minutes: 10
    steps:
      - name: Checkout repository
        uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
      - name: Run anti-slop linter unit tests
        run: python3 -m unittest tests/test_check_ui_slop.py -v
      - name: Scan UI primitives
        run: python3 scripts/check-ui-slop.py --format github web/components/ui
`)
	if err := validatePortableWorkflowCommand(content, gitBlobSHA1(content), "ui-slop-gate", "python3 -m unittest tests/test_check_ui_slop.py -v"); err != nil {
		t.Fatalf("live-like portable workflow shape rejected: %v", err)
	}
}
