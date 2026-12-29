package workflow

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidatePortableWorkflowCommandAcceptsExactRunStep(t *testing.T) {
	content := directWorkflowBlobForTests()
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err != nil {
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
		"command missing":                   {content: valid, jobID: "test", command: "go test ./pkg/..."},
		"job missing":                       {content: valid, jobID: "missing", command: "go test ./..."},
		"multiline command":                 {content: valid, jobID: "test", command: "go test ./...\n"},
		"github expression command":         {content: valid, jobID: "test", command: "go test ${{ inputs.pkg }}"},
		"github runtime env command":        {content: []byte("jobs:\n  test:\n    steps:\n      - run: 'test \"$GITHUB_SHA\" != \"\"'\n"), jobID: "test", command: "test \"$GITHUB_SHA\" != \"\""},
		"runner runtime env command":        {content: []byte("jobs:\n  test:\n    steps:\n      - run: echo ${RUNNER_OS}\n"), jobID: "test", command: "echo ${RUNNER_OS}"},
		"script path command":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: echo $0\n"), jobID: "test", command: "echo $0"},
		"bash source command":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: echo ${BASH_SOURCE[0]}\n"), jobID: "test", command: "echo ${BASH_SOURCE[0]}"},
		"duplicate run step":                {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"missing checkout":                  {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"run before checkout":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: echo pre\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"duplicate checkout":                {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"checkout credentials default":      {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"checkout credentials empty":        {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with: {}\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"valid plus unsupported duplicate":  {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n        env:\n          X: y\n"), jobID: "test", command: "go test ./..."},
		"workflow env expression":           {content: []byte("env:\n  X: ${{ github.sha }}\njobs:\n  test:\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"workflow env not mapping":          {content: []byte("env: []\njobs:\n  test:\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"job env non-string":                {content: []byte("jobs:\n  test:\n    env:\n      X: true\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"step env non-string":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        env:\n          X: 1\n"), jobID: "test", command: "go test ./..."},
		"invalid env name":                  {content: []byte("jobs:\n  test:\n    env:\n      BAD-NAME: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"github runtime env override":       {content: []byte("jobs:\n  test:\n    env:\n      GITHUB_OUTPUT: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"runner runtime env override":       {content: []byte("jobs:\n  test:\n    env:\n      RUNNER_OS: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"runtime path override":             {content: []byte("jobs:\n  test:\n    env:\n      PATH: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"runtime cache override":            {content: []byte("jobs:\n  test:\n    env:\n      GOCACHE: y\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"checkout env unsupported":          {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n        env:\n          X: y\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"job defaults unsupported":          {content: []byte("jobs:\n  test:\n    defaults:\n      run:\n        shell: bash\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"malformed yaml":                    {content: []byte("jobs:\n  test: [\n"), jobID: "test", command: "go test ./..."},
		"second yaml document":              {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n---\njobs: {}\n"), jobID: "test", command: "go test ./..."},
		"step shell unsupported":            {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        shell: sh\n"), jobID: "test", command: "go test ./..."},
		"step shell expression unsupported": {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        shell: ${{ matrix.shell }}\n"), jobID: "test", command: "go test ./..."},
		"step shell non-string unsupported": {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        shell: true\n"), jobID: "test", command: "go test ./..."},
		"working directory absolute":        {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: /tmp/pkg\n"), jobID: "test", command: "go test ./..."},
		"working directory parent escape":   {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: ../pkg\n"), jobID: "test", command: "go test ./..."},
		"working directory expression":      {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: ${{ github.workspace }}/pkg\n"), jobID: "test", command: "go test ./..."},
		"working directory empty segment":   {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: pkg//sub\n"), jobID: "test", command: "go test ./..."},
		"working directory whitespace":      {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        working-directory: 'pkg sub'\n"), jobID: "test", command: "go test ./..."},
		"step if unsupported":               {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n        if: github.event_name == 'push'\n"), jobID: "test", command: "go test ./..."},
		"expression in later run step":      {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: echo ${{ github.sha }}\n"), jobID: "test", command: "go test ./..."},
		"github runtime env in later step":  {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: echo \"$GITHUB_SHA\"\n"), jobID: "test", command: "go test ./..."},
		"runner runtime env in later step":  {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: echo ${RUNNER_OS}\n"), jobID: "test", command: "go test ./..."},
		"script path in later step":         {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: echo $0\n"), jobID: "test", command: "go test ./..."},
		"bash source in later step":         {content: []byte("jobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: echo ${BASH_SOURCE[0]}\n"), jobID: "test", command: "go test ./..."},
		"checkout tag unsupported":          {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@v4\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"checkout option unsupported":       {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          fetch-depth: 0\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"other uses unsupported":            {content: []byte("jobs:\n  test:\n    steps:\n      - uses: actions/setup-python@1234567890123456789012345678901234567890\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout zero":                      {content: []byte("jobs:\n  test:\n    timeout-minutes: 0\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout negative":                  {content: []byte("jobs:\n  test:\n    timeout-minutes: -1\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout string":                    {content: []byte("jobs:\n  test:\n    timeout-minutes: '10'\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout expression":                {content: []byte("jobs:\n  test:\n    timeout-minutes: ${{ inputs.timeout }}\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout float":                     {content: []byte("jobs:\n  test:\n    timeout-minutes: 1.5\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"timeout overflow":                  {content: []byte("jobs:\n  test:\n    timeout-minutes: 153722867280912931\n    steps:\n      - run: go test ./...\n"), jobID: "test", command: "go test ./..."},
		"duplicate yaml key":                {content: []byte("jobs:\n  test:\n    steps: []\n    steps: []\n"), jobID: "test", command: "go test ./..."},
		"alias unsupported":                 {content: []byte("x: &a yes\njobs:\n  test:\n    steps:\n      - *a\n"), jobID: "test", command: "go test ./..."},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(tc.content, gitBlobSHA1(tc.content), tc.jobID, tc.command, nil, nil); err == nil {
				t.Fatal("invalid workflow command binding accepted")
			}
		})
	}
}

func TestPortableWorkflowRuntimeReferenceScan(t *testing.T) {
	rejected := []string{
		`echo $GITHUB_SHA`,
		`echo ${RUNNER_OS:-linux}`,
		`echo "x$0"`,
		`echo "${BASH_SOURCE[0]}"`,
		`echo "don't $GITHUB_SHA"`,
		`printf '$GITHUB_SHA\n'`,
		`printf "\$GITHUB_SHA\n"`,
		`printf 'literal $0\n'`,
	}
	for _, script := range rejected {
		if !portableWorkflowRuntimeReference(script) {
			t.Fatalf("runtime reference %q was not detected", script)
		}
	}
	accepted := []string{
		`echo portable`,
		`printf 'literal percent%%\n'`,
	}
	for _, script := range accepted {
		if portableWorkflowRuntimeReference(script) {
			t.Fatalf("literal/non-runtime script %q was rejected", script)
		}
	}
}

func TestPortableWorkflowExecutionCommandRunsIsolatedStepsInOrder(t *testing.T) {
	multilineContent := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: |
          export SMART_STEP_LEAK=1
          printf 'one\n' >> order.txt
`)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(multilineContent, gitBlobSHA1(multilineContent), "test", "export SMART_STEP_LEAK=1\nprintf 'one\\n' >> order.txt\n", nil, nil); err == nil {
		t.Fatal("multiline selector command accepted")
	}
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(multilineContent, gitBlobSHA1(multilineContent), "test", "export SMART_STEP_LEAK=1", nil, nil); err == nil {
		t.Fatal("selector prefix without exact full script accepted")
	}

	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - name: first
        run: export SMART_STEP_LEAK=1; printf 'one\n' >> order.txt
      - name: second
        run: |
          test -z "${SMART_STEP_LEAK+x}"
          printf 'two\n' >> order.txt
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "export SMART_STEP_LEAK=1; printf 'one\\n' >> order.txt", nil, nil)
	if err != nil {
		t.Fatalf("portable multistep workflow rejected: %v", err)
	}
	command := binding.Command
	if strings.Count(command, "\"$smart_step_shell\" -e") != 2 || strings.Count(command, "command -v bash") != 2 || !strings.Contains(command, "SMART_STEP_LEAK") || !strings.Contains(command, "order.txt") {
		t.Fatalf("generated command does not contain both exact default-shell scripts: %q", command)
	}
	dir := t.TempDir()
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated command failed: %v\n%s\ncommand=%q", err, out, command)
	}
	order, err := os.ReadFile(filepath.Join(dir, "order.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(order) != "one\ntwo\n" {
		t.Fatalf("step order/isolation evidence=%q", order)
	}
}

func TestPortableWorkflowExecutionBindingDerivesCheckoutFetchDepth(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
          fetch-depth: 0
      - run: go test ./...
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("full-history checkout binding rejected: %v", err)
	}
	if binding.CheckoutFetchDepth != 0 {
		t.Fatalf("checkout fetch depth=%d, want full-history depth 0", binding.CheckoutFetchDepth)
	}
}

func TestPortableWorkflowExecutionCommandAppliesExactEnvironmentPrecedence(t *testing.T) {
	content := []byte(`env:
  SMART_PORTABLE_GLOBAL: workflow
  SMART_PORTABLE_OVERRIDE: workflow
  SMART_PORTABLE_LITERAL: literal-$SMART_PORTABLE_GLOBAL
jobs:
  test:
    env:
      SMART_PORTABLE_OVERRIDE: job
      SMART_PORTABLE_JOB_ONLY: job
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: |-
          test "$CI" = true; printf '%s|%s|%s|%s\n' "$SMART_PORTABLE_GLOBAL" "$SMART_PORTABLE_OVERRIDE" "$SMART_PORTABLE_JOB_ONLY" "$SMART_PORTABLE_LITERAL" >> env-order.txt
      - run: |-
          printf '%s|%s\n' "$SMART_PORTABLE_OVERRIDE" "$SMART_PORTABLE_STEP_ONLY" >> env-order.txt
        env:
          SMART_PORTABLE_OVERRIDE: step
          SMART_PORTABLE_STEP_ONLY: step
      - run: |-
          test -z "${SMART_PORTABLE_STEP_ONLY+x}"
          printf '%s\n' "$SMART_PORTABLE_OVERRIDE" >> env-order.txt
`)
	selector := `test "$CI" = true; printf '%s|%s|%s|%s\n' "$SMART_PORTABLE_GLOBAL" "$SMART_PORTABLE_OVERRIDE" "$SMART_PORTABLE_JOB_ONLY" "$SMART_PORTABLE_LITERAL" >> env-order.txt`
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", selector, nil, nil)
	if err != nil {
		t.Fatalf("portable environment workflow rejected: %v", err)
	}
	command := binding.Command
	dir := t.TempDir()
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated environment command failed: %v\n%s\ncommand=%q", err, out, command)
	}
	evidence, err := os.ReadFile(filepath.Join(dir, "env-order.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(evidence) != "workflow|job|job|literal-$SMART_PORTABLE_GLOBAL\nstep|step\njob\n" {
		t.Fatalf("environment precedence/isolation evidence=%q", evidence)
	}
}

func TestPortableWorkflowExecutionCommandDefaultShellFallsBackToSh(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: printf 'fallback\n' > fallback.txt
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "printf 'fallback\\n' > fallback.txt", nil, nil)
	if err != nil {
		t.Fatalf("portable default-shell workflow rejected: %v", err)
	}
	command := binding.Command
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"env", "mktemp", "rm", "sh"} {
		target, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + bin}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated default-shell fallback command failed: %v\n%s\ncommand=%q", err, out, command)
	}
	evidence, err := os.ReadFile(filepath.Join(dir, "fallback.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(evidence) != "fallback\n" {
		t.Fatalf("default-shell fallback evidence=%q", evidence)
	}
}

func TestPortableWorkflowExecutionCommandPreservesPipefailDistinction(t *testing.T) {
	defaultContent := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: false | true
      - run: printf 'default-ok\n' > pipefail.txt
`)
	defaultBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(defaultContent, gitBlobSHA1(defaultContent), "test", "false | true", nil, nil)
	if err != nil {
		t.Fatalf("portable default-shell pipe workflow rejected: %v", err)
	}
	defaultCommand := defaultBinding.Command
	dir := t.TempDir()
	cmd := exec.Command("sh", "-c", defaultCommand)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("default-shell pipeline command failed: %v\n%s\ncommand=%q", err, out, defaultCommand)
	}
	if evidence, err := os.ReadFile(filepath.Join(dir, "pipefail.txt")); err != nil || string(evidence) != "default-ok\n" {
		t.Fatalf("default-shell pipeline evidence=%q err=%v", evidence, err)
	}

	explicitContent := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: false | true
        shell: bash
      - run: printf 'explicit-unreachable\n' > pipefail.txt
`)
	explicitBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(explicitContent, gitBlobSHA1(explicitContent), "test", "false | true", nil, nil)
	if err != nil {
		t.Fatalf("portable explicit-bash pipe workflow rejected: %v", err)
	}
	explicitCommand := explicitBinding.Command
	dir = t.TempDir()
	cmd = exec.Command("sh", "-c", explicitCommand)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("explicit-bash pipefail command unexpectedly succeeded: %s\ncommand=%q", out, explicitCommand)
	}
	if _, err := os.Stat(filepath.Join(dir, "pipefail.txt")); !os.IsNotExist(err) {
		t.Fatalf("explicit-bash pipefail step did not stop the workflow: %v", err)
	}
}

func TestPortableWorkflowExecutionCommandAppliesWorkingDirectoryAndBashShell(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: printf '%s\n' "$PWD" > cwd-evidence.txt
        working-directory: pkg
        shell: bash
      - run: |-
          test ! -e cwd-evidence.txt
          test -f pkg/cwd-evidence.txt
          case $- in *e*h*B*) ;; *) exit 1 ;; esac
          case $- in *c*|*s*) exit 1 ;; esac
          printf '%s\n' "$PWD" > root-cwd.txt
`)
	selector := `printf '%s\n' "$PWD" > cwd-evidence.txt`
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", selector, nil, nil)
	if err != nil {
		t.Fatalf("portable working-directory workflow rejected: %v", err)
	}
	command := binding.Command
	if strings.Count(command, "bash --noprofile --norc -eo pipefail") != 1 || strings.Count(command, "\"$smart_step_shell\" -e") != 1 || strings.Count(command, "cd -- ") != 1 {
		t.Fatalf("generated command does not use exact explicit/default shell forms and one working directory: %q", command)
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "pkg"), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generated working-directory command failed: %v\n%s\ncommand=%q", err, out, command)
	}
	stepEvidence, err := os.ReadFile(filepath.Join(dir, "pkg", "cwd-evidence.txt"))
	if err != nil {
		t.Fatal(err)
	}
	rootEvidence, err := os.ReadFile(filepath.Join(dir, "root-cwd.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(stepEvidence) != filepath.Join(dir, "pkg")+"\n" || string(rootEvidence) != dir+"\n" {
		t.Fatalf("working-directory evidence step=%q root=%q", stepEvidence, rootEvidence)
	}
}

func TestPortableWorkflowExecutionCommandStopsBeforeLaterSteps(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: exit 3
      - run: printf later > should-not-exist
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "exit 3", nil, nil)
	if err != nil {
		t.Fatalf("failing portable workflow rejected: %v", err)
	}
	command := binding.Command
	dir := t.TempDir()
	cmd := exec.Command("sh", "-c", command)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("failing first step unexpectedly succeeded: %s", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "should-not-exist")); !os.IsNotExist(err) {
		t.Fatalf("later step ran or stat failed unexpectedly: %v", err)
	}
}

func TestValidatePortableWorkflowCommandRejectsBlobMismatch(t *testing.T) {
	content := directWorkflowBlobForTests()
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, strings.Repeat("0", 40), "test", "go test ./...", nil, nil); err == nil {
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
        with:
          persist-credentials: false
      - name: Run anti-slop linter unit tests
        run: python3 -m unittest tests/test_check_ui_slop.py -v
      - name: Scan UI primitives
        run: python3 scripts/check-ui-slop.py --format github web/components/ui
`)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "ui-slop-gate", "python3 -m unittest tests/test_check_ui_slop.py -v", nil, nil); err != nil {
		t.Fatalf("live-like portable workflow shape rejected: %v", err)
	}
}

func TestPortableWorkflowExecutionBindingCheckoutFetchDepthExactness(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  int64
	}{
		{name: "positive integer", value: "2", want: 2},
		{name: "positive string integer", value: "'2'", want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n          fetch-depth: " + tc.value + "\n      - run: go test ./...\n")
			binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
			if err != nil {
				t.Fatalf("checkout fetch-depth %s rejected: %v", tc.value, err)
			}
			if binding.CheckoutFetchDepth != tc.want {
				t.Fatalf("checkout fetch depth=%d, want %d", binding.CheckoutFetchDepth, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		value string
	}{
		{name: "negative", value: "-1"},
		{name: "fractional", value: "1.5"},
		{name: "boolean", value: "true"},
		{name: "expression", value: "${{ github.event.inputs.depth }}"},
		{name: "empty", value: "''"},
		{name: "trailing whitespace string", value: "'2 '"},
	} {
		t.Run("reject "+tc.name, func(t *testing.T) {
			content := []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          persist-credentials: false\n          fetch-depth: " + tc.value + "\n      - run: go test ./...\n")
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err == nil {
				t.Fatalf("non-exact checkout fetch-depth %s accepted", tc.value)
			}
		})
	}
}

func TestPortableWorkflowExecutionBindingRejectsDuplicateCheckoutInputs(t *testing.T) {
	for _, input := range []string{
		"persist-credentials: false\n          persist-credentials: false",
		"fetch-depth: 1\n          fetch-depth: 2\n          persist-credentials: false",
	} {
		content := []byte("jobs:\n  test:\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n        with:\n          " + input + "\n      - run: go test ./...\n")
		if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err == nil {
			t.Fatalf("duplicate checkout input accepted: %s", input)
		}
	}
}

func TestPortableWorkflowExecutionBindingDerivesExactTimeout(t *testing.T) {
	content := []byte(`jobs:
  test:
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("portable timeout workflow rejected: %v", err)
	}
	if binding.ExecutionTimeoutSec == nil || *binding.ExecutionTimeoutSec != 600 {
		t.Fatalf("execution timeout=%v, want 600 seconds", binding.ExecutionTimeoutSec)
	}

	content = []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	binding, err = derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("portable workflow without timeout rejected: %v", err)
	}
	if binding.ExecutionTimeoutSec != nil {
		t.Fatalf("execution timeout=%v, want absent", *binding.ExecutionTimeoutSec)
	}
}

func TestPortableWorkflowExecutionBindingTimeoutTimerBoundary(t *testing.T) {
	content := []byte(`jobs:
  test:
    timeout-minutes: 153722867
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("maximum exact portable timeout rejected: %v", err)
	}
	if binding.ExecutionTimeoutSec == nil || *binding.ExecutionTimeoutSec != 9223372020 {
		t.Fatalf("maximum timeout seconds=%v, want 9223372020", binding.ExecutionTimeoutSec)
	}

	content = []byte(`jobs:
  test:
    timeout-minutes: 153722868
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err == nil {
		t.Fatal("timeout beyond the monotonic timer range accepted")
	}
}

func TestPortableWorkflowExecutionBindingDerivesPinnedToolchainRequirements(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020
        with:
          node-version: 22
      - uses: actions/setup-python@a26af69be951a213d495a4c3e4e4022e16d87065
        with:
          python-version: "3.12"
      - run: node --test
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "node --test", nil, nil)
	if err != nil {
		t.Fatalf("pinned toolchain workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 2 {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	if binding.ToolchainRequirements[0].Toolchain != "node" || binding.ToolchainRequirements[0].VersionSpec != "22" || binding.ToolchainRequirements[0].Action != "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020" {
		t.Fatalf("node requirement=%+v", binding.ToolchainRequirements[0])
	}
	if binding.ToolchainRequirements[1].Toolchain != "python" || binding.ToolchainRequirements[1].VersionSpec != "3.12" || binding.ToolchainRequirements[1].Action != "actions/setup-python@a26af69be951a213d495a4c3e4e4022e16d87065" {
		t.Fatalf("python requirement=%+v", binding.ToolchainRequirements[1])
	}
}

func TestPortableWorkflowExecutionBindingRejectsUnsupportedToolchainShape(t *testing.T) {
	base := `jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
%s
      - run: node --test
`
	cases := map[string]string{
		"unpinned setup node":      "      - uses: actions/setup-node@v4\n        with:\n          node-version: 22\n",
		"extra setup input":        "      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020\n        with:\n          node-version: 22\n          cache: npm\n",
		"range version":            "      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020\n        with:\n          node-version: ^22\n",
		"leading zero version":     "      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020\n        with:\n          node-version: \"022\"\n",
		"unsupported setup action": "      - uses: actions/setup-go@4b73464bb391ae46fd1688b7c8b23c3e4b84b122\n        with:\n          go-version: \"1.27\"\n",
		"setup after run":          "      - run: printf boot\n      - uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020\n        with:\n          node-version: 22\n",
	}
	for name, steps := range cases {
		content := []byte(fmt.Sprintf(base, steps))
		if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "node --test", nil, nil); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestPortableWorkflowJobIfDraftGuardShape(t *testing.T) {
	content := []byte(`jobs:
  test:
    if: github.event.pull_request.draft != true
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err != nil {
		t.Fatalf("exact draft guard rejected: %v", err)
	}

	unsupported := strings.Replace(string(content), "github.event.pull_request.draft != true", "vars.CI_ENABLED == 'true'", 1)
	content = []byte(unsupported)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err == nil {
		t.Fatal("non-deterministic job if expression accepted")
	}
}

func TestValidateDirectWorkflowJobIfUsesExactEventDraftProvenance(t *testing.T) {
	content := []byte(`on:
  pull_request:
jobs:
  test:
    if: github.event.pull_request.draft != true
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
	root, err := ParseWorkflowYAMLDocument(content)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateDirectWorkflowJobIf(root, "test", policy.DirectTriggerEvent{Event: "push"}); err != nil {
		t.Fatalf("push draft guard rejected: %v", err)
	}
	if err := ValidateDirectWorkflowJobIf(root, "test", policy.DirectTriggerEvent{Event: "merge_group"}); err != nil {
		t.Fatalf("merge_group draft guard rejected through exact null comparison: %v", err)
	}
	draft := false
	if err := ValidateDirectWorkflowJobIf(root, "test", policy.DirectTriggerEvent{Event: "pull_request", Draft: &draft}); err != nil {
		t.Fatalf("non-draft pull_request guard rejected: %v", err)
	}
	draft = true
	if err := ValidateDirectWorkflowJobIf(root, "test", policy.DirectTriggerEvent{Event: "pull_request", Draft: &draft}); err == nil {
		t.Fatal("draft pull_request admitted through draft guard")
	}
	if err := ValidateDirectWorkflowJobIf(root, "test", policy.DirectTriggerEvent{Event: "pull_request"}); err == nil {
		t.Fatal("pull_request without draft provenance admitted through draft guard")
	}
}

func TestPortableWorkflowExecutionBindingRealCloudflarePR19Workflow(t *testing.T) {
	content, err := os.ReadFile("testdata/cloudflare-pr19-deployment-verifier-ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, "bd69eeb192f7d16d54a9f9402a33dbbc74c6f8fd", "verify", "npm ci", nil, nil)
	if err != nil {
		t.Fatalf("real Cloudflare PR19 verify workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 || binding.ToolchainRequirements[0].Toolchain != "node" || binding.ToolchainRequirements[0].VersionSpec != "22" || binding.ToolchainRequirements[0].Action != "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020" {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	if binding.ExecutionTimeoutSec == nil || *binding.ExecutionTimeoutSec != 600 {
		t.Fatalf("timeout=%v, want 600", binding.ExecutionTimeoutSec)
	}
}

func TestValidateDirectWorkflowCommandBindingRealCloudflarePR19Positive(t *testing.T) {
	content, err := os.ReadFile("testdata/cloudflare-pr19-deployment-verifier-ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := &WorkflowClassificationWorkflow{
		Workflow:           ".github/workflows/deployment-verifier-ci.yml",
		BlobSHA:            "bd69eeb192f7d16d54a9f9402a33dbbc74c6f8fd",
		TriggerEvents:      []string{"workflow_dispatch", "pull_request", "push"},
		EventSemantics:     map[string]string{"workflow_dispatch": "OPERATOR_DISPATCH_EVENT", "pull_request": "CANDIDATE_MERGE_EVENT", "push": "EXACT_SOURCE_EVENT"},
		ExecutionSemantics: "MIXED_EVENT_SEMANTICS",
	}
	draft := false
	event := policy.DirectTriggerEvent{
		Event:      "pull_request",
		Action:     "synchronize",
		Repo:       "GroepOnline/cloudflare",
		Ref:        "feature",
		BaseRef:    "main",
		BaseSHA:    testDirectBeforeSHA,
		HeadSHA:    testDirectHeadSHA,
		PullNumber: 19,
		Draft:      &draft,
	}
	trigger := &policy.DirectTrigger{WorkflowPath: workflow.Workflow, JobID: "verify", Command: "npm ci"}
	resolver := &fakeTreeResolver{fileContent: content, fileSHA: workflow.BlobSHA, compareFiles: []string{workflow.Workflow}, compareRelation: "ahead"}
	binding, err := ValidateDirectWorkflowCommandBinding(context.Background(), resolver, event, trigger, workflow)
	if err != nil {
		t.Fatalf("real Cloudflare PR19 positive binding rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 || binding.ToolchainRequirements[0].Toolchain != "node" || binding.ToolchainRequirements[0].VersionSpec != "22" {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	if binding.Concurrency == nil || binding.Concurrency.Group != "Deployment verifier CI-19" || !binding.Concurrency.CancelInProgress {
		t.Fatalf("concurrency=%+v", binding.Concurrency)
	}

	draft = true
	if _, err := ValidateDirectWorkflowCommandBinding(context.Background(), resolver, event, trigger, workflow); err == nil {
		t.Fatal("draft pull_request admitted through the Cloudflare draft guard")
	}
}

func workflowBindingIfTestContent(jobIf, extraJobKeys string) []byte {
	return []byte(`name: deterministic-if
on: [push, pull_request]
jobs:
  test:
    if: "` + jobIf + `"
` + extraJobKeys + `    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
}

func validateWorkflowBindingIfTest(t *testing.T, content []byte, event policy.DirectTriggerEvent) error {
	t.Helper()
	blobSHA := gitBlobSHA1(content)
	workflow := &WorkflowClassificationWorkflow{
		Workflow:           ".github/workflows/deterministic-if.yml",
		BlobSHA:            blobSHA,
		TriggerEvents:      []string{"push", "pull_request"},
		EventSemantics:     map[string]string{"push": "EXACT_SOURCE_EVENT", "pull_request": "CANDIDATE_MERGE_EVENT"},
		ExecutionSemantics: "MIXED_EVENT_SEMANTICS",
	}
	trigger := &policy.DirectTrigger{WorkflowPath: workflow.Workflow, JobID: "test", Command: "go test ./..."}
	resolver := &fakeTreeResolver{fileContent: content, fileSHA: blobSHA, compareFiles: []string{workflow.Workflow}, compareRelation: "ahead"}
	_, err := ValidateDirectWorkflowCommandBinding(context.Background(), resolver, event, trigger, workflow)
	return err
}

func TestValidateDirectWorkflowJobIfDeterministicSourceEvents(t *testing.T) {
	draft := false
	pullEvent := policy.DirectTriggerEvent{Event: "pull_request", Action: "synchronize", Repo: "GroepOnline/private-evidence", Ref: "feature", PullNumber: 7, Draft: &draft}
	pushEvent := policy.DirectTriggerEvent{Event: "push", Action: "", Repo: "GroepOnline/private-evidence", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	tests := []struct {
		name       string
		expression string
		event      policy.DirectTriggerEvent
		wantAdmit  bool
	}{
		{"repository equality", "github.repository == 'GroepOnline/private-evidence'", pushEvent, true},
		{"repository equality ignores case", "github.repository == 'groeponline/PRIVATE-EVIDENCE'", pushEvent, true},
		{"event equality admits pull request", "github.event_name == 'pull_request'", pullEvent, true},
		{"event equality skips push", "github.event_name == 'pull_request'", pushEvent, false},
		{"same repository guard admits push", "github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository", pushEvent, true},
		{"same repository guard admits same repo pull request", "github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository", pullEvent, true},
		{"draft guard admits push through exact null comparison", "(github.event_name == 'pull_request' || github.event_name == 'push') && github.event.pull_request.draft != true", pushEvent, true},
		{"draft guard admits open pull request", "(github.event_name == 'pull_request' || github.event_name == 'push') && github.event.pull_request.draft != true", pullEvent, true},
		{"draft guard skips draft pull request", "(github.event_name == 'pull_request' || github.event_name == 'push') && github.event.pull_request.draft != true", func() policy.DirectTriggerEvent {
			event := pullEvent
			draft := true
			event.Draft = &draft
			return event
		}(), false},
		{"ref equality admits matching branch", "github.ref == 'refs/heads/main'", pushEvent, true},
		{"ref inequality skips matching branch", "github.ref != 'refs/heads/main'", pushEvent, false},
		{"startsWith ref skips branch", "startsWith(github.ref, 'refs/tags/v')", pushEvent, false},
		{"braced expression admits push", "${{ github.event_name == 'push' }}", pushEvent, true},
		{"not expression admits push", "!(github.event_name == 'pull_request')", pushEvent, true},
		{"string boolean comparison keeps exact types", "'true' == true", pushEvent, false},
		{"numeric string loose equality", "'1' == true", pushEvent, true},
		{"empty string loose equality", "'' == false", pushEvent, true},
		{"startsWith ignores case", "startsWith(github.ref, 'REFS/HEADS/')", pushEvent, true},
		{"escaped single quote equality", "'it''s exact' == 'it''s exact'", pushEvent, true},
		{"or operator preserves operand value in nested comparison", "(github.event_name || false) == 'push'", pushEvent, true},
		{"and operator preserves operand value in nested comparison", "(github.event_name && 'push') == 'push'", pushEvent, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateWorkflowBindingIfTest(t, workflowBindingIfTestContent(tc.expression, ""), tc.event)
			if tc.wantAdmit && err != nil {
				t.Fatalf("deterministic if condition rejected: %v", err)
			}
			if !tc.wantAdmit && err == nil {
				t.Fatal("false deterministic if condition admitted the job")
			}
		})
	}
}

func TestParseWorkflowIfExpressionBoundedFunctionNesting(t *testing.T) {
	expression := "'github'"
	for range maxWorkflowYAMLDepth + 1 {
		expression = "startsWith(" + expression + ", 'x')"
	}
	if _, err := parseWorkflowIfExpression(expression); err == nil || !strings.Contains(err.Error(), "bounded nesting depth") {
		t.Fatalf("deeply nested startsWith error = %v, want bounded nesting depth", err)
	}
}

func TestValidateDirectWorkflowJobIfUnsupportedExpressionsFailClosed(t *testing.T) {
	pushEvent := policy.DirectTriggerEvent{Event: "push", Repo: "GroepOnline/private-evidence", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	for name, expression := range map[string]string{
		"vars context":         "vars.TS_FLEET_STATUS_ENABLED == 'true'",
		"steps context":        "steps.creds.outputs.configured == 'true'",
		"always function":      "always()",
		"unsupported context":  "github.actor == 'ChefGroep'",
		"unsupported function": "endsWith(github.ref, 'main')",
		"malformed nesting":    "${{ github.event_name == 'push' }} extra",
		"unsupported operator": "github.event_name >= 'push'",
		"double quoted string": "github.event_name == \"push\"",
		"unterminated string":  "github.event_name == 'push",
		"empty braces":         "${{ }}",
		"inputs context":       "inputs.enabled == 'true'",
		"env context":          "env.CI == 'true'",
		"job context":          "job.status == 'success'",
		"runner context":       "runner.os == 'Linux'",
		"secrets context":      "secrets.X == 'true'",
		"matrix context":       "matrix.os == 'linux'",
		"needs context":        "needs.build.result == 'success'",
		"strategy context":     "strategy.job-index == 0",
		"numeric literal":      "1 == true",
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateWorkflowBindingIfTest(t, workflowBindingIfTestContent(expression, ""), pushEvent); err == nil {
				t.Fatalf("unsupported if expression %q accepted", expression)
			}
		})
	}
}

func TestValidateDirectWorkflowJobIfFalseSkipsBeforeUnsupportedJobShape(t *testing.T) {
	pushEvent := policy.DirectTriggerEvent{Event: "push", Repo: "GroepOnline/private-evidence", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	content := workflowBindingIfTestContent("github.event_name == 'pull_request'", "    needs: [upstream]\n")
	err := validateWorkflowBindingIfTest(t, content, pushEvent)
	if err == nil {
		t.Fatal("false deterministic if condition admitted a job with unsupported shape")
	}
	if !strings.Contains(err.Error(), "skipped") {
		t.Fatalf("false deterministic if condition did not skip before unsupported shape validation: %v", err)
	}
}

func TestEvaluatePortableWorkflowConcurrencyExactSourceEvents(t *testing.T) {
	content, err := os.ReadFile("testdata/cloudflare-pr19-deployment-verifier-ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	root, err := ParseWorkflowYAMLDocument(content)
	if err != nil {
		t.Fatal(err)
	}
	pull, err := evaluatePortableWorkflowConcurrency(root, ".github/workflows/deployment-verifier-ci.yml", policy.DirectTriggerEvent{Event: "pull_request", PullNumber: 19, Ref: "feature"})
	if err != nil {
		t.Fatalf("pull_request concurrency rejected: %v", err)
	}
	if pull.Group != "Deployment verifier CI-19" || !pull.CancelInProgress {
		t.Fatalf("pull_request concurrency=%+v", pull)
	}
	push, err := evaluatePortableWorkflowConcurrency(root, ".github/workflows/deployment-verifier-ci.yml", policy.DirectTriggerEvent{Event: "push", Ref: "refs/heads/main"})
	if err != nil {
		t.Fatalf("push concurrency rejected: %v", err)
	}
	if push.Group != "Deployment verifier CI-refs/heads/main" || push.CancelInProgress {
		t.Fatalf("push concurrency=%+v", push)
	}
}

func TestEvaluatePortableWorkflowConcurrencyFailClosed(t *testing.T) {
	base := `concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true
`
	for name, mutate := range map[string]func(string) string{
		"unsupported value context": func(in string) string {
			return strings.Replace(in, "github.ref", "github.sha", 1)
		},
		"vars context": func(in string) string {
			return strings.Replace(in, "github.ref", "vars.CI_GROUP", 1)
		},
		"inputs context": func(in string) string {
			return strings.Replace(in, "github.ref", "inputs.group", 1)
		},
		"unsupported cancel expression": func(in string) string {
			return strings.Replace(in, "cancel-in-progress: true", "cancel-in-progress: ${{ inputs.cancel }}", 1)
		},
		"queue option": func(in string) string {
			return strings.Replace(in, "cancel-in-progress: true", "cancel-in-progress: true\n  queue: max", 1)
		},
		"unterminated expression": func(in string) string {
			return strings.Replace(in, "github.ref }}", "github.ref", 1)
		},
		"unicode group": func(in string) string {
			return strings.Replace(in, "ci-", "ci-λ", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			root, err := ParseWorkflowYAMLDocument([]byte(mutate(base)))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := evaluatePortableWorkflowConcurrency(root, ".github/workflows/ci.yml", policy.DirectTriggerEvent{Event: "push", Ref: "refs/heads/main"}); err == nil {
				t.Fatal("unsupported concurrency shape accepted")
			}
		})
	}
}

func TestPortableWorkflowExecutionBindingDerivesExactUVToolchainVersion(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
          enable-cache: false
      - run: uv run --locked pytest
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "uv run --locked pytest", nil, nil)
	if err != nil {
		t.Fatalf("pinned uv toolchain workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	requirement := binding.ToolchainRequirements[0]
	if requirement.Toolchain != "uv" || requirement.VersionSpec != "0.13.15" || requirement.Action != "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951" {
		t.Fatalf("requirement=%+v", requirement)
	}
}

func TestPortableWorkflowExecutionBindingRejectsUnsupportedUVToolchainShapes(t *testing.T) {
	base := `jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
%s      - run: uv run --locked pytest
`
	for name, step := range map[string]string{
		"unpinned": `      - uses: astral-sh/setup-uv@v10
        with:
          version: '0.13.15'
          enable-cache: false
`,
		"omitted version": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          enable-cache: false
`,
		"latest version": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: latest
          enable-cache: false
`,
		"partial version": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13'
          enable-cache: false
`,
		"range version": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '>=0.13.7,<0.14.0'
          enable-cache: false
`,
		"version file": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version-file: pyproject.toml
          enable-cache: false
`,
		"omitted cache": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
`,
		"cache enabled": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
          enable-cache: true
`,
		"cache auto string": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
          enable-cache: auto
`,
		"extra input": `      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
          enable-cache: false
          checksum: abc
`,
	} {
		t.Run(name, func(t *testing.T) {
			content := []byte(fmt.Sprintf(base, step))
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "uv run --locked pytest", nil, nil); err == nil {
				t.Fatal("unsupported uv toolchain shape accepted")
			}
		})
	}
}

func TestPortableWorkflowExecutionBindingDerivesPinnedGoToolchainVersion(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version: '1.23.0'
          cache: false
      - run: go test ./...
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("pinned go toolchain workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	requirement := binding.ToolchainRequirements[0]
	if requirement.Toolchain != "go" || requirement.VersionSpec != "1.23.0" || requirement.Action != "actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff" {
		t.Fatalf("requirement=%+v", requirement)
	}
}

func TestPortableWorkflowExecutionBindingResolvesExactGoModVersionFile(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version-file: go.mod
          cache: false
      - run: go test ./...
`)
	goMod := []byte("module example.com/portable\n\ngo 1.23.0\n")
	calls := 0
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", func(path string) ([]byte, string, error) {
		calls++
		if path != "go.mod" {
			t.Fatalf("resolver path=%q", path)
		}
		return goMod, gitBlobSHA1(goMod), nil
	}, nil)
	if err != nil {
		t.Fatalf("go-version-file workflow rejected: %v", err)
	}
	if calls != 1 {
		t.Fatalf("resolver calls=%d, want exactly one", calls)
	}
	if len(binding.ToolchainRequirements) != 1 || binding.ToolchainRequirements[0].Toolchain != "go" || binding.ToolchainRequirements[0].VersionSpec != "1.23.0" {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", nil, nil); err == nil {
		t.Fatal("go-version-file accepted without immutable file resolution")
	}
}

func TestPortableWorkflowGoModVersionFileResolverFailClosed(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version-file: go.mod
          cache: false
      - run: go test ./...
`)
	goMod := []byte("module example.com/portable\n\ngo 1.23.0\n")
	for name, resolver := range map[string]portableWorkflowFileResolver{
		"resolver error": func(path string) ([]byte, string, error) {
			return nil, "", errors.New("not found")
		},
		"blob mismatch": func(path string) ([]byte, string, error) {
			return goMod, strings.Repeat("0", 40), nil
		},
		"malformed blob": func(path string) ([]byte, string, error) {
			return goMod, "not-a-blob", nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", resolver, nil)
			if !errors.Is(err, ErrWorkflowCommandBindingUnverified) {
				t.Fatalf("err=%v, want exact immutable resolution failure", err)
			}
		})
	}
}

func TestAuditPortableWorkflowJobGoModResolverEvidence(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version-file: go.mod
          cache: false
      - run: go test ./...
`)
	goMod := []byte("module example.com/portable\n\ngo 1.23.0\n")
	audit, err := AuditPortableWorkflowJobWithSecondaryResolver(content, "test", func(path string) ([]byte, string, error) {
		return goMod, gitBlobSHA1(goMod), nil
	}, nil)
	if err != nil {
		t.Fatalf("exact go.mod audit rejected: %v", err)
	}
	if len(audit.ToolchainRequirements) != 1 || audit.ToolchainRequirements[0].Toolchain != "go" || audit.ToolchainRequirements[0].VersionSpec != "1.23.0" {
		t.Fatalf("audit requirements=%+v", audit.ToolchainRequirements)
	}
	_, err = AuditPortableWorkflowJobWithSecondaryResolver(content, "test", func(path string) ([]byte, string, error) {
		return nil, "", errors.New("resolver unavailable")
	}, nil)
	if !errors.Is(err, ErrWorkflowCommandBindingUnverified) {
		t.Fatalf("resolver error=%v, want unverified evidence", err)
	}
}

func TestPortableWorkflowExecutionBindingDerivesMeasuredRadioGoModForm(t *testing.T) {
	content := []byte(`name: verify

on:
  push:
    branches: [main]
  pull_request:

permissions:
  contents: read

concurrency:
  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}

jobs:
  bridge-tests:
    runs-on:
      group: chefgroep-ci-ephemeral
      labels: chefgroep-ci-oci
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4.4.0
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff # v5
        with:
          go-version-file: go.mod
          cache: false
      - name: Verify
        run: bash scripts/verify.sh --skip-mirror=not-applicable
`)
	goMod := []byte("module github.com/GroepOnline/chefgroep-radio\n\ngo 1.27.4\n")
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "bridge-tests", "bash scripts/verify.sh --skip-mirror=not-applicable", func(path string) ([]byte, string, error) {
		return goMod, gitBlobSHA1(goMod), nil
	}, nil)
	if err != nil {
		t.Fatalf("measured radio go.mod workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 || binding.ToolchainRequirements[0].Toolchain != "go" || binding.ToolchainRequirements[0].VersionSpec != "1.27.4" {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
}

func TestPortableWorkflowExecutionBindingRejectsUnsupportedGoToolchainShapes(t *testing.T) {
	base := `jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
%s      - run: go test ./...
`
	resolver := func(path string) ([]byte, string, error) {
		content := []byte("module example.com/portable\n\ngo 1.23.0\n")
		return content, gitBlobSHA1(content), nil
	}
	for name, tc := range map[string]struct {
		step     string
		resolver portableWorkflowFileResolver
	}{
		"unpinned":            {step: "      - uses: actions/setup-go@v5\n        with:\n          go-version: '1.23.0'\n          cache: false\n", resolver: resolver},
		"range version":       {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '>=1.23.0'\n          cache: false\n", resolver: resolver},
		"partial version":     {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '1.23'\n          cache: false\n", resolver: resolver},
		"leading zero":        {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '1.023.0'\n          cache: false\n", resolver: resolver},
		"both version inputs": {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '1.23.0'\n          go-version-file: go.mod\n          cache: false\n", resolver: resolver},
		"non-root go.mod":     {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version-file: sub/go.mod\n          cache: false\n", resolver: resolver},
		"cache enabled":       {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '1.23.0'\n          cache: true\n", resolver: resolver},
		"extra input":         {step: "      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff\n        with:\n          go-version: '1.23.0'\n          cache: false\n          check-latest: true\n", resolver: resolver},
	} {
		t.Run(name, func(t *testing.T) {
			content := []byte(fmt.Sprintf(base, tc.step))
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", tc.resolver, nil); err == nil {
				t.Fatal("unsupported go toolchain shape accepted")
			}
		})
	}
}

func TestPortableWorkflowGoModVersionFileExactness(t *testing.T) {
	for name, goMod := range map[string]string{
		"partial go directive": "module example.com/portable\n\ngo 1.23\n",
		"toolchain directive":  "module example.com/portable\n\ngo 1.23.0\n\ntoolchain go1.23.1\n",
		"range directive":      "module example.com/portable\n\ngo >=1.23.0\n",
		"missing directive":    "module example.com/portable\n",
	} {
		t.Run(name, func(t *testing.T) {
			content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version-file: go.mod
          cache: false
      - run: go test ./...
`)
			mod := []byte(goMod)
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", func(path string) ([]byte, string, error) {
				return mod, gitBlobSHA1(mod), nil
			}, nil); err == nil {
				t.Fatal("non-exact go.mod version evidence accepted")
			}
		})
	}
}

func TestPortableWorkflowExecutionBindingDerivesPinnedRustToolchainComponents(t *testing.T) {
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca
        with:
          toolchain: 1.98.0
          components: rustfmt, clippy
      - run: cargo test --locked
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "cargo test --locked", nil, nil)
	if err != nil {
		t.Fatalf("pinned rust toolchain workflow rejected: %v", err)
	}
	if len(binding.ToolchainRequirements) != 1 {
		t.Fatalf("requirements=%+v", binding.ToolchainRequirements)
	}
	requirement := binding.ToolchainRequirements[0]
	if requirement.Toolchain != "rust" || requirement.VersionSpec != "1.98.0" || requirement.Action != "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca" {
		t.Fatalf("requirement=%+v", requirement)
	}
	if len(requirement.Components) != 2 || requirement.Components[0] != "clippy" || requirement.Components[1] != "rustfmt" {
		t.Fatalf("components=%+v", requirement.Components)
	}
}

func TestPortableWorkflowExecutionBindingRejectsUnsupportedRustToolchainShapes(t *testing.T) {
	base := `jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
%s      - run: cargo test --locked
`
	for name, step := range map[string]string{
		"unpinned":            "      - uses: dtolnay/rust-toolchain@master\n        with:\n          toolchain: 1.98.0\n",
		"range version":       "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: '>=1.98.0'\n",
		"partial version":     "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: 1.98\n",
		"unknown component":   "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: 1.98.0\n          components: miri\n",
		"duplicate component": "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: 1.98.0\n          components: rustfmt,rustfmt\n",
		"extra input":         "      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca\n        with:\n          toolchain: 1.98.0\n          components: rustfmt\n          target: x86_64-unknown-linux-gnu\n",
	} {
		t.Run(name, func(t *testing.T) {
			content := []byte(fmt.Sprintf(base, step))
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "cargo test --locked", nil, nil); err == nil {
				t.Fatal("unsupported rust toolchain shape accepted")
			}
		})
	}
}

func TestPortableWorkflowExecutionBindingDerivesSecondaryCheckout(t *testing.T) {
	content := []byte(`jobs:
  validate:
    steps:
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          persist-credentials: false
      - name: Checkout pinned design-system validator
        uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          repository: GroepOnline/design-system
          ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03
          path: .design-system-validator
          persist-credentials: false
      - run: python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json
`)
	resolver := func(owner, repo, headSHA string) (int64, string, string, error) {
		if owner != "GroepOnline" || repo != "design-system" || headSHA != "7a489b05d4d6de8e22e934dfa6368a86446dcf03" {
			t.Fatalf("unexpected secondary resolution %s/%s %s", owner, repo, headSHA)
		}
		return 1322419725, "public", strings.Repeat("e", 40), nil
	}
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "validate", "python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json", nil, resolver)
	if err != nil {
		t.Fatalf("exact secondary checkout binding rejected: %v", err)
	}
	if len(binding.SecondaryCheckouts) != 1 {
		t.Fatalf("secondary checkouts=%+v", binding.SecondaryCheckouts)
	}
	checkout := binding.SecondaryCheckouts[0]
	if checkout.Repository != "GroepOnline/design-system" || checkout.RepositoryID != 1322419725 || checkout.HeadSHA != "7a489b05d4d6de8e22e934dfa6368a86446dcf03" || checkout.TreeSHA != strings.Repeat("e", 40) || checkout.Path != ".design-system-validator" || checkout.FetchDepth != 1 {
		t.Fatalf("secondary checkout=%+v", checkout)
	}
}

func TestPortableWorkflowSecondaryCheckoutFailClosed(t *testing.T) {
	valid := []byte(`jobs:
  validate:
    steps:
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          persist-credentials: false
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          repository: GroepOnline/design-system
          ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03
          path: .design-system-validator
          persist-credentials: false
      - run: python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json
`)
	command := "python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json"
	resolver := func(owner, repo, headSHA string) (int64, string, string, error) {
		return 1322419725, "public", strings.Repeat("e", 40), nil
	}
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(valid, gitBlobSHA1(valid), "validate", command, nil, nil); err == nil {
		t.Fatal("secondary checkout without immutable resolver accepted")
	}
	privateResolver := func(owner, repo, headSHA string) (int64, string, string, error) {
		return 1322419725, "private", strings.Repeat("e", 40), nil
	}
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(valid, gitBlobSHA1(valid), "validate", command, nil, privateResolver); err == nil {
		t.Fatal("private credentialless secondary checkout accepted")
	}
	cases := map[string]string{
		"mutable ref":  `ref: main`,
		"missing ref":  ``,
		"missing path": `ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03`,
		"path traversal": `ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03
          path: ../validator`,
		"token input": `ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03
          path: .design-system-validator
          token: secret`,
	}
	for name, secondaryInputs := range cases {
		t.Run(name, func(t *testing.T) {
			content := []byte(`jobs:
  validate:
    steps:
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          persist-credentials: false
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          repository: GroepOnline/design-system
          ` + secondaryInputs + `
          persist-credentials: false
      - run: python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json
`)
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "validate", command, nil, resolver); err == nil {
				t.Fatal("invalid secondary checkout accepted")
			}
		})
	}
	content := []byte(`jobs:
  validate:
    steps:
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          persist-credentials: false
      - run: python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json
      - uses: actions/checkout@fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09
        with:
          repository: GroepOnline/design-system
          ref: 7a489b05d4d6de8e22e934dfa6368a86446dcf03
          path: .design-system-validator
          persist-credentials: false
`)
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "validate", command, nil, resolver); err == nil {
		t.Fatal("secondary checkout after first run step accepted")
	}
}
