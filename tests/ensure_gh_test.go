package tests

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const (
	ensureGHVersion    = "2.106.0"
	ensureGHAMD64SHA   = "a476449fa9625413c54a3734eded62e9e480e49f421ff08e7f3b3879c059a033"
	ensureGHARM64SHA   = "5e8a0c51e1a8345f36bd0b8bb88604b6a5388df16f3ab3e3b9b6d794fa223a67"
	ensureGHBinaryBody = "#!/usr/bin/env bash\necho \"gh version %s (test-%s)\"\n"
)

type ensureGHHarness struct {
	fakeBin     string
	runnerTemp  string
	githubPath  string
	curlLog     string
	shaLog      string
	archivePath string
}

func setupEnsureGHHarness(t *testing.T, unameMachine, archiveArch string) ensureGHHarness {
	t.Helper()
	tmp := t.TempDir()
	h := ensureGHHarness{
		fakeBin:     filepath.Join(tmp, "bin"),
		runnerTemp:  filepath.Join(tmp, "runner-temp"),
		githubPath:  filepath.Join(tmp, "github-path"),
		curlLog:     filepath.Join(tmp, "curl.log"),
		shaLog:      filepath.Join(tmp, "sha256sum.log"),
		archivePath: filepath.Join(tmp, "fixture.tar.gz"),
	}
	if err := os.MkdirAll(h.fakeBin, 0o755); err != nil {
		t.Fatalf("mkdir fakeBin: %v", err)
	}
	if err := os.MkdirAll(h.runnerTemp, 0o755); err != nil {
		t.Fatalf("mkdir runnerTemp: %v", err)
	}
	if err := os.WriteFile(h.githubPath, nil, 0o600); err != nil {
		t.Fatalf("create githubPath: %v", err)
	}

	linkSystemTools(t, h.fakeBin, []string{
		"bash", "mktemp", "rm", "grep", "tar", "gzip", "mkdir", "install", "head", "cp", "cat", "env",
	})
	writeEnsureGHStub(t, filepath.Join(h.fakeBin, "uname"), fmt.Sprintf("#!/usr/bin/env bash\necho %q\n", unameMachine))

	if archiveArch != "" {
		writeFakeGHArchive(t, h.archivePath, archiveArch)
	}
	curlScript := fmt.Sprintf(`#!/usr/bin/env bash
if [ "${1:-}" = "--help" ]; then
  echo "--retry-all-errors"
  exit 0
fi
printf '%%s\n' "$*" >> %q
while [ $# -gt 0 ]; do
  if [ "$1" = "-o" ]; then
    cp %q "$2"
    exit 0
  fi
  shift
done
exit 1
`, h.curlLog, h.archivePath)
	writeEnsureGHStub(t, filepath.Join(h.fakeBin, "curl"), curlScript)

	shaScript := fmt.Sprintf(`#!/usr/bin/env bash
cat >> %q
exit 0
`, h.shaLog)
	writeEnsureGHStub(t, filepath.Join(h.fakeBin, "sha256sum"), shaScript)
	return h
}

func linkSystemTools(t *testing.T, dstDir string, names []string) {
	t.Helper()
	for _, name := range names {
		src, err := exec.LookPath(name)
		if err != nil {
			t.Fatalf("look up required system tool %q: %v", name, err)
		}
		if err := os.Symlink(src, filepath.Join(dstDir, name)); err != nil {
			t.Fatalf("symlink %q: %v", name, err)
		}
	}
}

func writeEnsureGHStub(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write stub %s: %v", path, err)
	}
}

func writeFakeGHArchive(t *testing.T, dstPath, arch string) {
	t.Helper()
	f, err := os.Create(dstPath)
	if err != nil {
		t.Fatalf("create archive %s: %v", dstPath, err)
	}
	defer func() { _ = f.Close() }()

	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	payload := []byte(fmt.Sprintf(ensureGHBinaryBody, ensureGHVersion, arch))
	hdr := &tar.Header{
		Name: fmt.Sprintf("gh_%s_linux_%s/bin/gh", ensureGHVersion, arch),
		Mode: 0o755,
		Size: int64(len(payload)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatalf("write tar header: %v", err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatalf("write tar payload: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}
}

func runEnsureGHScript(t *testing.T, h ensureGHHarness) ([]byte, error) {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command(filepath.Join(h.fakeBin, "bash"), filepath.Join(root, "tools", "ensure-gh.sh"))
	cmd.Dir = root
	cmd.Env = []string{
		"PATH=" + h.fakeBin,
		"RUNNER_TEMP=" + h.runnerTemp,
		"GITHUB_PATH=" + h.githubPath,
	}
	return cmd.CombinedOutput()
}

func TestEnsureGHMultiArchSupported(t *testing.T) {
	t.Parallel()
	cases := []struct {
		uname    string
		wantArch string
		wantSHA  string
	}{
		{uname: "x86_64", wantArch: "amd64", wantSHA: ensureGHAMD64SHA},
		{uname: "amd64", wantArch: "amd64", wantSHA: ensureGHAMD64SHA},
		{uname: "aarch64", wantArch: "arm64", wantSHA: ensureGHARM64SHA},
		{uname: "arm64", wantArch: "arm64", wantSHA: ensureGHARM64SHA},
	}

	for _, tc := range cases {
		t.Run(tc.uname, func(t *testing.T) {
			t.Parallel()
			h := setupEnsureGHHarness(t, tc.uname, tc.wantArch)
			out, err := runEnsureGHScript(t, h)
			if err != nil {
				t.Fatalf("ensure-gh.sh failed for %s: %v\n%s", tc.uname, err, out)
			}

			wantVersion := fmt.Sprintf("gh version %s (test-%s)", ensureGHVersion, tc.wantArch)
			if !strings.Contains(string(out), wantVersion) {
				t.Fatalf("expected output to contain %q, got %q", wantVersion, string(out))
			}

			curlArgs, err := os.ReadFile(h.curlLog)
			if err != nil {
				t.Fatalf("read curl log: %v", err)
			}
			wantAsset := fmt.Sprintf("gh_%s_linux_%s.tar.gz", ensureGHVersion, tc.wantArch)
			for _, token := range []string{
				"https://github.com/cli/cli/releases/download/v" + ensureGHVersion + "/" + wantAsset,
				"--retry 5",
				"--retry-delay 2",
				"--connect-timeout 15",
				"--max-time 120",
			} {
				if !strings.Contains(string(curlArgs), token) {
					t.Errorf("curl invocation missing %q; got: %s", token, string(curlArgs))
				}
			}

			shaInput, err := os.ReadFile(h.shaLog)
			if err != nil {
				t.Fatalf("read sha256sum log: %v", err)
			}
			if !strings.HasPrefix(string(shaInput), tc.wantSHA+"  ") || !strings.Contains(string(shaInput), wantAsset) {
				t.Errorf("unexpected sha256sum input: got %q, want prefix %q and asset %q", string(shaInput), tc.wantSHA, wantAsset)
			}

			installedGH := filepath.Join(h.runnerTemp, "bin", "gh")
			if info, err := os.Stat(installedGH); err != nil || info.Mode()&0o111 == 0 {
				t.Errorf("expected executable %s to be installed (err=%v)", installedGH, err)
			}

			gotPath, err := os.ReadFile(h.githubPath)
			if err != nil {
				t.Fatalf("read GITHUB_PATH: %v", err)
			}
			if strings.TrimSpace(string(gotPath)) != filepath.Join(h.runnerTemp, "bin") {
				t.Errorf("GITHUB_PATH = %q, want %q", strings.TrimSpace(string(gotPath)), filepath.Join(h.runnerTemp, "bin"))
			}
		})
	}
}

func TestEnsureGHFailsClosedOnUnsupportedArch(t *testing.T) {
	t.Parallel()
	for _, uname := range []string{"s390x", "riscv64", "armv7l"} {
		t.Run(uname, func(t *testing.T) {
			t.Parallel()
			h := setupEnsureGHHarness(t, uname, "")
			out, err := runEnsureGHScript(t, h)
			if err == nil {
				t.Fatalf("expected ensure-gh.sh to fail closed for %s, but succeeded:\n%s", uname, out)
			}
			if !strings.Contains(string(out), "unsupported host architecture") || !strings.Contains(string(out), uname) {
				t.Errorf("expected clear unsupported-arch error mentioning %q, got: %s", uname, string(out))
			}
			if _, statErr := os.Stat(h.curlLog); !os.IsNotExist(statErr) {
				t.Errorf("expected curl not to be invoked for unsupported arch %s", uname)
			}
		})
	}
}

func TestEnsureScriptsMultiArchPolicy(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	matches, err := filepath.Glob(filepath.Join(root, "tools", "ensure-*.sh"))
	if err != nil {
		t.Fatalf("glob tools/ensure-*.sh: %v", err)
	}
	if len(matches) == 0 {
		t.Fatal("expected at least one tools/ensure-*.sh script")
	}

	for _, path := range matches {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		text := string(raw)
		rel, _ := filepath.Rel(root, path)
		for _, forbidden := range []string{"linux_amd64", "linux-amd64"} {
			if strings.Contains(text, forbidden) {
				t.Errorf("%s contains hardcoded single-arch token %q; must support both amd64 and arm64", rel, forbidden)
			}
		}
		for _, required := range []string{"uname -m", "x86_64", "aarch64", "amd64", "arm64", "sha256sum -c"} {
			if !strings.Contains(text, required) {
				t.Errorf("%s missing required multi-arch/verification token %q", rel, required)
			}
		}
	}
}

type ensureGHWorkflowDoc struct {
	Jobs     map[string]ensureGHWorkflowJob `yaml:"jobs"`
	Defaults ensureGHWorkflowDefaults       `yaml:"defaults"`
}

type ensureGHWorkflowDefaults struct {
	Run ensureGHWorkflowRunContext `yaml:"run"`
}

type ensureGHWorkflowRunContext struct {
	Shell            string `yaml:"shell"`
	WorkingDirectory string `yaml:"working-directory"`
}

type ensureGHWorkflowJob struct {
	RunsOn   any                      `yaml:"runs-on"`
	Strategy *ensureGHWorkflowStrat   `yaml:"strategy"`
	Steps    []ensureGHWorkflowStep   `yaml:"steps"`
	Defaults ensureGHWorkflowDefaults `yaml:"defaults"`
}

type ensureGHWorkflowStrat struct {
	Matrix any `yaml:"matrix"`
}

type ensureGHWorkflowStep struct {
	Name             string         `yaml:"name"`
	Uses             string         `yaml:"uses"`
	Run              string         `yaml:"run"`
	If               string         `yaml:"if"`
	ContinueOnError  any            `yaml:"continue-on-error"`
	WorkingDirectory string         `yaml:"working-directory"`
	Shell            string         `yaml:"shell"`
	With             map[string]any `yaml:"with"`
}

var (
	ghSubcmdRE = regexp.MustCompile(`(?:^|[;&|(` + "`" + `\s])gh\s+(?:api|release|run|workflow|attestation|label|pr|issue|repo|auth|cache|version|"\$\{)`)
	ghExecRE   = regexp.MustCompile(`["']gh["']\s*,\s*\[`)
)

func jobCanRunSelfHosted(job ensureGHWorkflowJob) bool {
	if raw, err := yaml.Marshal(job.RunsOn); err == nil && strings.Contains(string(raw), "self-hosted") {
		return true
	}
	if job.Strategy != nil && job.Strategy.Matrix != nil {
		if raw, err := yaml.Marshal(job.Strategy.Matrix); err == nil && strings.Contains(string(raw), "self-hosted") {
			return true
		}
	}
	return false
}

func stepInvokesGHCLI(run string) bool {
	for line := range strings.SplitSeq(run, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if ghSubcmdRE.MatchString(trimmed) || ghExecRE.MatchString(trimmed) {
			return true
		}
	}
	return false
}

func ensureGHUnconditional(step ensureGHWorkflowStep) bool {
	return strings.TrimSpace(step.If) == ""
}

func ensureGHCanMaskFailure(step ensureGHWorkflowStep) bool {
	if v, ok := step.ContinueOnError.(bool); ok {
		return v
	}
	return step.ContinueOnError != nil
}

func ensureGHExplicitlyOptional(step ensureGHWorkflowStep) bool {
	v, ok := step.ContinueOnError.(bool)
	return ok && v
}

func ensureGHIsRootPath(value string) bool {
	switch strings.TrimSpace(value) {
	case "", ".", "./", "${{ github.workspace }}":
		return true
	default:
		return false
	}
}

func ensureGHIsCheckout(step ensureGHWorkflowStep) bool {
	if !strings.HasPrefix(step.Uses, "actions/checkout@") || !ensureGHUnconditional(step) || ensureGHCanMaskFailure(step) {
		return false
	}
	raw, exists := step.With["path"]
	if !exists {
		return true
	}
	path, ok := raw.(string)
	return ok && ensureGHIsRootPath(path)
}

func ensureGHEffectiveContext(step ensureGHWorkflowStep, job ensureGHWorkflowJob, doc ensureGHWorkflowDoc) ensureGHWorkflowRunContext {
	ctx := ensureGHWorkflowRunContext{Shell: step.Shell, WorkingDirectory: step.WorkingDirectory}
	if ctx.Shell == "" {
		ctx.Shell = job.Defaults.Run.Shell
	}
	if ctx.Shell == "" {
		ctx.Shell = doc.Defaults.Run.Shell
	}
	if ctx.WorkingDirectory == "" {
		ctx.WorkingDirectory = job.Defaults.Run.WorkingDirectory
	}
	if ctx.WorkingDirectory == "" {
		ctx.WorkingDirectory = doc.Defaults.Run.WorkingDirectory
	}
	return ctx
}

func ensureGHIsInstaller(step ensureGHWorkflowStep, job ensureGHWorkflowJob, doc ensureGHWorkflowDoc) bool {
	if !ensureGHUnconditional(step) {
		return false
	}
	switch strings.TrimSpace(step.Run) {
	case "bash tools/ensure-gh.sh", "bash ./tools/ensure-gh.sh":
	default:
		return false
	}
	ctx := ensureGHEffectiveContext(step, job, doc)
	switch strings.TrimSpace(ctx.Shell) {
	case "", "bash", "sh":
		return ensureGHIsRootPath(ctx.WorkingDirectory)
	default:
		return false
	}
}

func validateSelfHostedWorkflowEnsureGH(rel string, raw []byte) []string {
	var doc ensureGHWorkflowDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return []string{fmt.Sprintf("%s: parse YAML: %v", rel, err)}
	}
	jobNames := make([]string, 0, len(doc.Jobs))
	for name := range doc.Jobs {
		jobNames = append(jobNames, name)
	}
	slices.Sort(jobNames)

	var errs []string
	for _, name := range jobNames {
		job := doc.Jobs[name]
		if !jobCanRunSelfHosted(job) {
			continue
		}
		var checkedOut, installed, requiredInstall bool
		for _, step := range job.Steps {
			if ensureGHIsCheckout(step) {
				checkedOut = true
			}
			if checkedOut && ensureGHIsInstaller(step, job, doc) {
				installed = true
				requiredInstall = requiredInstall || !ensureGHCanMaskFailure(step)
			}
			if stepInvokesGHCLI(step.Run) && (!installed || (!requiredInstall && !ensureGHExplicitlyOptional(step))) {
				errs = append(errs, fmt.Sprintf("%s job %q invokes gh without a prior unconditional root checkout and standalone tools/ensure-gh.sh (non-masked for mandatory consumers)", rel, name))
				break
			}
		}
	}
	return errs
}

func TestWorkflowsEnsureGHOnSelfHostedRunners(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	var workflows []string
	for _, pattern := range []string{"*.yml", "*.yaml"} {
		matches, globErr := filepath.Glob(filepath.Join(root, ".github", "workflows", pattern))
		if globErr != nil {
			t.Fatalf("glob workflows %s: %v", pattern, globErr)
		}
		workflows = append(workflows, matches...)
	}
	slices.Sort(workflows)
	if len(workflows) == 0 {
		t.Fatal("expected at least one workflow under .github/workflows/")
	}

	for _, path := range workflows {
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("read %s: %v", path, readErr)
		}
		rel, _ := filepath.Rel(root, path)
		for _, violation := range validateSelfHostedWorkflowEnsureGH(rel, raw) {
			t.Error(violation)
		}
	}
}

func TestValidateSelfHostedWorkflowEnsureGHDetectsMissingGuard(t *testing.T) {
	t.Parallel()
	badMissingEnsure := []byte(`
jobs:
  prune:
    runs-on: ["self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"]
    steps:
      - name: Call gh api
        run: gh api repos/org/repo/actions/caches
`)
	if errs := validateSelfHostedWorkflowEnsureGH("bad.yml", badMissingEnsure); len(errs) != 1 {
		t.Fatalf("expected 1 violation for missing ensure-gh.sh, got %v", errs)
	}

	badMissingCheckout := []byte(`
jobs:
  prune:
    runs-on: ["self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"]
    steps:
      - name: Ensure gh
        run: bash tools/ensure-gh.sh
      - name: Call gh api
        run: gh api repos/org/repo/actions/caches
`)
	if errs := validateSelfHostedWorkflowEnsureGH("bad.yml", badMissingCheckout); len(errs) != 1 {
		t.Fatalf("expected 1 violation for missing checkout, got %v", errs)
	}

	goodHostedOnly := []byte(`
jobs:
  hosted:
    runs-on: ubuntu-24.04
    steps:
      - name: Call gh api
        run: gh api repos/org/repo/actions/caches
`)
	if errs := validateSelfHostedWorkflowEnsureGH("good.yml", goodHostedOnly); len(errs) != 0 {
		t.Fatalf("expected 0 violations for GitHub-hosted runner, got %v", errs)
	}
}

func TestEnsureGHRejectsActualChecksumMismatchBeforeInstall(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ machine, arch string }{{"x86_64", "amd64"}, {"aarch64", "arm64"}} {
		t.Run(tc.arch, func(t *testing.T) {
			h := setupEnsureGHHarness(t, tc.machine, tc.arch)
			if err := os.Remove(filepath.Join(h.fakeBin, "sha256sum")); err != nil {
				t.Fatal(err)
			}
			linkSystemTools(t, h.fakeBin, []string{"sha256sum"})
			out, err := runEnsureGHScript(t, h)
			if err == nil || !strings.Contains(string(out), "FAILED") {
				t.Fatalf("want real checksum failure for fake archive, got err=%v output=%s", err, out)
			}
			if _, err := os.Stat(filepath.Join(h.runnerTemp, "bin", "gh")); !os.IsNotExist(err) {
				t.Fatalf("unexpected install after invalid hash: %v", err)
			}
			if got, err := os.ReadFile(h.githubPath); err != nil || len(got) != 0 {
				t.Fatalf("GITHUB_PATH changed after invalid hash: %q, err=%v", got, err)
			}
		})
	}
}

func TestEnsureGHUsesPreinstalledWithoutDownloading(t *testing.T) {
	t.Parallel()
	h := setupEnsureGHHarness(t, "riscv64", "")
	writeEnsureGHStub(t, filepath.Join(h.fakeBin, "gh"), "#!/usr/bin/env bash\necho 'gh version 2.106.0 (preinstalled)'\n")
	out, err := runEnsureGHScript(t, h)
	if err != nil || !strings.Contains(string(out), "gh version 2.106.0 (preinstalled)") {
		t.Fatalf("want existing gh, got err=%v output=%s", err, out)
	}
	if _, err := os.Stat(h.curlLog); !os.IsNotExist(err) {
		t.Fatalf("existing gh unexpectedly downloaded: %v", err)
	}
	if got, err := os.ReadFile(h.githubPath); err != nil || len(got) != 0 {
		t.Fatalf("existing gh changed GITHUB_PATH: %q, err=%v", got, err)
	}
}

func TestEnsureGHWorkflowGuardRejectsNonInstallers(t *testing.T) {
	t.Parallel()
	const checkout = "      - uses: actions/checkout@pin\n"
	const ensure = "      - run: bash tools/ensure-gh.sh\n"
	const consume = "      - run: gh api repos/org/repo/actions/caches\n"
	const base = "jobs:\n  probe:\n    runs-on: [self-hosted, Linux, ARM64]\n"
	for _, tc := range []struct {
		name, defaults, steps string
		want                  int
	}{
		{name: "standalone", steps: checkout + ensure + consume},
		{name: "echo only", steps: checkout + "      - run: echo tools/ensure-gh.sh\n" + consume, want: 1},
		{name: "comment only", steps: checkout + "      - run: |\n          # bash tools/ensure-gh.sh\n          true\n" + consume, want: 1},
		{name: "conditional", steps: checkout + "      - if: false\n        run: bash tools/ensure-gh.sh\n" + consume, want: 1},
		{name: "shell masking", steps: checkout + "      - run: bash tools/ensure-gh.sh || true\n" + consume, want: 1},
		{name: "earlier gh same step", steps: checkout + "      - run: gh api repos/org/repo; bash tools/ensure-gh.sh\n", want: 1},
		{name: "conditional checkout", steps: "      - if: false\n        uses: actions/checkout@pin\n" + ensure + consume, want: 1},
		{name: "nested checkout", steps: checkout + "        with:\n          path: nested\n" + ensure + consume, want: 1},
		{name: "masked checkout", steps: checkout + "        continue-on-error: true\n" + ensure + consume, want: 1},
		{name: "step cwd", steps: checkout + ensure + "        working-directory: nested\n" + consume, want: 1},
		{name: "inherited workflow cwd", defaults: "defaults:\n  run:\n    working-directory: nested\n", steps: checkout + ensure + consume, want: 1},
		{name: "inherited workflow shell", steps: checkout + ensure + consume, want: 1, defaults: "defaults:\n  run:\n    shell: python\n"},
		{name: "explicit root override", defaults: "defaults:\n  run:\n    working-directory: nested\n", steps: checkout + ensure + "        working-directory: .\n" + consume},
		{name: "masked installer mandatory consumer", steps: checkout + ensure + "        continue-on-error: true\n" + consume, want: 1},
		{name: "masked installer optional consumer", steps: checkout + ensure + "        continue-on-error: true\n" + consume + "        continue-on-error: true\n"},
		{name: "later mandatory consumer", steps: checkout + ensure + "        continue-on-error: true\n" + consume + "        continue-on-error: true\n" + consume, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.defaults + base + "    steps:\n" + tc.steps)
			if errs := validateSelfHostedWorkflowEnsureGH("fixture.yml", raw); len(errs) != tc.want {
				t.Fatalf("got %d violations, want %d: %v", len(errs), tc.want, errs)
			}
		})
	}
}
