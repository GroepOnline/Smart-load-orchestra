package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
	gosync "github.com/GroepOnline/Smart-load-orchestra/tools/internal/sync"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func loadYAMLMap(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse yaml %s: %v", path, err)
	}
	return doc
}

func workflowStepByName(t *testing.T, job map[string]any, name string) map[string]any {
	t.Helper()
	steps, _ := job["steps"].([]any)
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		if step["name"] == name {
			return step
		}
	}
	t.Fatalf("step %q not found", name)
	return nil
}

func workflowStepByID(t *testing.T, job map[string]any, id string) map[string]any {
	t.Helper()
	steps, _ := job["steps"].([]any)
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		if step["id"] == id {
			return step
		}
	}
	t.Fatalf("step id %q not found", id)
	return nil
}

func buildSloToolBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "slo-tool")
	cmd := exec.Command("go", "build", "-o", bin, "./tools/cmd/slo-tool")
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build slo-tool: %v\n%s", err, out)
	}
	return bin
}

func TestPhase1WorkflowsHaveZeroPython3References(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	for _, rel := range []string{
		".github/workflows/auto-tag.yml",
		".github/workflows/error-to-insight.yml",
		".github/workflows/flaky-nightly.yml",
		".github/workflows/hygiene.yml",
		".github/workflows/release.yml",
		".github/workflows/sync-linear-notion.yml",
		".github/workflows/verify.yml",
		"tools/check-tooling-hygiene.sh",
		"tools/test-perf-report.sh",
	} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		if strings.Contains(string(raw), "python3") {
			t.Errorf("%s still contains python3 invocation", rel)
		}
	}
}

func TestAutoTaggerAndReleaseWorkflowContracts(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	autoDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/auto-tag.yml"))
	autoJobs := autoDoc["jobs"].(map[string]any)
	autoJob := autoJobs["auto-tag"].(map[string]any)

	// Verify all shell steps in auto-tag.yml pass bash -n.
	for _, raw := range autoJob["steps"].([]any) {
		step := raw.(map[string]any)
		runScript, ok := step["run"].(string)
		if !ok {
			continue
		}
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(runScript)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("auto-tag.yml step %v bash -n failed: %v\n%s", step["name"], err, out)
		}
	}

	compute := workflowStepByName(t, autoJob, "Validate verified main commit and compute next SemVer")["run"].(string)
	for _, want := range []string{
		`git merge-base --is-ancestor "$target" origin/main`,
		`VERIFY_PROFILE`,
		`GNUmakefile`,
		`slo-tool ghcr-check-tags --owner "$owner" --version "$image_version"`,
		`slo-tool next-semver --latest-tag "$latest_tag" --prerelease "$expected_profile" --full-messages`,
		`slo-tool release-evidence --target-sha "$target" --check-runs`,
		`slo-tool release-evidence --target-sha "$target" --check-runs-pending`,
		`slo-tool sort-workflow-runs`,
		`--expected-profile "$expected_profile"`,
		`deadline=$((SECONDS + 600))`,
	} {
		if !strings.Contains(compute, want) {
			t.Errorf("auto-tag.yml compute step missing %q", want)
		}
	}

	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	releaseJobs := releaseDoc["jobs"].(map[string]any)
	for jobID, rawJob := range releaseJobs {
		job := rawJob.(map[string]any)
		for _, rawStep := range job["steps"].([]any) {
			step := rawStep.(map[string]any)
			runScript, ok := step["run"].(string)
			if !ok {
				continue
			}
			if strings.Contains(runScript, "${{") {
				t.Errorf("release.yml %s/%v contains unsafe ${{ interpolation", jobID, step["name"])
			}
			cmd := exec.Command("bash", "-n")
			cmd.Stdin = strings.NewReader(runScript)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("release.yml %s/%v bash -n failed: %v\n%s", jobID, step["name"], err, out)
			}
		}
	}
}

func TestWorkflowProfileResolutionMatchesValidator(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	autoDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/auto-tag.yml"))
	autoCompute := workflowStepByName(
		t,
		autoDoc["jobs"].(map[string]any)["auto-tag"].(map[string]any),
		"Validate verified main commit and compute next SemVer",
	)["run"].(string)

	verifyDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/verify.yml"))
	verifyResolve := workflowStepByName(
		t,
		verifyDoc["jobs"].(map[string]any)["native-amd64"].(map[string]any),
		"Resolve active milestone verification profile",
	)["run"].(string)

	autoRe := regexp.MustCompile(`\[\[ ! "\$expected_profile" =~ (\^[^]]+\]\$) \]\]`).FindStringSubmatch(autoCompute)
	verifyRe := regexp.MustCompile(`\[\[ ! "\$profile" =~ (\^[^]]+\]\$) \]\]`).FindStringSubmatch(verifyResolve)
	if len(autoRe) != 2 || len(verifyRe) != 2 {
		t.Fatalf("missing profile regex in auto-tag.yml (%v) or verify.yml (%v)", autoRe, verifyRe)
	}
	autoCompiled := regexp.MustCompile(autoRe[1])
	verifyCompiled := regexp.MustCompile(verifyRe[1])

	candidates := []string{"m0", "m1", "m2", "m3", "m4", "m5", "m10", "m04", "m40", "v4", ""}
	for _, c := range candidates {
		want := c == "m0" || c == "m1" || c == "m2" || c == "m3" || c == "m4"
		if release.ValidProfileRe.MatchString(c) != want || autoCompiled.MatchString(c) != want || verifyCompiled.MatchString(c) != want {
			t.Errorf("profile regex mismatch for %q", c)
		}
	}
}

func TestOCIPublishStepWithStubbedDocker(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	sloToolBin := buildSloToolBinary(t)
	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	publishStep := workflowStepByID(
		t,
		releaseDoc["jobs"].(map[string]any)["publish-oci-image"].(map[string]any),
		"oci_publish",
	)
	runScript := publishStep["run"].(string)

	runOCI := func(version string, behavior map[string]map[string]any) (int, string, [][]string, map[string]string) {
		t.Helper()
		tmp := t.TempDir()
		repoDir := filepath.Join(tmp, "repo")
		if err := os.MkdirAll(repoDir, 0o755); err != nil {
			t.Fatal(err)
		}
		gitEnv := append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		runGit := func(args ...string) string {
			c := exec.Command("git", args...)
			c.Dir = repoDir
			c.Env = gitEnv
			out, err := c.CombinedOutput()
			if err != nil {
				t.Fatalf("git %v: %v\n%s", args, err, out)
			}
			return strings.TrimSpace(string(out))
		}
		runGit("init", "-q")
		if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("stub\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit("add", "README.md")
		runGit("commit", "-q", "-m", "init")
		target := runGit("rev-parse", "HEAD")
		runGit("tag", "v"+version, target)

		binDir := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sloToolBin, filepath.Join(binDir, "slo-tool")); err != nil {
			t.Fatal(err)
		}

		callsLog := filepath.Join(tmp, "docker-calls.jsonl")
		behaviorFile := filepath.Join(tmp, "inspect-behavior.json")
		behaviorBytes, _ := json.Marshal(behavior)
		if err := os.WriteFile(behaviorFile, behaviorBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		runnerTemp := filepath.Join(tmp, "runner-temp")
		if err := os.MkdirAll(runnerTemp, 0o755); err != nil {
			t.Fatal(err)
		}
		githubOutput := filepath.Join(tmp, "github-output")
		if err := os.WriteFile(githubOutput, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		dockerStub := `#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$DOCKER_CALLS_LOG"
case "${1:-} ${2:-} ${3:-}" in
  "login ghcr.io "*|"logout ghcr.io "*) cat >/dev/null; exit 0 ;;
  "buildx inspect "*) exit 1 ;;
  "buildx create "*|"buildx use "*|"buildx rm "*) exit 0 ;;
  "buildx imagetools create") exit 0 ;;
  "buildx imagetools inspect")
    ref="$4"
    entry="$(grep -F "\"$ref\"" "$DOCKER_INSPECT_BEHAVIOR" || true)"
    case "$ref" in
      *"$FAIL_REF_1"*) echo "$FAIL_ERR_1" >&2; exit 1 ;;
      *"$FAIL_REF_2"*) echo "$FAIL_ERR_2" >&2; exit 1 ;;
    esac
    if [[ "$*" == *"--format"* ]]; then
      printf '"%s"\n' "$EXISTING_DIGEST"
    fi
    exit 0
    ;;
  "buildx build "*)
    while (( $# )); do
      if [ "$1" = "--metadata-file" ]; then
        printf '{"containerimage.digest":"sha256:freshbuild000000000000000000000000000000000000000000000000000000"}\n' > "$2"
        shift 2
      else
        shift
      fi
    done
    exit 0
    ;;
esac
exit 99
`
		stubPath := filepath.Join(binDir, "docker")
		if err := os.WriteFile(stubPath, []byte(dockerStub), 0o755); err != nil {
			t.Fatal(err)
		}

		failRef1, failErr1 := "NONE_MATCH_1", ""
		failRef2, failErr2 := "NONE_MATCH_2", ""
		existingDigest := ""
		idx := 0
		for ref, spec := range behavior {
			if rc, _ := spec["rc"].(int); rc != 0 {
				if idx == 0 {
					failRef1 = ref
					failErr1, _ = spec["stderr"].(string)
				} else {
					failRef2 = ref
					failErr2, _ = spec["stderr"].(string)
				}
				idx++
			} else if d, ok := spec["digest"].(string); ok {
				existingDigest = d
			}
		}

		cmd := exec.Command("bash", "-euo", "pipefail", "-c", runScript)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"PATH="+binDir+":"+os.Getenv("PATH"),
			"DOCKER_CALLS_LOG="+callsLog,
			"DOCKER_INSPECT_BEHAVIOR="+behaviorFile,
			"FAIL_REF_1="+failRef1,
			"FAIL_ERR_1="+failErr1,
			"FAIL_REF_2="+failRef2,
			"FAIL_ERR_2="+failErr2,
			"EXISTING_DIGEST="+existingDigest,
			"RUNNER_TEMP="+runnerTemp,
			"GITHUB_OUTPUT="+githubOutput,
			"GITHUB_RUN_ID=42",
			"GITHUB_RUN_ATTEMPT=1",
			"GH_TOKEN=stub-token",
			"GITHUB_ACTOR=release-bot",
			"GITHUB_REPOSITORY_OWNER=GroepOnline",
			"TAG=v"+version,
			"VERSION="+version,
			"TARGET="+target,
		)
		out, err := cmd.CombinedOutput()
		rc := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				rc = ee.ExitCode()
			} else {
				t.Fatal(err)
			}
		}
		var calls [][]string
		if raw, err := os.ReadFile(callsLog); err == nil {
			for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
				if line != "" {
					calls = append(calls, strings.Fields(line))
				}
			}
		}
		outputs := map[string]string{}
		if raw, err := os.ReadFile(githubOutput); err == nil {
			for _, line := range strings.Split(string(raw), "\n") {
				if k, v, ok := strings.Cut(line, "="); ok {
					outputs[k] = v
				}
			}
		}
		return rc, string(out), calls, outputs
	}

	image := "ghcr.io/groeponline/chef-relay"
	existingDigest := "sha256:existing00000000000000000000000000000000000000000000000000000000"

	// Fresh build -> built=true
	rc, out, _, outputs := runOCI("1.2.3", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 1, "stderr": "ERROR: manifest unknown"},
		image + ":v1.2.3": {"rc": 1, "stderr": "ERROR: 404 Not Found"},
	})
	if rc != 0 || outputs["built"] != "true" || !strings.HasPrefix(outputs["image_digest"], "sha256:freshbuild") {
		t.Fatalf("fresh build failed: rc=%d outputs=%v out=%s", rc, outputs, out)
	}

	// Full reuse -> built=false
	rc, out, _, outputs = runOCI("1.2.3", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 0, "digest": existingDigest},
		image + ":v1.2.3": {"rc": 0, "digest": existingDigest},
		image + ":latest": {"rc": 0, "digest": existingDigest},
	})
	if rc != 0 || outputs["built"] != "false" || outputs["image_digest"] != existingDigest {
		t.Fatalf("reuse failed: rc=%d outputs=%v out=%s", rc, outputs, out)
	}

	// Transient 503 fails closed.
	rc, out, _, outputs = runOCI("1.2.3", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 1, "stderr": "ERROR: 503 Service Unavailable"},
		image + ":v1.2.3": {"rc": 1, "stderr": "not found"},
	})
	if rc == 0 || !strings.Contains(out, "failed to inspect OCI tag") || len(outputs) != 0 {
		t.Fatalf("expected fail-closed on 503: rc=%d outputs=%v out=%s", rc, outputs, out)
	}
}

func TestOCIPublishScriptAvoidsPipefailSIGPIPE(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	publishStep := workflowStepByID(
		t,
		releaseDoc["jobs"].(map[string]any)["publish-oci-image"].(map[string]any),
		"oci_publish",
	)
	script := publishStep["run"].(string)
	for _, forbidden := range []string{
		`printf '%s' "$GH_TOKEN" | docker login`,
		`printf '%s' "$inspect_err" | grep -Eiq`,
	} {
		if strings.Contains(script, forbidden) {
			t.Errorf("oci_publish still uses a printf pipe that can SIGPIPE under pipefail: %s", forbidden)
		}
	}
	if !strings.Contains(script, `docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin <<<"$GH_TOKEN"`) {
		t.Error("oci_publish must feed docker login from a here-string")
	}
	if !strings.Contains(script, `grep -Eiq 'not found|manifest unknown|(^|[^0-9])404([^0-9]|$)' <<<"$inspect_err"`) {
		t.Error("oci_publish must match inspect errors from a here-string")
	}
}

func TestReleaseScriptsExecutableAndHygieneScript(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	for _, rel := range []string{
		"tools/release-build.sh",
		"tools/release-notes.sh",
		"tools/check-tooling-hygiene.sh",
		"tools/ensure-gh.sh",
		"tools/test-perf-report.sh",
	} {
		info, err := os.Stat(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("stat %s: %v", rel, err)
		}
		if info.Mode()&0o111 == 0 {
			t.Errorf("%s is not executable", rel)
		}
		cmd := exec.Command("bash", "-n", filepath.Join(root, rel))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("bash -n %s failed: %v\n%s", rel, err, out)
		}
	}

	hygieneBytes, err := os.ReadFile(filepath.Join(root, "tools/check-tooling-hygiene.sh"))
	if err != nil {
		t.Fatal(err)
	}
	hygieneText := string(hygieneBytes)
	if strings.Contains(hygieneText, "mapfile") {
		t.Error("check-tooling-hygiene.sh must not use mapfile (macOS bash 3.2 compatibility)")
	}
	if !strings.Contains(hygieneText, ".github/workflows/*.yaml") {
		t.Error("check-tooling-hygiene.sh must scan .github/workflows/*.yaml")
	}
	if !strings.Contains(hygieneText, "check-workflow-perms") {
		t.Error("check-tooling-hygiene.sh must invoke slo-tool check-workflow-perms")
	}

	// Verify a failed slo-tool go build reports the build error without also emitting
	// the misleading missing-toolchain fallback message.
	tmpRepo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(tmpRepo, ".github/workflows"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmpRepo, "tools"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpRepo, "go.mod"), []byte("module example.com/test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpRepo, ".github/workflows/ci.yml"), []byte("name: CI\non: push\npermissions: {}\njobs: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	copiedScript := filepath.Join(tmpRepo, "tools/check-tooling-hygiene.sh")
	if err := os.WriteFile(copiedScript, hygieneBytes, 0o755); err != nil {
		t.Fatal(err)
	}
	stubBin := filepath.Join(tmpRepo, "stubbin")
	if err := os.MkdirAll(stubBin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stubBin, "go"), []byte("#!/usr/bin/env bash\necho 'simulated build error' >&2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"shellcheck", "actionlint"} {
		if err := os.WriteFile(filepath.Join(stubBin, tool), []byte("#!/usr/bin/env bash\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	initCmd := exec.Command("git", "init", "-q")
	initCmd.Dir = tmpRepo
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	runCmd := exec.Command("bash", copiedScript)
	runCmd.Dir = tmpRepo
	runCmd.Env = []string{
		"PATH=" + stubBin + ":/usr/bin:/bin",
		"HOME=" + tmpRepo,
	}
	out, err := runCmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected check-tooling-hygiene.sh to fail when go build fails; output:\n%s", out)
	}
	outStr := string(out)
	if !strings.Contains(outStr, "failed to build tools/cmd/slo-tool") {
		t.Errorf("expected build failure message, got:\n%s", outStr)
	}
	if strings.Contains(outStr, "is required to parse workflow YAML permissions") {
		t.Errorf("must not emit misleading missing-toolchain error after build failure:\n%s", outStr)
	}
}

func TestSyncLinearNotionTimeoutBudget(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	doc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/sync-linear-notion.yml"))
	jobs, _ := doc["jobs"].(map[string]any)
	syncJob, _ := jobs["sync"].(map[string]any)
	if syncJob == nil {
		t.Fatal("sync-linear-notion.yml missing sync job")
	}

	jobTimeout, _ := syncJob["timeout-minutes"].(int)
	steps, _ := syncJob["steps"].([]any)
	stepBudget := 0
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		if tm, ok := step["timeout-minutes"].(int); ok {
			stepBudget += tm
		}
	}
	// Ephemeral OCI runners need >= 9 min overhead reserve for checkout + setup-go + go build slo-tool
	// on top of the explicit step budgets so Attempt 1 does not time out before sync-report runs.
	const minOverheadReserve = 9
	if jobTimeout < stepBudget+minOverheadReserve {
		t.Errorf("sync job timeout-minutes=%d < step budgets (%d) + %d min overhead reserve", jobTimeout, stepBudget, minOverheadReserve)
	}

	setupGo := workflowStepByName(t, syncJob, "Set up Go")
	withMap, _ := setupGo["with"].(map[string]any)
	cacheVal, ok := withMap["cache"].(bool)
	if !ok || cacheVal {
		t.Errorf("sync Set up Go must set cache: false on ephemeral OCI runners, got %#v", withMap["cache"])
	}
}

func TestSyncLinearNotionPRIsolationContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	doc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/sync-linear-notion.yml"))
	jobs, _ := doc["jobs"].(map[string]any)
	syncJob, _ := jobs["sync"].(map[string]any)
	if syncJob == nil {
		t.Fatal("sync-linear-notion.yml missing sync job")
	}

	// 1. Job-level fork guard.
	jobIf, _ := syncJob["if"].(string)
	if !strings.Contains(jobIf, "github.event_name != 'pull_request'") ||
		!strings.Contains(jobIf, "github.event.pull_request.head.repo.full_name == github.repository") {
		t.Errorf("sync job must enforce fork guard in if:, got %q", jobIf)
	}
	if !strings.Contains(jobIf, "github.event.pull_request.merged != true") {
		t.Errorf("merged pull_request events must not duplicate the push writes, got %q", jobIf)
	}

	// 2. Runs on GitHub-hosted ubuntu-24.04 runner (never self-hosted OCI runners).
	runsOn, _ := syncJob["runs-on"].(string)
	if runsOn != "ubuntu-24.04" {
		t.Errorf("sync job runs-on must be ubuntu-24.04, got %#v", syncJob["runs-on"])
	}

	// 3. No secrets at job-level env.
	if jobEnv, ok := syncJob["env"].(map[string]any); ok {
		for k, v := range jobEnv {
			s, _ := v.(string)
			if strings.Contains(s, "secrets.") || k == "LINEAR_API_KEY" || k == "LINEAR_ACCESS_KEY" || k == "NOTION_TOKEN" {
				t.Errorf("sync job env must not declare secret %q=%q at job level", k, s)
			}
		}
	}

	// 4. Checkout pins an immutable trusted commit with persist-credentials: false.
	checkoutStep := workflowStepByName(t, syncJob, "Checkout repository")
	checkoutWith, _ := checkoutStep["with"].(map[string]any)
	if ref, _ := checkoutWith["ref"].(string); ref != "${{ github.event.pull_request.base.sha || github.sha }}" {
		t.Errorf("Checkout repository must pin ref to the event's trusted SHA, got %#v", checkoutWith["ref"])
	}
	if persist, ok := checkoutWith["persist-credentials"].(bool); !ok || persist {
		t.Errorf("Checkout repository must set persist-credentials: false, got %#v", checkoutWith["persist-credentials"])
	}

	// 5. Step-scoped secrets: LINEAR_API_KEY only on linear, NOTION_TOKEN + NOTION_SPEC_PAGE_ID only on notion,
	//    zero secrets on all other steps.
	steps, _ := syncJob["steps"].([]any)
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		id, _ := step["id"].(string)
		stepEnv, _ := step["env"].(map[string]any)
		for k, v := range stepEnv {
			s, _ := v.(string)
			if strings.Contains(s, "secrets.") {
				switch id {
				case "linear":
					if k != "LINEAR_API_KEY" {
						t.Errorf("linear step may only receive LINEAR_API_KEY secret, got %q", k)
					}
				case "notion":
					if k != "NOTION_TOKEN" {
						t.Errorf("notion step may only receive NOTION_TOKEN secret, got %q", k)
					}
				default:
					t.Errorf("step %q (%v) must not receive secret %q", id, step["name"], k)
				}
			}
		}
	}

	linearStep := workflowStepByID(t, syncJob, "linear")
	linearEnv, _ := linearStep["env"].(map[string]any)
	if got, _ := linearEnv["LINEAR_API_KEY"].(string); got != "${{ secrets.LINEAR_ACCESS_KEY || secrets.LINEAR_API_KEY }}" {
		t.Errorf("linear step must scope LINEAR_API_KEY to secrets.LINEAR_ACCESS_KEY (with LINEAR_API_KEY fallback), got %#v", linearEnv["LINEAR_API_KEY"])
	}
	if linearIf, _ := linearStep["if"].(string); !strings.Contains(linearIf, "github.run_attempt == 1") {
		t.Errorf("linear step must preserve rerun guard github.run_attempt == 1, got %q", linearIf)
	}
	if linearRun, _ := linearStep["run"].(string); !strings.Contains(linearRun, "LINEAR_API_KEY") {
		t.Errorf("linear step run script must guard against empty LINEAR_API_KEY, got %q", linearRun)
	}

	notionStep := workflowStepByID(t, syncJob, "notion")
	notionEnv, _ := notionStep["env"].(map[string]any)
	if got, _ := notionEnv["NOTION_TOKEN"].(string); got != "${{ secrets.NOTION_TOKEN }}" {
		t.Errorf("notion step must scope NOTION_TOKEN, got %#v", notionEnv["NOTION_TOKEN"])
	}
	if got, _ := notionEnv["NOTION_SPEC_PAGE_ID"].(string); !strings.Contains(got, "vars.NOTION_SPEC_PAGE_ID") {
		t.Errorf("notion step must scope NOTION_SPEC_PAGE_ID, got %#v", notionEnv["NOTION_SPEC_PAGE_ID"])
	}
	if notionIf, _ := notionStep["if"].(string); !strings.Contains(notionIf, "github.run_attempt == 1") {
		t.Errorf("notion step must preserve rerun guard github.run_attempt == 1, got %q", notionIf)
	}
	if notionRun, _ := notionStep["run"].(string); !strings.Contains(notionRun, "NOTION_TOKEN") {
		t.Errorf("notion step run script must guard against empty NOTION_TOKEN, got %q", notionRun)
	}

	// Verify report step still runs always() with zero secrets.
	reportStep := workflowStepByID(t, syncJob, "report")
	if reportIf, _ := reportStep["if"].(string); reportIf != "always()" {
		t.Errorf("report step must preserve if: always(), got %q", reportIf)
	}
}

func TestSyncLinearNotionMissingCredentialsReportedAsSkipped(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	doc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/sync-linear-notion.yml"))
	jobs, _ := doc["jobs"].(map[string]any)
	syncJob, _ := jobs["sync"].(map[string]any)
	if syncJob == nil {
		t.Fatal("sync-linear-notion.yml missing sync job")
	}

	tmp := t.TempDir()
	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	stubTool := filepath.Join(binDir, "slo-tool")
	if err := os.WriteFile(stubTool, []byte("#!/usr/bin/env bash\necho 'slo-tool should not be invoked when credentials are missing' >&2\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		stepID     string
		secretEnv  string
		wantLogSub string
	}{
		{stepID: "linear", secretEnv: "LINEAR_API_KEY", wantLogSub: "LINEAR_API_KEY is not configured"},
		{stepID: "notion", secretEnv: "NOTION_TOKEN", wantLogSub: "NOTION_TOKEN is not configured"},
	} {
		step := workflowStepByID(t, syncJob, tc.stepID)
		runScript, _ := step["run"].(string)
		ghOut := filepath.Join(tmp, tc.stepID+"_output")
		if err := os.WriteFile(ghOut, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", runScript)
		cmd.Env = []string{
			"PATH=" + binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"RUNNER_TEMP=" + tmp,
			"GITHUB_OUTPUT=" + ghOut,
			tc.secretEnv + "=",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s step with empty %s failed: %v\n%s", tc.stepID, tc.secretEnv, err, out)
		}
		if !strings.Contains(string(out), tc.wantLogSub) {
			t.Errorf("%s step output missing %q: %s", tc.stepID, tc.wantLogSub, out)
		}
		rawOut, err := os.ReadFile(ghOut)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(rawOut), "skipped=true") {
			t.Errorf("%s step must write skipped=true to GITHUB_OUTPUT when %s is unset, got %q", tc.stepID, tc.secretEnv, string(rawOut))
		}
	}

	reportStep := workflowStepByID(t, syncJob, "report")
	reportEnv, _ := reportStep["env"].(map[string]any)
	for _, tc := range []struct {
		envKey string
		want   string
	}{
		{"LINEAR_OUTCOME", "${{ steps.linear.outputs.skipped == 'true' && 'skipped' || steps.linear.outcome }}"},
		{"LINEAR_CONCLUSION", "${{ steps.linear.outputs.skipped == 'true' && 'skipped' || steps.linear.conclusion }}"},
		{"NOTION_OUTCOME", "${{ steps.notion.outputs.skipped == 'true' && 'skipped' || steps.notion.outcome }}"},
		{"NOTION_CONCLUSION", "${{ steps.notion.outputs.skipped == 'true' && 'skipped' || steps.notion.conclusion }}"},
	} {
		if got, _ := reportEnv[tc.envKey].(string); got != tc.want {
			t.Errorf("report step env %s = %q, want %q", tc.envKey, got, tc.want)
		}
	}

	summaryPath := filepath.Join(tmp, "summary.md")
	var stderr bytes.Buffer
	rc := gosync.RunReport(gosync.ReportConfig{
		MetaOutcome:      "success",
		MetaConclusion:   "success",
		LinearOutcome:    "skipped",
		LinearConclusion: "skipped",
		NotionOutcome:    "skipped",
		NotionConclusion: "skipped",
		RunAttempt:       "1",
		StepSummary:      summaryPath,
	}, &stderr)
	if rc != 0 {
		t.Fatalf("RunReport with skipped outcomes rc=%d stderr=%s", rc, stderr.String())
	}
	rawSummary, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	summary := string(rawSummary)
	for _, want := range []string{
		"- Linear: overgeslagen (geen 1GR-ids of geen LINEAR_API_KEY)",
		"- Notion: overgeslagen (geen merge/push of geen NOTION_TOKEN)",
	} {
		if !strings.Contains(summary, want) {
			t.Errorf("summary missing %q:\n%s", want, summary)
		}
	}
	for _, forbidden := range []string{"- Linear: gelukt", "- Notion: gelukt"} {
		if strings.Contains(summary, forbidden) {
			t.Errorf("summary must not report %q when credentials are missing:\n%s", forbidden, summary)
		}
	}
}

func TestHygieneWorkflowUsesHostedRunner(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	doc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/hygiene.yml"))
	jobs, _ := doc["jobs"].(map[string]any)
	hygieneJob, _ := jobs["hygiene"].(map[string]any)
	if hygieneJob == nil {
		t.Fatal("hygiene.yml missing hygiene job")
	}

	runsOn, ok := hygieneJob["runs-on"].(string)
	if !ok {
		t.Fatalf("hygiene job runs-on must be a string, got %T (%#v)", hygieneJob["runs-on"], hygieneJob["runs-on"])
	}
	if runsOn != "ubuntu-24.04" {
		t.Errorf("hygiene job runs-on = %q, want hosted ubuntu-24.04 for every event (fork and same-repo PRs)", runsOn)
	}
}
