package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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

	autoPerms, _ := autoJob["permissions"].(map[string]any)
	if autoPerms["attestations"] != "read" {
		t.Errorf("auto-tag.yml job permissions.attestations=%v, want \"read\"", autoPerms["attestations"])
	}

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
		`gh release view "$tag" --json isDraft,assets`,
		`gh release list --limit 100 --json tagName,isDraft`,
		`slo-tool ghcr-check-tags --owner "$owner" --version "$image_version"`,
		`slo-tool check-release-workflow-eligibility`,
		`--source-sha "$target"`,
		`slo-tool check-attestations "${attest_args[@]}"`,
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

	dispatchStep := workflowStepByName(t, autoJob, "Create immutable annotated tag and dispatch release workflow")
	dispatchRun := dispatchStep["run"].(string)
	for _, want := range []string{
		`dispatch_ref="$NEXT_TAG"`,
		`slo-tool check-release-workflow-eligibility`,
		`dispatch_ref="main"`,
		`legacy_retry=true`,
		`gh workflow run release.yml --ref "$dispatch_ref" "${dispatch_args[@]}"`,
	} {
		if !strings.Contains(dispatchRun, want) {
			t.Errorf("auto-tag.yml dispatch step missing %q", want)
		}
	}
	if strings.Contains(dispatchRun, `gh workflow run release.yml --ref main -f "tag=$NEXT_TAG"`) {
		t.Error("auto-tag.yml dispatch step must not unconditionally dispatch --ref main")
	}

	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	releaseJobs := releaseDoc["jobs"].(map[string]any)
	for jobID, rawJob := range releaseJobs {
		steps, _ := rawJob.(map[string]any)["steps"].([]any)
		for _, rawStep := range steps {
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
	publishJob := releaseDoc["jobs"].(map[string]any)["publish-oci-image"].(map[string]any)
	publishStep := workflowStepByID(t, publishJob, "oci_publish")
	runScript := publishStep["run"].(string)

	// Verify workflow contract: no oci_attest_check/needs_attestation path; only attest & write legacy receipt when built == 'true'.
	for _, rawStep := range publishJob["steps"].([]any) {
		step := rawStep.(map[string]any)
		if step["id"] == "oci_attest_check" {
			t.Fatal("publish-oci-image must not have oci_attest_check/needs_attestation step")
		}
		if run, ok := step["run"].(string); ok && strings.Contains(run, "needs_attestation=true") {
			t.Fatalf("publish-oci-image step %v must not set needs_attestation=true", step["name"])
		}
	}
	attestStep := workflowStepByName(t, publishJob, "Attest OCI image")
	if attestStep["if"] != "steps.oci_publish.outputs.built == 'true'" {
		t.Fatalf("Attest OCI image if=%v, want built == 'true' only", attestStep["if"])
	}
	for _, stepName := range []string{
		"Write legacy OCI target-source receipt",
		"Attest legacy OCI target-source receipt",
		"Upload legacy OCI target-source receipt",
	} {
		step := workflowStepByName(t, publishJob, stepName)
		ifCond, _ := step["if"].(string)
		if !strings.Contains(ifCond, "steps.oci_publish.outputs.built == 'true'") {
			t.Fatalf("%s must require built == 'true', got if=%q", stepName, ifCond)
		}
	}
	stageJob := releaseDoc["jobs"].(map[string]any)["stage-m4-release"].(map[string]any)
	stageRun := workflowStepByName(t, stageJob, "Assemble manifest and execute staging blue-green rollout")["run"].(string)
	for _, want := range []string{`slo-tool deploy assemble-manifest`, `slo-tool deploy verify-images`, `slo-tool deploy rollout`} {
		if !strings.Contains(stageRun, want) {
			t.Errorf("stage-m4-release missing %q", want)
		}
	}

	runOCI := func(version string, attestRC string, behavior map[string]map[string]any) (int, string, []string, map[string]string) {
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
		_ = os.WriteFile(filepath.Join(repoDir, "Dockerfile.chef-relay"), []byte("FROM scratch\n"), 0o644)
		runGit("add", "README.md", "Dockerfile.chef-relay")
		runGit("commit", "-q", "-m", "init")
		target := runGit("rev-parse", "HEAD")
		runGit("tag", "v"+version, target)

		binDir := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		callsLog := filepath.Join(tmp, "events.log")
		// Shim slo-tool so check-attestations is deterministic while other subcommands run the real binary.
		sloShim := `#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "check-attestations" ]; then
  [[ " $* " == *" --require-original-invocation "* ]] || exit 2
  printf 'slo-tool %s\n' "$*" >> "$DOCKER_CALLS_LOG"
  exit "${STUB_ATTEST_RC:-0}"
fi
exec "$REAL_SLO_TOOL" "$@"
`
		writeExecutableFile(t, filepath.Join(binDir, "slo-tool"), []byte(sloShim))

		runnerTemp := filepath.Join(tmp, "runner-temp")
		if err := os.MkdirAll(runnerTemp, 0o755); err != nil {
			t.Fatal(err)
		}
		githubOutput := filepath.Join(tmp, "github-output")
		if err := os.WriteFile(githubOutput, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		// Encode per-ref behavior as lines: ref|rc|digest|stderr
		var lines []string
		for ref, spec := range behavior {
			rcInt, _ := spec["rc"].(int)
			digest, _ := spec["digest"].(string)
			stderrMsg, _ := spec["stderr"].(string)
			lines = append(lines, ref+"|"+strings.TrimSpace(string(rune('0'+rcInt)))+"|"+digest+"|"+stderrMsg)
		}
		behaviorFile := filepath.Join(tmp, "inspect-behavior.txt")
		if err := os.WriteFile(behaviorFile, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		dockerStub := `#!/usr/bin/env bash
set -euo pipefail
printf 'docker %s\n' "$*" >> "$DOCKER_CALLS_LOG"
case "${1:-} ${2:-} ${3:-}" in
  "login ghcr.io "*|"logout ghcr.io "*) cat >/dev/null; exit 0 ;;
  "buildx inspect "*) exit 1 ;;
  "buildx create "*|"buildx use "*|"buildx rm "*) exit 0 ;;
  "buildx imagetools create") exit 0 ;;
  "buildx imagetools inspect")
    ref="$4"
    while IFS='|' read -r b_ref b_rc b_digest b_err; do
      if [ "$b_ref" = "$ref" ]; then
        if [ "$b_rc" != "0" ]; then
          echo "$b_err" >&2
          exit "$b_rc"
        fi
        if [[ "$*" == *"--format"* ]]; then
          printf '"%s"\n' "$b_digest"
        fi
        exit 0
      fi
    done < "$DOCKER_INSPECT_BEHAVIOR"
    echo "manifest unknown" >&2
    exit 1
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
		writeExecutableFile(t, filepath.Join(binDir, "docker"), []byte(dockerStub))

		cmd := exec.Command("bash", "-euo", "pipefail", "-c", runScript)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"PATH="+binDir+":"+os.Getenv("PATH"),
			"REAL_SLO_TOOL="+sloToolBin,
			"STUB_ATTEST_RC="+attestRC,
			"DOCKER_CALLS_LOG="+callsLog,
			"DOCKER_INSPECT_BEHAVIOR="+behaviorFile,
			"RUNNER_TEMP="+runnerTemp,
			"GITHUB_OUTPUT="+githubOutput,
			"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
			"GITHUB_RUN_ID=42",
			"GITHUB_RUN_ATTEMPT=1",
			"GH_TOKEN=stub-token",
			"GITHUB_ACTOR=release-bot",
			"GITHUB_REPOSITORY_OWNER=GroepOnline",
			"SERVICE=chef-relay",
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
		var calls []string
		if raw, err := os.ReadFile(callsLog); err == nil {
			for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
				if line != "" {
					calls = append(calls, line)
				}
			}
		}
		outputs := map[string]string{}
		if raw, err := os.ReadFile(githubOutput); err == nil {
			for line := range strings.SplitSeq(string(raw), "\n") {
				if k, v, ok := strings.Cut(line, "="); ok {
					outputs[k] = v
				}
			}
		}
		return rc, string(out), calls, outputs
	}

	hasCallContaining := func(calls []string, needle string) bool {
		for _, c := range calls {
			if strings.Contains(c, needle) {
				return true
			}
		}
		return false
	}

	image := "ghcr.io/groeponline/chef-relay"
	existingDigest := "sha256:existing00000000000000000000000000000000000000000000000000000000"
	conflictingDigest := "sha256:conflict00000000000000000000000000000000000000000000000000000000"

	// 1. Fresh build -> built=true.
	rc, out, calls, outputs := runOCI("1.2.3", "0", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 1, "stderr": "ERROR: manifest unknown"},
		image + ":v1.2.3": {"rc": 1, "stderr": "ERROR: 404 Not Found"},
	})
	if rc != 0 || outputs["built"] != "true" || !strings.HasPrefix(outputs["image_digest"], "sha256:freshbuild") || !hasCallContaining(calls, "docker buildx build") {
		t.Fatalf("fresh build failed: rc=%d outputs=%v out=%s", rc, outputs, out)
	}

	// 2. Trusted existing image reused without resign or rebuild.
	rc, out, calls, outputs = runOCI("1.2.3", "0", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 0, "digest": existingDigest},
		image + ":v1.2.3": {"rc": 0, "digest": existingDigest},
		image + ":latest": {"rc": 0, "digest": existingDigest},
	})
	if rc != 0 || outputs["built"] != "false" || outputs["image_digest"] != existingDigest {
		t.Fatalf("trusted reuse failed: rc=%d outputs=%v out=%s", rc, outputs, out)
	}
	if hasCallContaining(calls, "docker buildx build") || hasCallContaining(calls, "docker buildx imagetools create") {
		t.Fatalf("trusted reuse must not rebuild or rewrite tags: calls=%v", calls)
	}
	if !hasCallContaining(calls, "slo-tool check-attestations") {
		t.Fatalf("trusted reuse must verify original producer proof: calls=%v", calls)
	}

	// 3. Absent/conflicting evidence (checker exit 1) holds with ZERO registry writes and ZERO outputs.
	rc, out, calls, outputs = runOCI("1.2.3", "1", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 0, "digest": existingDigest},
		image + ":v1.2.3": {"rc": 1, "stderr": "ERROR: 404 Not Found"},
		image + ":latest": {"rc": 1, "stderr": "ERROR: 404 Not Found"},
	})
	if rc == 0 || len(outputs) != 0 {
		t.Fatalf("expected hold on unproven existing image: rc=%d outputs=%v out=%s", rc, outputs, out)
	}
	if hasCallContaining(calls, "docker buildx imagetools create") || hasCallContaining(calls, "docker buildx build") {
		t.Fatalf("unproven existing image must produce zero registry writes: calls=%v", calls)
	}

	// 4. Disagreeing aliases hold with ZERO registry writes and ZERO outputs.
	rc, out, calls, outputs = runOCI("1.2.3", "0", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 0, "digest": existingDigest},
		image + ":v1.2.3": {"rc": 0, "digest": conflictingDigest},
		image + ":latest": {"rc": 1, "stderr": "ERROR: 404 Not Found"},
	})
	if rc == 0 || !strings.Contains(out, "OCI tag aliases disagree") || len(outputs) != 0 {
		t.Fatalf("expected hold on disagreeing aliases: rc=%d outputs=%v out=%s", rc, outputs, out)
	}
	if hasCallContaining(calls, "docker buildx imagetools create") || hasCallContaining(calls, "docker buildx build") {
		t.Fatalf("disagreeing aliases must produce zero registry writes: calls=%v", calls)
	}

	// 5. Transient 503 fails closed with ZERO registry writes and ZERO outputs.
	rc, out, calls, outputs = runOCI("1.2.3", "0", map[string]map[string]any{
		image + ":1.2.3":  {"rc": 1, "stderr": "ERROR: 503 Service Unavailable"},
		image + ":v1.2.3": {"rc": 1, "stderr": "not found"},
	})
	if rc == 0 || !strings.Contains(out, "failed to inspect OCI tag") || len(outputs) != 0 {
		t.Fatalf("expected fail-closed on 503: rc=%d outputs=%v out=%s", rc, outputs, out)
	}
	if hasCallContaining(calls, "docker buildx imagetools create") || hasCallContaining(calls, "docker buildx build") {
		t.Fatalf("503 inspect failure must produce zero registry writes: calls=%v", calls)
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
	writeExecutableFile(t, copiedScript, hygieneBytes)
	stubBin := filepath.Join(tmpRepo, "stubbin")
	if err := os.MkdirAll(stubBin, 0o755); err != nil {
		t.Fatal(err)
	}
	writeExecutableFile(t, filepath.Join(stubBin, "go"), []byte("#!/usr/bin/env bash\necho 'simulated build error' >&2\nexit 1\n"))
	for _, tool := range []string{"shellcheck", "actionlint"} {
		writeExecutableFile(t, filepath.Join(stubBin, tool), []byte("#!/usr/bin/env bash\nexit 0\n"))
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

func TestReleaseValidateDeniesWrongRefManualDispatch(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	sloToolBin := buildSloToolBinary(t)
	releaseWFPath := filepath.Join(root, ".github/workflows/release.yml")
	releaseWFBytes, err := os.ReadFile(releaseWFPath)
	if err != nil {
		t.Fatalf("read release.yml: %v", err)
	}
	releaseDoc := loadYAMLMap(t, releaseWFPath)
	validateStep := workflowStepByID(
		t,
		releaseDoc["jobs"].(map[string]any)["validate-and-build"].(map[string]any),
		"validate",
	)
	fullScript := validateStep["run"].(string)
	// Truncate right before the live GitHub API check-runs call so we exercise the
	// exact tag-peel + source-binding ref guard in isolation against a real git repo.
	before, _, ok := strings.Cut(fullScript, `gh api --paginate "repos/$GITHUB_REPOSITORY/commits/$target/check-runs`)
	if !ok {
		t.Fatal("could not locate check-runs call in validate-and-build script")
	}
	guardScript := before + "\necho \"GUARD_PASSED legacy_mode=$legacy_mode target=$target\"\n"

	runGuard := func(t *testing.T, eligibleTagWF bool, eventName, wfRef, wfSHA, legacyInput string) (int, string, string, string) {
		t.Helper()
		tmp := t.TempDir()
		repoDir := filepath.Join(tmp, "repo")
		if err := os.MkdirAll(filepath.Join(repoDir, ".github", "workflows"), 0o755); err != nil {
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
		runGit("init", "-q", "-b", "main")
		if eligibleTagWF {
			if err := os.WriteFile(filepath.Join(repoDir, ".github", "workflows", "release.yml"), releaseWFBytes, 0o644); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := os.WriteFile(filepath.Join(repoDir, ".github", "workflows", "release.yml"), []byte("name: Legacy\non: push\npermissions: {}\njobs: {}\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		runGit("add", ".")
		runGit("commit", "-q", "-m", "commit A")
		commitA := runGit("rev-parse", "HEAD")
		runGit("tag", "-a", "v0.19.3-m4", "-m", "release A", commitA)

		// Advance main from A to B after tagging A.
		if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("commit B\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit("add", "README.md")
		runGit("commit", "-q", "-m", "commit B")
		commitB := runGit("rev-parse", "HEAD")
		runGit("update-ref", "refs/remotes/origin/main", commitB)

		binDir := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sloToolBin, filepath.Join(binDir, "slo-tool")); err != nil {
			t.Fatal(err)
		}

		actualSHA := wfSHA
		switch actualSHA {
		case "COMMIT_A":
			actualSHA = commitA
		case "COMMIT_B":
			actualSHA = commitB
		}

		cmd := exec.Command("bash", "-euo", "pipefail", "-c", guardScript)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"PATH="+binDir+":"+os.Getenv("PATH"),
			"INPUT_TAG=v0.19.3-m4",
			"INPUT_LEGACY_RETRY="+legacyInput,
			"EVENT_NAME="+eventName,
			"WORKFLOW_REF="+wfRef,
			"WORKFLOW_SHA="+actualSHA,
			"GITHUB_REF_NAME=main",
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
		return rc, string(out), commitA, commitB
	}

	// 1. Wrong-ref manual dispatch on advanced main (commit B) for tag A must be denied before publication.
	rc, out, _, _ := runGuard(t, true, "workflow_dispatch", "refs/heads/main", "COMMIT_B", "false")
	if rc == 0 || !strings.Contains(out, "wrong-ref dispatch denied") {
		t.Fatalf("expected wrong-ref manual dispatch denial, rc=%d out=%s", rc, out)
	}

	// 2. Legitimate immutable tag-ref dispatch at commit A must pass with legacy_mode=false.
	rc, out, commitA, _ := runGuard(t, true, "workflow_dispatch", "refs/tags/v0.19.3-m4", "COMMIT_A", "false")
	if rc != 0 || !strings.Contains(out, "GUARD_PASSED legacy_mode=false target="+commitA) {
		t.Fatalf("expected tag-ref dispatch to pass, rc=%d out=%s", rc, out)
	}

	// 3. legacy_retry=true must be refused when the tagged commit's workflow IS eligible.
	rc, out, _, _ = runGuard(t, true, "workflow_dispatch", "refs/heads/main", "COMMIT_B", "true")
	if rc == 0 || !strings.Contains(out, "refusing legacy_retry=true") {
		t.Fatalf("expected legacy_retry=true refusal on eligible tag, rc=%d out=%s", rc, out)
	}

	// 4. legacy_retry=true on a non-main branch must be refused even for an ineligible legacy tag.
	rc, out, _, _ = runGuard(t, false, "workflow_dispatch", "refs/heads/feature", "COMMIT_B", "true")
	if rc == 0 || !strings.Contains(out, "legacy_retry requires trusted default branch refs/heads/main") {
		t.Fatalf("expected legacy_retry refusal on non-main branch, rc=%d out=%s", rc, out)
	}

	// 5. legacy_retry=true on trusted refs/heads/main for an ineligible legacy tag passes in legacy_mode=true.
	rc, out, commitA, _ = runGuard(t, false, "workflow_dispatch", "refs/heads/main", "COMMIT_B", "true")
	if rc != 0 || !strings.Contains(out, "GUARD_PASSED legacy_mode=true target="+commitA) {
		t.Fatalf("expected legacy_retry=true on main for ineligible tag to pass, rc=%d out=%s", rc, out)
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

	// 2. Routes PR/merge_group to ubuntu-24.04 and push/dispatch to self-hosted ARM64.
	if !isSLORunner(syncJob["runs-on"], true) {
		t.Errorf("sync job runs-on must use PR/self-hosted ARM64 routing, got %#v", syncJob["runs-on"])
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

// isSLORunner reports whether runsOn matches the expected SLO PR-hybrid or ARM64 self-hosted runner.
func isSLORunner(runsOn any, prHybrid bool) bool {
	return (prHybrid && runsOn == `${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04"]' || '["self-hosted","Linux","ARM64","slo-arm64","lanes-arm64"]') }}`) || (!prHybrid && reflect.DeepEqual(runsOn, []any{"self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"}))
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

	if !isSLORunner(hygieneJob["runs-on"], true) {
		t.Errorf("hygiene job runs-on = %#v, want PR/self-hosted ARM64 routing", hygieneJob["runs-on"])
	}
}

func TestErrorToInsightIsolationContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	doc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/error-to-insight.yml"))

	onBlock, _ := doc["on"].(map[string]any)
	for _, trigger := range []string{"workflow_run", "schedule", "workflow_dispatch", "repository_dispatch"} {
		if _, ok := onBlock[trigger]; !ok {
			t.Errorf("error-to-insight.yml must preserve %q trigger", trigger)
		}
	}

	jobs, _ := doc["jobs"].(map[string]any)
	classifyJob, _ := jobs["classify"].(map[string]any)
	if classifyJob == nil {
		t.Fatal("error-to-insight.yml missing classify job")
	}
	triageJob, _ := jobs["triage"].(map[string]any)
	if triageJob == nil {
		t.Fatal("error-to-insight.yml missing triage job")
	}

	// Classify pre-job must remain read-only (no issues: write).
	if classifyPerms, _ := classifyJob["permissions"].(map[string]any); classifyPerms["issues"] != nil {
		t.Errorf("classify job must not request issues permission, got %#v", classifyPerms["issues"])
	}

	// 1-4. Enforce fork guard, hosted runner, zero job-level secrets, and
	// default-branch checkout with persist-credentials: false on both jobs.
	for _, spec := range []struct {
		name                    string
		job                     map[string]any
		requireNonWorkflowEvent bool
		allowedGHTokenSteps     map[string]bool
	}{
		{
			name:                    "classify",
			job:                     classifyJob,
			requireNonWorkflowEvent: false,
			allowedGHTokenSteps: map[string]bool{
				"Classify draft verification sentinel": true,
			},
		},
		{
			name:                    "triage",
			job:                     triageJob,
			requireNonWorkflowEvent: true,
			allowedGHTokenSteps: map[string]bool{
				"Ensure insight label exists": true,
				"Collect error events":        true,
				"Triage and sync issues":      true,
			},
		},
	} {
		jobIf, _ := spec.job["if"].(string)
		if !strings.Contains(jobIf, "github.event.workflow_run.head_repository.full_name == github.repository") {
			t.Errorf("%s job must enforce workflow_run fork guard in if:, got %q", spec.name, jobIf)
		}
		if spec.requireNonWorkflowEvent && !strings.Contains(jobIf, "github.event_name != 'workflow_run'") {
			t.Errorf("%s job must keep non-workflow_run triggers active in if:, got %q", spec.name, jobIf)
		}
		if strings.Contains(jobIf, "secrets.") {
			t.Errorf("%s job if: must not reference secrets.*, got %q", spec.name, jobIf)
		}

		if !isSLORunner(spec.job["runs-on"], false) {
			t.Errorf("%s job runs-on must use self-hosted ARM64 labels, got %#v", spec.name, spec.job["runs-on"])
		}

		if jobEnv, ok := spec.job["env"].(map[string]any); ok {
			for k, v := range jobEnv {
				s, _ := v.(string)
				if strings.Contains(s, "secrets.") || k == "GH_TOKEN" || k == "SENTRY_AUTH_TOKEN" || k == "SENTRY_ORG" || k == "SENTRY_PROJECT" {
					t.Errorf("%s job env must not declare %q=%q at job level", spec.name, k, s)
				}
			}
		}

		checkoutStep := workflowStepByName(t, spec.job, "Checkout default branch")
		checkoutWith, _ := checkoutStep["with"].(map[string]any)
		if ref, _ := checkoutWith["ref"].(string); ref != "${{ github.event.repository.default_branch }}" {
			t.Errorf("%s Checkout default branch must pin default branch ref, got %#v", spec.name, checkoutWith["ref"])
		}
		if persist, ok := checkoutWith["persist-credentials"].(bool); !ok || persist {
			t.Errorf("%s Checkout default branch must set persist-credentials: false, got %#v", spec.name, checkoutWith["persist-credentials"])
		}

		steps, _ := spec.job["steps"].([]any)
		for _, raw := range steps {
			step, _ := raw.(map[string]any)
			name, _ := step["name"].(string)
			if stepIf, _ := step["if"].(string); strings.Contains(stepIf, "secrets.") {
				t.Errorf("%s step %q if: must not reference secrets.*, got %q", spec.name, name, stepIf)
			}
			stepEnv, _ := step["env"].(map[string]any)
			for k, v := range stepEnv {
				s, _ := v.(string)
				if k == "SENTRY_AUTH_TOKEN" || k == "SENTRY_ORG" || k == "SENTRY_PROJECT" {
					if spec.name != "triage" || name != "Collect error events" {
						t.Errorf("%s step %q must not declare Sentry env var %q", spec.name, name, k)
					}
				}
				if !strings.Contains(s, "secrets.") {
					continue
				}
				switch {
				case spec.name == "triage" && name == "Collect error events" && (k == "SENTRY_AUTH_TOKEN" || k == "GH_TOKEN"):
				case spec.allowedGHTokenSteps[name] && k == "GH_TOKEN":
				default:
					t.Errorf("%s step %q must not receive secret %q=%q", spec.name, name, k, s)
				}
			}
		}

		for stepName := range spec.allowedGHTokenSteps {
			step := workflowStepByName(t, spec.job, stepName)
			stepEnv, _ := step["env"].(map[string]any)
			if got, _ := stepEnv["GH_TOKEN"].(string); got != "${{ secrets.GITHUB_TOKEN }}" {
				t.Errorf("%s step %q must bind GH_TOKEN to secrets.GITHUB_TOKEN, got %#v", spec.name, stepName, stepEnv["GH_TOKEN"])
			}
		}
	}

	collectStep := workflowStepByName(t, triageJob, "Collect error events")
	collectEnv, _ := collectStep["env"].(map[string]any)
	if got, _ := collectEnv["SENTRY_AUTH_TOKEN"].(string); got != "${{ secrets.SENTRY_AUTH_TOKEN }}" {
		t.Errorf("Collect error events must bind SENTRY_AUTH_TOKEN, got %#v", collectEnv["SENTRY_AUTH_TOKEN"])
	}
	if got, _ := collectEnv["SENTRY_ORG"].(string); got != "${{ vars.SENTRY_ORG }}" {
		t.Errorf("Collect error events must bind SENTRY_ORG, got %#v", collectEnv["SENTRY_ORG"])
	}
	if got, _ := collectEnv["SENTRY_PROJECT"].(string); got != "${{ vars.SENTRY_PROJECT }}" {
		t.Errorf("Collect error events must bind SENTRY_PROJECT, got %#v", collectEnv["SENTRY_PROJECT"])
	}
}

func TestUnusedDepsGateContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	// 1. tools/check-unused-deps.sh must be executable and pass bash -n.
	scriptPath := filepath.Join(root, "tools/check-unused-deps.sh")
	info, err := os.Stat(scriptPath)
	if err != nil {
		t.Fatalf("stat tools/check-unused-deps.sh: %v", err)
	}
	if info.Mode()&0o111 == 0 {
		t.Error("tools/check-unused-deps.sh must be executable")
	}
	if out, err := exec.Command("bash", "-n", scriptPath).CombinedOutput(); err != nil {
		t.Errorf("bash -n tools/check-unused-deps.sh failed: %v\n%s", err, out)
	}

	// 2. GNUmakefile verify-lint must run tools/check-unused-deps.sh so local
	//    pre-push (verify-gate), make verify, and verify.yml all enforce go.mod tidy parity.
	makefileBytes, err := os.ReadFile(filepath.Join(root, "GNUmakefile"))
	if err != nil {
		t.Fatalf("read GNUmakefile: %v", err)
	}
	inVerifyLint := false
	foundInVerifyLint := false
	for line := range strings.SplitSeq(string(makefileBytes), "\n") {
		if strings.HasPrefix(line, "verify-lint:") {
			inVerifyLint = true
			continue
		}
		if inVerifyLint {
			if strings.HasPrefix(line, "\t") {
				if strings.Contains(line, "tools/check-unused-deps.sh") {
					foundInVerifyLint = true
					break
				}
			} else if strings.TrimSpace(line) != "" && !strings.HasPrefix(strings.TrimSpace(line), "#") {
				break
			}
		}
	}
	if !foundInVerifyLint {
		t.Error("GNUmakefile verify-lint target must invoke tools/check-unused-deps.sh")
	}

	// 3. hygiene.yml must enforce tools/check-unused-deps.sh on PR/push/merge_group
	//    and keep cache: false on Setup Go.
	hygieneDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/hygiene.yml"))
	hygieneJob := hygieneDoc["jobs"].(map[string]any)["hygiene"].(map[string]any)
	setupGo := workflowStepByName(t, hygieneJob, "Setup Go")
	setupGoWith, _ := setupGo["with"].(map[string]any)
	if cacheVal, ok := setupGoWith["cache"].(bool); !ok || cacheVal {
		t.Errorf("hygiene.yml Setup Go must set cache: false, got %#v", setupGoWith["cache"])
	}
	unusedStep := workflowStepByName(t, hygieneJob, "Unused dependencies gate")
	if runCmd, _ := unusedStep["run"].(string); !strings.Contains(runCmd, "tools/check-unused-deps.sh") {
		t.Errorf("hygiene.yml Unused dependencies gate must run tools/check-unused-deps.sh, got %q", runCmd)
	}
}
