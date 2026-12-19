package main

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestComputeNextBumpsAndOverrides(t *testing.T) {
	cases := []struct {
		latest   string
		messages []string
		override string
		want     string
	}{
		{"v0.3.0-m4", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"feat: add capability"}, "", "v0.4.0"},
		{"v0.3.0-m4", []string{"feat(core)!: replace API"}, "", "v0.4.0"},
		{"v0.3.0-m4", []string{"chore: maintenance"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"fix: repair\n\nBREAKING CHANGE: drop old endpoint"}, "", "v0.4.0"},
		{"v1.2.3-rc.1", []string{"fix: repair"}, "", "v1.2.4"},
		{"v1.2.3", []string{"feat: add capability"}, "", "v1.3.0"},
		{"v1.2.3", []string{"feat!: replace API"}, "", "v2.0.0"},
		{"v0.2.3", []string{"fix!: replace API"}, "", "v0.3.0"},
		{"v0.3.0-m4+build.7", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-01a", []string{"fix: repair"}, "", "v0.3.1"},
		{"v0.3.0-m4", []string{"fix: repair"}, "m4", "v0.3.1-m4"},
		{"v0.3.0-m4", []string{"feat: add capability"}, "m4", "v0.4.0-m4"},
		{"v0.3.0-m4", []string{"feat(core)!: replace API"}, "m5", "v0.4.0-m5"},
		{"v1.2.3", []string{"FEAT(api)!: replace API"}, "", "v2.0.0"},
		{"v1.2.3", []string{"Feat: add capability"}, "", "v1.3.0"},
		{"v0.3.0-m4", []string{"docs: describe BREAKING CHANGE policy"}, "m4", "v0.3.1-m4"},
		{"v0.3.0-m4", nil, "", ""},
		{"v0.3.0-m4", []string{"", "  "}, "", ""},
		{"v0.3.0-m4", []string{"Merge pull request #1"}, "m4", "v0.3.1-m4"},
	}
	for _, tc := range cases {
		got, err := computeNext(tc.latest, tc.messages, tc.override)
		if err != nil {
			t.Fatalf("computeNext(%q, %q): %v", tc.latest, tc.messages, err)
		}
		if got != tc.want {
			t.Fatalf("computeNext(%q, %q, %q) = %q, want %q", tc.latest, tc.messages, tc.override, got, tc.want)
		}
	}
}

func TestBreakingFooterParsing(t *testing.T) {
	nonBreaking := []string{
		"docs: add example\n\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nExample:\nBREAKING CHANGE: just an example",
		"docs: add example\nBREAKING CHANGE: quoted in body\n\nMore body text.",
		"docs: add example\n\nBREAKING CHANGE: quoted in body\n\nMore body text.\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nRefs #42\nNot a trailer line\nBREAKING CHANGE: not a footer",
		"fix: repair\n\nRefs #42\n  BREAKING CHANGE: indented continuation",
		"fix: repair\n\n  BREAKING CHANGE: indented first line",
		"fix: repair\n  BREAKING CHANGE: indented under subject",
	}
	for _, msg := range nonBreaking {
		got, err := computeNext("v1.2.3", []string{msg}, "")
		if err != nil || got != "v1.2.4" {
			t.Fatalf("non-breaking %q -> %q (%v), want v1.2.4", msg, got, err)
		}
	}

	realFooters := []string{
		"fix: repair\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING-CHANGE: drop old endpoint",
		"fix: repair\nRefs #42\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\nBREAKING CHANGE: drop old endpoint\n\nSigned-off-by: Bob <bob@example.com>",
		"fix: repair\n\nBody text.\n\nBREAKING CHANGE: drop old endpoint",
		"fix: repair\n\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.",
		"fix: repair\n\nRefs #42\nBREAKING CHANGE: remove endpoint\nUse /v2 instead.\n\nSigned-off-by: Bob <bob@example.com>",
	}
	for _, msg := range realFooters {
		got, err := computeNext("v1.2.3", []string{msg}, "")
		if err != nil || got != "v2.0.0" {
			t.Fatalf("breaking %q -> %q (%v), want v2.0.0", msg, got, err)
		}
	}
}

func TestInvalidBaselineTags(t *testing.T) {
	for _, bad := range []string{"not-semver", "v1.2.3-01", "v1.2.3-00", "v1.2.3-rc.01", "v1.2.3-alpha.007"} {
		if _, err := computeNext(bad, []string{"fix: repair"}, ""); err == nil {
			t.Fatalf("expected error for invalid tag %q", bad)
		}
	}
}

func TestRunCLI(t *testing.T) {
	var out, errOut bytes.Buffer
	code := run([]string{"--latest-tag", "v0.3.0-m4", "--prerelease", "m5"}, strings.NewReader("feat: add capability\n"), &out, &errOut)
	if code != 0 || strings.TrimSpace(out.String()) != "v0.4.0-m5" {
		t.Fatalf("subject mode: code=%d out=%q err=%q", code, out.String(), errOut.String())
	}

	out.Reset()
	errOut.Reset()
	code = run(
		[]string{"--latest-tag", "v0.3.0-m4", "--prerelease", "m4", "--full-messages"},
		strings.NewReader("fix: repair\n\nBREAKING CHANGE: drop old endpoint\x00"),
		&out,
		&errOut,
	)
	if code != 0 || strings.TrimSpace(out.String()) != "v0.4.0-m4" {
		t.Fatalf("full-messages mode: code=%d out=%q err=%q", code, out.String(), errOut.String())
	}

	if code := run([]string{"--latest-tag", "bad"}, strings.NewReader("fix: x\n"), &out, &errOut); code != 2 {
		t.Fatalf("bad tag: code=%d want 2", code)
	}
	if code := run(nil, strings.NewReader(""), &out, &errOut); code != 2 {
		t.Fatalf("missing flag: code=%d want 2", code)
	}
}

func TestAutoTagWorkflowShellSyntaxAndPermissions(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "auto-tag.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	job := doc["jobs"].(map[string]any)["auto-tag"].(map[string]any)
	for _, s := range job["steps"].([]any) {
		step := s.(map[string]any)
		script, ok := step["run"].(string)
		if !ok {
			continue
		}
		tmp := filepath.Join(t.TempDir(), "step.sh")
		if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command("bash", "-n", tmp).CombinedOutput(); err != nil {
			t.Fatalf("step %v bash -n failed: %v\n%s", step["name"], err, out)
		}
	}
}

func loadReleaseWorkflow(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func findStepByName(t *testing.T, job map[string]any, name string) map[string]any {
	t.Helper()
	for _, raw := range job["steps"].([]any) {
		step := raw.(map[string]any)
		if step["name"] == name {
			return step
		}
	}
	t.Fatalf("step %q not found", name)
	return nil
}

func TestReleaseWorkflowSplitsOCIPublishToSLOClusterWithIsolation(t *testing.T) {
	doc := loadReleaseWorkflow(t)
	perms, ok := doc["permissions"].(map[string]any)
	if !ok || len(perms) != 0 {
		t.Fatalf("top-level permissions = %#v, want empty map", doc["permissions"])
	}

	jobs := doc["jobs"].(map[string]any)
	releaseJob := jobs["release"].(map[string]any)
	relPerms := releaseJob["permissions"].(map[string]any)
	if len(relPerms) != 3 || relPerms["actions"] != "read" || relPerms["checks"] != "read" || relPerms["contents"] != "write" {
		t.Fatalf("release permissions = %#v, want actions:read, checks:read, contents:write", relPerms)
	}
	if _, hasPackages := relPerms["packages"]; hasPackages {
		t.Fatalf("release job must not request packages permission")
	}

	relOutputs := releaseJob["outputs"].(map[string]any)
	wantOutputs := map[string]string{
		"tag":     "${{ steps.validate.outputs.tag }}",
		"version": "${{ steps.validate.outputs.version }}",
		"target":  "${{ steps.validate.outputs.target }}",
	}
	if len(relOutputs) != len(wantOutputs) {
		t.Fatalf("release outputs = %#v, want %#v", relOutputs, wantOutputs)
	}
	for k, want := range wantOutputs {
		if relOutputs[k] != want {
			t.Fatalf("release output %s = %#v, want %q", k, relOutputs[k], want)
		}
	}

	validate := findStepByName(t, releaseJob, "Validate immutable tag target")
	if validate["id"] != "validate" {
		t.Fatalf("validate step id = %#v, want validate", validate["id"])
	}
	validateRun := validate["run"].(string)
	for _, needle := range []string{`} >> "$GITHUB_ENV"`, `} >> "$GITHUB_OUTPUT"`} {
		if !strings.Contains(validateRun, needle) {
			t.Fatalf("validate step missing %q", needle)
		}
	}

	publishJob := jobs["publish-oci-image"].(map[string]any)
	if publishJob["name"] != "Build and push multi-arch chef-relay OCI image" {
		t.Fatalf("publish-oci-image name = %#v", publishJob["name"])
	}
	if publishJob["needs"] != "release" {
		t.Fatalf("publish-oci-image needs = %#v, want release", publishJob["needs"])
	}
	wantRunsOn := []string{"self-hosted", "Linux", "X64", "slo-cluster"}
	gotRunsOn := publishJob["runs-on"].([]any)
	if len(gotRunsOn) != len(wantRunsOn) {
		t.Fatalf("publish-oci-image runs-on = %#v, want %#v", gotRunsOn, wantRunsOn)
	}
	for i, want := range wantRunsOn {
		if gotRunsOn[i] != want {
			t.Fatalf("publish-oci-image runs-on[%d] = %#v, want %q", i, gotRunsOn[i], want)
		}
	}
	if publishJob["timeout-minutes"] != 20 {
		t.Fatalf("publish-oci-image timeout-minutes = %#v, want 20", publishJob["timeout-minutes"])
	}
	pubPerms := publishJob["permissions"].(map[string]any)
	if len(pubPerms) != 2 || pubPerms["contents"] != "read" || pubPerms["packages"] != "write" {
		t.Fatalf("publish-oci-image permissions = %#v, want contents:read, packages:write", pubPerms)
	}

	checkout := publishJob["steps"].([]any)[0].(map[string]any)
	if checkout["uses"] != "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1" {
		t.Fatalf("checkout uses = %#v", checkout["uses"])
	}
	checkoutWith := checkout["with"].(map[string]any)
	if checkoutWith["fetch-depth"] != 0 || checkoutWith["persist-credentials"] != false {
		t.Fatalf("checkout with = %#v", checkoutWith)
	}

	verifyDocker := findStepByName(t, publishJob, "Verify native Docker daemon and buildx")
	verifyDockerRun := verifyDocker["run"].(string)
	for _, needle := range []string{"docker info --format '{{.ServerVersion}}'", "docker buildx version"} {
		if !strings.Contains(verifyDockerRun, needle) {
			t.Fatalf("verify docker step missing %q", needle)
		}
	}

	publishStep := findStepByName(t, publishJob, "Build and push multi-arch chef-relay OCI image")
	pubEnv := publishStep["env"].(map[string]any)
	for k, want := range map[string]string{
		"TAG":     "${{ needs.release.outputs.tag }}",
		"VERSION": "${{ needs.release.outputs.version }}",
		"TARGET":  "${{ needs.release.outputs.target }}",
	} {
		if pubEnv[k] != want {
			t.Fatalf("publish step env[%s] = %#v, want %q", k, pubEnv[k], want)
		}
	}
	pubRun := publishStep["run"].(string)
	if strings.Contains(pubRun, "${{") {
		t.Fatal("publish step run must not interpolate GitHub expressions directly")
	}
	for _, needle := range []string{
		`git checkout --detach "$TARGET"`,
		`DOCKER_CONFIG="$(mktemp -d "${RUNNER_TEMP:-/tmp}/docker-config.XXXXXX")"`,
		`export DOCKER_CONFIG`,
		`builder="chef-relay-builder-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"`,
		`docker buildx rm -f "$builder"`,
		`docker logout ghcr.io`,
		`rm -rf "$DOCKER_CONFIG"`,
		`trap cleanup EXIT`,
	} {
		if !strings.Contains(pubRun, needle) {
			t.Fatalf("publish step run missing %q", needle)
		}
	}
}

func TestReleaseWorkflowShellStepsAreSyntacticallyValid(t *testing.T) {
	doc := loadReleaseWorkflow(t)
	jobs := doc["jobs"].(map[string]any)
	for jobID, rawJob := range jobs {
		job := rawJob.(map[string]any)
		for _, rawStep := range job["steps"].([]any) {
			step := rawStep.(map[string]any)
			script, ok := step["run"].(string)
			if !ok {
				continue
			}
			stepName, _ := step["name"].(string)
			if stepName == "" {
				stepName = "unnamed"
			}
			t.Run(jobID+"/"+stepName, func(t *testing.T) {
				if strings.Contains(script, "${{") {
					t.Fatal("run script must not contain raw ${{ expression interpolation")
				}
				tmp := filepath.Join(t.TempDir(), "step.sh")
				if err := os.WriteFile(tmp, []byte(script), 0o600); err != nil {
					t.Fatal(err)
				}
				if out, err := exec.Command("bash", "-n", tmp).CombinedOutput(); err != nil {
					t.Fatalf("bash -n failed: %v\n%s", err, out)
				}
			})
		}
	}
}

func TestSemverOverflowRejected(t *testing.T) {
	tooBig := "99999999999999999999999999999"
	for _, tag := range []string{
		"v" + tooBig + ".0.0",
		"v1." + tooBig + ".0",
		"v1.0." + tooBig,
	} {
		if _, err := computeNext(tag, []string{"fix: x"}, ""); err == nil {
			t.Fatalf("expected overflow error for %s", tag)
		}
	}
	maxStr := fmt.Sprintf("%d", math.MaxInt)
	cases := []struct {
		tag string
		msg string
	}{
		{"v" + maxStr + ".0.0", "feat!: break"},
		{"v0." + maxStr + ".0", "feat!: break"},
		{"v1." + maxStr + ".0", "feat: add"},
		{"v1.2." + maxStr, "fix: patch"},
	}
	for _, tc := range cases {
		if _, err := computeNext(tc.tag, []string{tc.msg}, ""); err == nil {
			t.Fatalf("expected bump overflow error for %s with %q", tc.tag, tc.msg)
		}
	}
}
