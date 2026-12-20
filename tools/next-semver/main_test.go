package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_DOCKER_STUB") == "1" {
		os.Exit(runDockerStub(os.Args[1:]))
	}
	os.Exit(m.Run())
}

type dockerInspectBehavior struct {
	RC     int    `json:"rc"`
	Stderr string `json:"stderr"`
	Digest string `json:"digest"`
}

func runDockerStub(args []string) int {
	logPath := os.Getenv("DOCKER_CALLS_LOG")
	if logPath != "" {
		raw, err := json.Marshal(args)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "marshal args: %v\n", err)
			return 98
		}
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "open log: %v\n", err)
			return 98
		}
		_, _ = f.Write(append(raw, '\n'))
		_ = f.Close()
	}

	if len(args) >= 2 && (args[0] == "login" || args[0] == "logout") && args[1] == "ghcr.io" {
		return 0
	}
	if len(args) >= 2 && args[0] == "buildx" && args[1] == "inspect" {
		return 1
	}
	if len(args) >= 2 && args[0] == "buildx" && (args[1] == "create" || args[1] == "use" || args[1] == "rm") {
		return 0
	}
	if len(args) >= 4 && args[0] == "buildx" && args[1] == "imagetools" && args[2] == "inspect" {
		ref := args[3]
		raw, err := os.ReadFile(os.Getenv("DOCKER_INSPECT_BEHAVIOR"))
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "read behavior: %v\n", err)
			return 97
		}
		var behavior map[string]dockerInspectBehavior
		if err := json.Unmarshal(raw, &behavior); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "unmarshal behavior: %v\n", err)
			return 97
		}
		entry, ok := behavior[ref]
		if !ok {
			_, _ = fmt.Fprintf(os.Stderr, "unexpected inspect ref: %s\n", ref)
			return 96
		}
		if entry.RC != 0 {
			_, _ = fmt.Fprint(os.Stderr, entry.Stderr)
			return entry.RC
		}
		if slices.Contains(args, "--format") {
			b, _ := json.Marshal(entry.Digest)
			_, _ = fmt.Fprintf(os.Stdout, "%s\n", b)
		}
		return 0
	}
	if len(args) >= 3 && args[0] == "buildx" && args[1] == "imagetools" && args[2] == "create" {
		return 0
	}
	if len(args) >= 2 && args[0] == "buildx" && args[1] == "build" {
		idx := slices.Index(args, "--metadata-file")
		if idx >= 0 && idx+1 < len(args) {
			meta := map[string]string{
				"containerimage.digest": "sha256:freshbuild000000000000000000000000000000000000000000000000000000",
			}
			b, _ := json.Marshal(meta)
			if err := os.WriteFile(args[idx+1], b, 0o600); err != nil {
				_, _ = fmt.Fprintf(os.Stderr, "write metadata: %v\n", err)
				return 95
			}
		}
		return 0
	}
	_, _ = fmt.Fprintf(os.Stderr, "unexpected docker args: %v\n", args)
	return 99
}

func runOCIPublishStep(
	t *testing.T,
	version string,
	behavior map[string]dockerInspectBehavior,
) (int, string, string, [][]string, map[string]string) {
	t.Helper()
	doc := loadReleaseWorkflow(t)
	jobs := doc["jobs"].(map[string]any)
	ociJob := jobs["publish-oci-image"].(map[string]any)
	var publishRun string
	for _, raw := range ociJob["steps"].([]any) {
		step := raw.(map[string]any)
		if step["id"] == "oci_publish" {
			publishRun = step["run"].(string)
			break
		}
	}
	if publishRun == "" {
		t.Fatal("oci_publish step not found in release.yml")
	}

	tmpDir := t.TempDir()
	repoDir := filepath.Join(tmpDir, "repo")
	if err := os.MkdirAll(repoDir, 0o750); err != nil {
		t.Fatal(err)
	}
	gitEnv := append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	runGit := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = gitEnv
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-q")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("stub\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-q", "-m", "init")
	target := runGit("rev-parse", "HEAD")
	runGit("tag", "v"+version, target)

	binDir := filepath.Join(tmpDir, "bin")
	if err := os.MkdirAll(binDir, 0o750); err != nil {
		t.Fatal(err)
	}
	callsLog := filepath.Join(tmpDir, "docker-calls.jsonl")
	behaviorFile := filepath.Join(tmpDir, "inspect-behavior.json")
	behaviorRaw, err := json.Marshal(behavior)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(behaviorFile, behaviorRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	runnerTemp := filepath.Join(tmpDir, "runner-temp")
	if err := os.MkdirAll(runnerTemp, 0o750); err != nil {
		t.Fatal(err)
	}
	githubOutput := filepath.Join(tmpDir, "github-output")
	if err := os.WriteFile(githubOutput, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	selfExe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dockerWrapper := fmt.Sprintf("#!/bin/sh\nexport GO_WANT_DOCKER_STUB=1\nexec %q \"$@\"\n", selfExe)
	dockerPath := filepath.Join(binDir, "docker")
	if err := os.WriteFile(dockerPath, []byte(dockerWrapper), 0o700); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("bash", "-euo", "pipefail", "-c", publishRun)
	cmd.Dir = repoDir
	cmd.Env = append(os.Environ(),
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"DOCKER_CALLS_LOG="+callsLog,
		"DOCKER_INSPECT_BEHAVIOR="+behaviorFile,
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
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	runErr := cmd.Run()
	exitCode := 0
	if runErr != nil {
		if ee, ok := runErr.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			t.Fatalf("exec bash: %v", runErr)
		}
	}

	var calls [][]string
	if rawCalls, err := os.ReadFile(callsLog); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(rawCalls)), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var call []string
			if err := json.Unmarshal([]byte(line), &call); err != nil {
				t.Fatalf("unmarshal call %q: %v", line, err)
			}
			calls = append(calls, call)
		}
	}

	outputs := map[string]string{}
	if rawOut, err := os.ReadFile(githubOutput); err == nil {
		for _, line := range strings.Split(string(rawOut), "\n") {
			if k, v, ok := strings.Cut(line, "="); ok {
				outputs[k] = v
			}
		}
	}
	return exitCode, stdoutBuf.String(), stderrBuf.String(), calls, outputs
}

func TestOCIAttestationGatedOnBuiltOutputAndEmitsBuiltFalseOnReuse(t *testing.T) {
	doc := loadReleaseWorkflow(t)
	ociJob := doc["jobs"].(map[string]any)["publish-oci-image"].(map[string]any)
	attestStep := findStepByName(t, ociJob, "Attest chef-relay OCI image")
	if attestStep["if"] != "steps.oci_publish.outputs.built == 'true'" {
		t.Fatalf("attest step if = %#v", attestStep["if"])
	}

	const image = "ghcr.io/groeponline/chef-relay"
	const existingDigest = "sha256:existing00000000000000000000000000000000000000000000000000000000"

	// Fresh build: both version tags not found -> builds and emits built=true.
	rc, stdout, stderr, calls, outputs := runOCIPublishStep(t, "1.2.3", map[string]dockerInspectBehavior{
		image + ":1.2.3":  {RC: 1, Stderr: "ERROR: manifest unknown\n"},
		image + ":v1.2.3": {RC: 1, Stderr: "ERROR: 404 Not Found\n"},
	})
	if rc != 0 {
		t.Fatalf("fresh build rc=%d\nstdout=%s\nstderr=%s", rc, stdout, stderr)
	}
	if outputs["built"] != "true" || outputs["image_name"] != image || !strings.HasPrefix(outputs["image_digest"], "sha256:freshbuild") {
		t.Fatalf("fresh build outputs = %#v", outputs)
	}
	var buildCalls [][]string
	for _, c := range calls {
		if len(c) >= 2 && c[0] == "buildx" && c[1] == "build" {
			buildCalls = append(buildCalls, c)
		}
	}
	if len(buildCalls) != 1 {
		t.Fatalf("expected 1 buildx build call, got %d", len(buildCalls))
	}
	for _, wantTag := range []string{image + ":1.2.3", image + ":v1.2.3", image + ":latest"} {
		if !slices.Contains(buildCalls[0], wantTag) {
			t.Fatalf("buildx build call missing tag %q: %v", wantTag, buildCalls[0])
		}
	}

	// Full reuse: both version tags already exist -> skips build and emits built=false.
	rc, stdout, stderr, calls, outputs = runOCIPublishStep(t, "1.2.3", map[string]dockerInspectBehavior{
		image + ":1.2.3":  {RC: 0, Digest: existingDigest},
		image + ":v1.2.3": {RC: 0, Digest: existingDigest},
		image + ":latest": {RC: 0, Digest: existingDigest},
	})
	if rc != 0 {
		t.Fatalf("reuse rc=%d\nstdout=%s\nstderr=%s", rc, stdout, stderr)
	}
	if outputs["built"] != "false" || outputs["image_digest"] != existingDigest {
		t.Fatalf("reuse outputs = %#v", outputs)
	}
	for _, c := range calls {
		if len(c) >= 2 && c[0] == "buildx" && c[1] == "build" {
			t.Fatalf("unexpected buildx build on reuse: %v", c)
		}
		if len(c) >= 3 && c[0] == "buildx" && c[1] == "imagetools" && c[2] == "create" {
			t.Fatalf("unexpected imagetools create on full reuse: %v", c)
		}
	}
}

func TestOCIImagetoolsInspectFailsClosedOnTransientRegistryOrAuthErrors(t *testing.T) {
	const image = "ghcr.io/groeponline/chef-relay"
	for _, errMsg := range []string{
		"ERROR: 401 Unauthorized\n",
		"ERROR: 503 Service Unavailable\n",
		"ERROR: dial tcp: connection refused\n",
	} {
		t.Run(strings.TrimSpace(errMsg), func(t *testing.T) {
			rc, _, stderr, calls, outputs := runOCIPublishStep(t, "1.2.3", map[string]dockerInspectBehavior{
				image + ":1.2.3":  {RC: 1, Stderr: errMsg},
				image + ":v1.2.3": {RC: 1, Stderr: "not found\n"},
			})
			if rc == 0 {
				t.Fatalf("expected non-zero exit code for %q", errMsg)
			}
			if !strings.Contains(stderr, "failed to inspect OCI tag") {
				t.Fatalf("stderr = %q, want 'failed to inspect OCI tag'", stderr)
			}
			if len(outputs) != 0 {
				t.Fatalf("expected empty outputs on error, got %#v", outputs)
			}
			for _, c := range calls {
				if len(c) >= 2 && c[0] == "buildx" && c[1] == "build" {
					t.Fatalf("unexpected buildx build on inspect error: %v", c)
				}
				if len(c) >= 3 && c[0] == "buildx" && c[1] == "imagetools" && c[2] == "create" {
					t.Fatalf("unexpected imagetools create on inspect error: %v", c)
				}
			}
		})
	}
}

func TestOCIPartialVersionTagMirrorsExistingDigestWithoutRebuilding(t *testing.T) {
	const image = "ghcr.io/groeponline/chef-relay"
	const existingDigest = "sha256:partial000000000000000000000000000000000000000000000000000000000"

	rc, stdout, stderr, calls, outputs := runOCIPublishStep(t, "1.2.3", map[string]dockerInspectBehavior{
		image + ":1.2.3":  {RC: 0, Digest: existingDigest},
		image + ":v1.2.3": {RC: 1, Stderr: "ERROR: manifest unknown\n"},
		image + ":latest": {RC: 1, Stderr: "not found\n"},
	})
	if rc != 0 {
		t.Fatalf("partial mirror rc=%d\nstdout=%s\nstderr=%s", rc, stdout, stderr)
	}
	if outputs["built"] != "false" || outputs["image_name"] != image || outputs["image_digest"] != existingDigest {
		t.Fatalf("partial mirror outputs = %#v", outputs)
	}
	var createCalls [][]string
	for _, c := range calls {
		if len(c) >= 2 && c[0] == "buildx" && c[1] == "build" {
			t.Fatalf("unexpected buildx build on partial mirror: %v", c)
		}
		if len(c) >= 3 && c[0] == "buildx" && c[1] == "imagetools" && c[2] == "create" {
			createCalls = append(createCalls, c)
		}
	}
	wantCreate := []string{
		"buildx", "imagetools", "create",
		"-t", image + ":v1.2.3",
		"-t", image + ":latest",
		image + "@" + existingDigest,
	}
	if len(createCalls) != 1 || !slices.Equal(createCalls[0], wantCreate) {
		t.Fatalf("createCalls = %#v, want [%#v]", createCalls, wantCreate)
	}
}

func TestReleaseWorkflowSplitsOCIPublishToSLOClusterWithIsolation(t *testing.T) {
	doc := loadReleaseWorkflow(t)
	perms, ok := doc["permissions"].(map[string]any)
	if !ok || len(perms) != 0 {
		t.Fatalf("top-level permissions = %#v, want empty map", doc["permissions"])
	}

	jobs := doc["jobs"].(map[string]any)
	validateJob := jobs["validate-and-build"].(map[string]any)
	valPerms := validateJob["permissions"].(map[string]any)
	if len(valPerms) != 3 || valPerms["actions"] != "read" || valPerms["checks"] != "read" || valPerms["contents"] != "read" {
		t.Fatalf("validate-and-build permissions = %#v, want actions:read, checks:read, contents:read", valPerms)
	}
	if _, hasPackages := valPerms["packages"]; hasPackages {
		t.Fatalf("validate-and-build job must not request packages permission")
	}

	valOutputs := validateJob["outputs"].(map[string]any)
	wantOutputs := map[string]string{
		"tag":               "${{ steps.validate.outputs.tag }}",
		"version":           "${{ steps.validate.outputs.version }}",
		"target":            "${{ steps.validate.outputs.target }}",
		"milestone_profile": "${{ steps.validate.outputs.milestone_profile }}",
		"milestone_run_url": "${{ steps.validate.outputs.milestone_run_url }}",
	}
	if len(valOutputs) != len(wantOutputs) {
		t.Fatalf("validate-and-build outputs = %#v, want %#v", valOutputs, wantOutputs)
	}
	for k, want := range wantOutputs {
		if valOutputs[k] != want {
			t.Fatalf("validate-and-build output %s = %#v, want %q", k, valOutputs[k], want)
		}
	}

	validate := findStepByName(t, validateJob, "Validate immutable tag target")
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
	if publishJob["needs"] != "validate-and-build" {
		t.Fatalf("publish-oci-image needs = %#v, want validate-and-build", publishJob["needs"])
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
	if len(pubPerms) != 4 || pubPerms["contents"] != "read" || pubPerms["packages"] != "write" || pubPerms["id-token"] != "write" || pubPerms["attestations"] != "write" {
		t.Fatalf("publish-oci-image permissions = %#v, want contents:read, packages:write, id-token:write, attestations:write", pubPerms)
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
		"TAG":     "${{ needs.validate-and-build.outputs.tag }}",
		"VERSION": "${{ needs.validate-and-build.outputs.version }}",
		"TARGET":  "${{ needs.validate-and-build.outputs.target }}",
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
