package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestVerifyWorkflowIntegratesTypeScriptSDK(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	makefileBytes, err := os.ReadFile(filepath.Join(root, "GNUmakefile"))
	if err != nil {
		t.Fatalf("read GNUmakefile: %v", err)
	}
	makefile := string(makefileBytes)
	if !strings.Contains(makefile, "go run ./tools/cmd/gen-orchestra-ts-sdk --check") {
		t.Error("GNUmakefile verify-openapi must invoke gen-orchestra-ts-sdk --check")
	}
	if !strings.Contains(makefile, "verify-ts-sdk:\n\tcd packages/orchestra-sdk && npm ci --ignore-scripts --no-audit --no-fund && npm test") {
		t.Error("GNUmakefile must define verify-ts-sdk running npm ci and npm test in packages/orchestra-sdk")
	}

	if _, err := os.Stat(filepath.Join(root, "packages/orchestra-sdk/package-lock.json")); err != nil {
		t.Fatalf("packages/orchestra-sdk/package-lock.json must exist: %v", err)
	}

	vJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	tsJob, ok := vJobs["verify-ts-sdk"]
	if !ok {
		t.Fatal("verify.yml missing verify-ts-sdk job")
	}
	if !isSLORunner(tsJob["runs-on"], true) {
		t.Errorf("verify-ts-sdk runs-on=%#v, want PR/self-hosted ARM64 routing", tsJob["runs-on"])
	}
	tsSteps := jobSteps(t, tsJob)
	detectNode := findStep(t, tsSteps, "Detect preinstalled Node")
	if detectIf, _ := detectNode["if"].(string); normalizeWorkflowExpr(detectIf) != "runner.environment == 'self-hosted'" {
		t.Errorf("verify-ts-sdk detect-node if=%q, want runner.environment == 'self-hosted'", detectIf)
	}
	hostedNode := findStep(t, tsSteps, "Set up Node (hosted)")
	hostedIf, _ := hostedNode["if"].(string)
	if normalizeWorkflowExpr(hostedIf) != "runner.environment != 'self-hosted'" {
		t.Errorf("verify-ts-sdk hosted setup-node if=%q, want runner.environment != 'self-hosted' alone so hosted npm cache runs even when Node 22 is in toolcache", hostedIf)
	}
	withMap, _ := hostedNode["with"].(map[string]any)
	if withMap["cache"] != "npm" || withMap["cache-dependency-path"] != "packages/orchestra-sdk/package-lock.json" {
		t.Errorf("verify-ts-sdk hosted setup-node cache config=%#v, want cache=npm and cache-dependency-path=packages/orchestra-sdk/package-lock.json", withMap)
	}
	selfHostedNode := findStep(t, tsSteps, "Set up Node (self-hosted)")
	selfHostedIf, _ := selfHostedNode["if"].(string)
	if !strings.Contains(selfHostedIf, "runner.environment == 'self-hosted'") {
		t.Errorf("verify-ts-sdk self-hosted setup-node if=%q, must target self-hosted runners", selfHostedIf)
	}
	selfHostedWith, _ := selfHostedNode["with"].(map[string]any)
	if selfHostedWith["package-manager-cache"] != false || selfHostedWith["cache"] != nil {
		t.Errorf("verify-ts-sdk self-hosted setup-node with=%#v, want package-manager-cache=false and no remote cache", selfHostedWith)
	}
	npmCacheStep := findStep(t, tsSteps, "Scope npm cache to shared host cache")
	if run, _ := npmCacheStep["run"].(string); !strings.Contains(run, "NPM_CONFIG_CACHE=") {
		t.Errorf("verify-ts-sdk scope npm cache step must export NPM_CONFIG_CACHE, got %q", run)
	}
	testStep := findStep(t, tsSteps, "Build and test @groeponline/orchestra-sdk")
	if run, _ := testStep["run"].(string); strings.TrimSpace(run) != "make verify-ts-sdk" {
		t.Errorf("verify-ts-sdk run=%q, want make verify-ts-sdk", run)
	}

	verifyJob := vJobs["verify"]
	needs := anyStrings(verifyJob["needs"])
	if !slices.Contains(needs, "verify-ts-sdk") {
		t.Errorf("verify.needs=%v, must include verify-ts-sdk", needs)
	}
	requireStep := findStep(t, jobSteps(t, verifyJob), "Require both architectures and both cluster lanes")
	requireEnv, _ := requireStep["env"].(map[string]any)
	if requireEnv["TS_SDK_RESULT"] != "${{ needs['verify-ts-sdk'].result }}" {
		t.Errorf("verify require step TS_SDK_RESULT=%#v", requireEnv["TS_SDK_RESULT"])
	}
	if run, _ := requireStep["run"].(string); !strings.Contains(run, `test "$TS_SDK_RESULT" = success`) {
		t.Errorf("verify require step must assert TS_SDK_RESULT == success, got %q", run)
	}
}

func TestVerifyWorkflowIntegratesMobileUI(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	makefileBytes, err := os.ReadFile(filepath.Join(root, "GNUmakefile"))
	if err != nil {
		t.Fatalf("read GNUmakefile: %v", err)
	}
	makefile := string(makefileBytes)
	for _, want := range []string{
		"verify-mobile-ui: build-mobile-ui\n\tcd web/mobile && npm run lint\n\tcd web/mobile && npm run check\n\tcd web/mobile && npm test\n\t$(MAKE) verify-mobile-ui-clean",
		"verify-mobile-ui-clean:\n\tgit diff --exit-code -- internal/mobileui/dist/",
	} {
		if !strings.Contains(makefile, want) {
			t.Errorf("GNUmakefile missing expected mobile UI target fragment %q", want)
		}
	}

	if _, err := os.Stat(filepath.Join(root, "web/mobile/package-lock.json")); err != nil {
		t.Fatalf("web/mobile/package-lock.json must exist: %v", err)
	}

	vJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	mobileJob, ok := vJobs["verify-mobile-ui"]
	if !ok {
		t.Fatal("verify.yml missing verify-mobile-ui job")
	}
	if !isSLORunner(mobileJob["runs-on"], true) {
		t.Errorf("verify-mobile-ui runs-on=%#v, want PR/self-hosted ARM64 routing", mobileJob["runs-on"])
	}
	mobileSteps := jobSteps(t, mobileJob)
	detectNode := findStep(t, mobileSteps, "Detect preinstalled Node")
	if detectIf, _ := detectNode["if"].(string); normalizeWorkflowExpr(detectIf) != "runner.environment == 'self-hosted'" {
		t.Errorf("verify-mobile-ui detect-node if=%q, want runner.environment == 'self-hosted'", detectIf)
	}
	hostedNode := findStep(t, mobileSteps, "Set up Node (hosted)")
	hostedIf, _ := hostedNode["if"].(string)
	if normalizeWorkflowExpr(hostedIf) != "runner.environment != 'self-hosted'" {
		t.Errorf("verify-mobile-ui hosted setup-node if=%q, want runner.environment != 'self-hosted' alone so hosted npm cache runs even when Node 22 is in toolcache", hostedIf)
	}
	withMap, _ := hostedNode["with"].(map[string]any)
	cacheDepPath, _ := withMap["cache-dependency-path"].(string)
	if withMap["cache"] != "npm" || !strings.Contains(cacheDepPath, "web/mobile/package-lock.json") {
		t.Errorf("verify-mobile-ui hosted setup-node cache config=%#v, want cache=npm and cache-dependency-path including web/mobile/package-lock.json", withMap)
	}
	selfHostedNode := findStep(t, mobileSteps, "Set up Node (self-hosted)")
	selfHostedWith, _ := selfHostedNode["with"].(map[string]any)
	if selfHostedWith["package-manager-cache"] != false || selfHostedWith["cache"] != nil {
		t.Errorf("verify-mobile-ui self-hosted setup-node with=%#v, want package-manager-cache=false and no remote cache", selfHostedWith)
	}
	npmCacheStep := findStep(t, mobileSteps, "Scope npm cache to shared host cache")
	if run, _ := npmCacheStep["run"].(string); !strings.Contains(run, "NPM_CONFIG_CACHE=") {
		t.Errorf("verify-mobile-ui scope npm cache step must export NPM_CONFIG_CACHE, got %q", run)
	}
	testStep := findStep(t, mobileSteps, "Build, typecheck, and test Orchestra mobile PWA")
	if run, _ := testStep["run"].(string); strings.TrimSpace(run) != "make verify-mobile-ui" {
		t.Errorf("verify-mobile-ui run=%q, want make verify-mobile-ui", run)
	}

	verifyJob := vJobs["verify"]
	needs := anyStrings(verifyJob["needs"])
	if !slices.Contains(needs, "verify-mobile-ui") {
		t.Errorf("verify.needs=%v, must include verify-mobile-ui", needs)
	}
	requireStep := findStep(t, jobSteps(t, verifyJob), "Require both architectures and both cluster lanes")
	requireEnv, _ := requireStep["env"].(map[string]any)
	if requireEnv["MOBILE_UI_RESULT"] != "${{ needs['verify-mobile-ui'].result }}" {
		t.Errorf("verify require step MOBILE_UI_RESULT=%#v", requireEnv["MOBILE_UI_RESULT"])
	}
	if run, _ := requireStep["run"].(string); !strings.Contains(run, `test "$MOBILE_UI_RESULT" = success`) {
		t.Errorf("verify require step must assert MOBILE_UI_RESULT == success, got %q", run)
	}
}

func TestReleaseWorkflowChainsReleaseSDKs(t *testing.T) {
	t.Parallel()
	rJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/release.yml"))
	pubSDKs, ok := rJobs["publish-sdks"]
	if !ok {
		t.Fatal("release.yml missing publish-sdks job")
	}
	if pubSDKs["uses"] != "./.github/workflows/release-sdks.yml" {
		t.Errorf("publish-sdks uses=%#v, want ./.github/workflows/release-sdks.yml", pubSDKs["uses"])
	}
	needs := anyStrings(pubSDKs["needs"])
	for _, want := range []string{"validate-and-build", "publish-github-release"} {
		if !slices.Contains(needs, want) {
			t.Errorf("publish-sdks needs=%v, missing %q", needs, want)
		}
	}
	withMap, _ := pubSDKs["with"].(map[string]any)
	if withMap["source_sha"] != "${{ needs.validate-and-build.outputs.target }}" {
		t.Errorf("publish-sdks with.source_sha=%#v", withMap["source_sha"])
	}
	if withMap["release_tag"] != "${{ needs.validate-and-build.outputs.tag }}" {
		t.Errorf("publish-sdks with.release_tag=%#v", withMap["release_tag"])
	}
	wantPerms := map[string]string{
		"actions":      "read",
		"attestations": "write",
		"contents":     "read",
		"id-token":     "write",
		"packages":     "write",
	}
	perms, _ := pubSDKs["permissions"].(map[string]any)
	if len(perms) != len(wantPerms) {
		t.Errorf("publish-sdks permissions=%#v, want exact keys %#v", perms, wantPerms)
	}
	for k, want := range wantPerms {
		if perms[k] != want {
			t.Errorf("publish-sdks permissions.%s=%#v, want %q", k, perms[k], want)
		}
	}
}

func TestReleaseSDKsWorkflowSupportsTagsCachingAndNpmCI(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/release-sdks.yml"))
	for _, jobID := range []string{"release-gate", "verify-sdks", "publish-npm-sdk"} {
		job, ok := jobs[jobID]
		if !ok {
			t.Fatalf("release-sdks.yml missing job %q", jobID)
		}
		ifExpr, _ := job["if"].(string)
		if !strings.Contains(ifExpr, "startsWith(github.ref, 'refs/tags/v')") || !strings.Contains(ifExpr, "github.ref == 'refs/heads/main'") {
			t.Errorf("release-sdks.yml %s if=%q must allow refs/tags/v* and refs/heads/main", jobID, ifExpr)
		}
		steps := jobSteps(t, job)
		checkout := findStepByUsesPrefix(t, steps, "actions/checkout@")
		checkoutWith, _ := checkout["with"].(map[string]any)
		if checkoutWith["ref"] != "${{ github.sha }}" {
			t.Errorf("release-sdks.yml %s checkout ref=%#v, want ${{ github.sha }}", jobID, checkoutWith["ref"])
		}
		setupNode := findStepByUsesPrefix(t, steps, "actions/setup-node@")
		nodeWith, _ := setupNode["with"].(map[string]any)
		if nodeWith["package-manager-cache"] != false || nodeWith["cache"] != nil {
			t.Errorf("release-sdks.yml %s setup-node with=%#v, want package-manager-cache=false and no remote cache on self-hosted runners", jobID, nodeWith)
		}
		if jobID != "release-gate" {
			npmCacheStep := findStep(t, steps, "Scope npm cache to shared host cache")
			if run, _ := npmCacheStep["run"].(string); !strings.Contains(run, "NPM_CONFIG_CACHE=") {
				t.Errorf("release-sdks.yml %s scope npm cache step must export NPM_CONFIG_CACHE, got %q", jobID, run)
			}
		}
		for _, step := range steps {
			if run, ok := step["run"].(string); ok && strings.Contains(run, "npm install") {
				t.Errorf("release-sdks.yml %s step %v must use npm ci instead of npm install", jobID, step["name"])
			}
		}
	}
	setupGo := findStepByUsesPrefix(t, jobSteps(t, jobs["verify-sdks"]), "actions/setup-go@")
	goWith, _ := setupGo["with"].(map[string]any)
	if goWith["cache"] != false {
		t.Errorf("release-sdks.yml verify-sdks setup-go cache=%#v, want false", goWith["cache"])
	}

	gateOutputs, _ := jobs["release-gate"]["outputs"].(map[string]any)
	if gateOutputs["npm_dist_tag"] != "${{ steps.proof.outputs.npm_dist_tag }}" {
		t.Errorf("release-sdks.yml release-gate outputs.npm_dist_tag=%#v", gateOutputs["npm_dist_tag"])
	}
	if gateOutputs["release_version"] != "${{ steps.proof.outputs.release_version }}" {
		t.Errorf("release-sdks.yml release-gate outputs.release_version=%#v", gateOutputs["release_version"])
	}
	proofStep := findStep(t, jobSteps(t, jobs["release-gate"]), "Verify immutable release tag and commit SHA")
	proofRun, _ := proofStep["run"].(string)
	if !strings.Contains(proofRun, `(-m[0-9]+)?$`) {
		t.Errorf("release-sdks.yml release-gate must accept SLO milestone tags (-mN), got:\n%s", proofRun)
	}
	if !strings.Contains(proofRun, `release.prerelease !== isMilestone`) {
		t.Errorf("release-sdks.yml release-gate must match release.prerelease against milestone tag status")
	}
	stageStep := findStep(t, jobSteps(t, jobs["publish-npm-sdk"]), "Stage and pack @groeponline/orchestra-sdk")
	stageEnv, _ := stageStep["env"].(map[string]any)
	if stageEnv["RELEASE_TAG"] != "${{ needs.release-gate.outputs.release_tag }}" {
		t.Errorf("release-sdks.yml stage_npm env.RELEASE_TAG=%#v", stageEnv["RELEASE_TAG"])
	}
	if stageEnv["RELEASE_VERSION"] != "${{ needs.release-gate.outputs.release_version }}" {
		t.Errorf("release-sdks.yml stage_npm env.RELEASE_VERSION=%#v", stageEnv["RELEASE_VERSION"])
	}
	if stageEnv["NPM_DIST_TAG"] != "${{ needs.release-gate.outputs.npm_dist_tag }}" {
		t.Errorf("release-sdks.yml stage_npm env.NPM_DIST_TAG=%#v", stageEnv["NPM_DIST_TAG"])
	}
	stageRun, _ := stageStep["run"].(string)
	for _, want := range []string{
		`npm-sdk-stage`,
		`lock.packages[""].version = releaseVersion`,
		`tar -xOf "$tarball_path" package/package.json`,
		`npm view "${name}@${RELEASE_VERSION}" dist --json --registry=https://npm.pkg.github.com`,
		`Registry integrity mismatch`,
		`E404`,
	} {
		if !strings.Contains(stageRun, want) {
			t.Errorf("release-sdks.yml stage_npm must contain %q", want)
		}
	}
	pubStep := findStep(t, jobSteps(t, jobs["publish-npm-sdk"]), "Publish @groeponline/orchestra-sdk tarball")
	pubEnv, _ := pubStep["env"].(map[string]any)
	if pubEnv["NPM_DIST_TAG"] != "${{ needs.release-gate.outputs.npm_dist_tag }}" {
		t.Errorf("release-sdks.yml publish-npm-sdk env.NPM_DIST_TAG=%#v", pubEnv["NPM_DIST_TAG"])
	}
	if pubEnv["RELEASE_VERSION"] != "${{ steps.stage_npm.outputs.orchestra_sdk_version }}" {
		t.Errorf("release-sdks.yml publish-npm-sdk env.RELEASE_VERSION=%#v", pubEnv["RELEASE_VERSION"])
	}
	if pubEnv["EXPECTED_INTEGRITY"] != "${{ steps.stage_npm.outputs.orchestra_sdk_integrity }}" {
		t.Errorf("release-sdks.yml publish-npm-sdk env.EXPECTED_INTEGRITY=%#v", pubEnv["EXPECTED_INTEGRITY"])
	}
	pubRun, _ := pubStep["run"].(string)
	for _, want := range []string{
		`tar -xOf "$TARBALL_PATH" package/package.json`,
		`Tarball integrity changed before publish`,
		`--tag "$NPM_DIST_TAG"`,
	} {
		if !strings.Contains(pubRun, want) {
			t.Errorf("release-sdks.yml publish-npm-sdk must contain %q", want)
		}
	}
}

func TestReleaseSDKsPreinstalledAuthPreservesUserNpmrc(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/release-sdks.yml"))
	authStep := findStep(t, jobSteps(t, jobs["publish-npm-sdk"]), "Configure GitHub Packages auth when using preinstalled Node")
	authRun, _ := authStep["run"].(string)
	if strings.Contains(authRun, ".npmrc\"") && strings.Contains(authRun, "HOME") {
		t.Fatalf("publish-npm-sdk auth step must not overwrite $HOME/.npmrc, got:\n%s", authRun)
	}
	if !strings.Contains(authRun, "NPM_CONFIG_USERCONFIG=") {
		t.Fatalf("publish-npm-sdk auth step must export NPM_CONFIG_USERCONFIG via GITHUB_ENV, got:\n%s", authRun)
	}

	tmpHome := t.TempDir()
	tmpRunner := t.TempDir()
	githubEnv := filepath.Join(t.TempDir(), "github_env")
	if err := os.WriteFile(githubEnv, nil, 0o600); err != nil {
		t.Fatalf("create github_env: %v", err)
	}
	existingNpmrc := filepath.Join(tmpHome, ".npmrc")
	wantExisting := "registry=https://registry.npmjs.org/\n//registry.npmjs.org/:_authToken=keep-me\n"
	if err := os.WriteFile(existingNpmrc, []byte(wantExisting), 0o600); err != nil {
		t.Fatalf("write existing .npmrc: %v", err)
	}

	cmd := exec.Command("bash", "-c", authRun)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + tmpHome,
		"RUNNER_TEMP=" + tmpRunner,
		"GITHUB_ENV=" + githubEnv,
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run publish auth step: %v\n%s", err, out)
	}

	gotExisting, err := os.ReadFile(existingNpmrc)
	if err != nil {
		t.Fatalf("read existing .npmrc: %v", err)
	}
	if string(gotExisting) != wantExisting {
		t.Fatalf("existing $HOME/.npmrc was modified: got %q, want %q", string(gotExisting), wantExisting)
	}

	envBytes, err := os.ReadFile(githubEnv)
	if err != nil {
		t.Fatalf("read GITHUB_ENV: %v", err)
	}
	wantNpmrcPath := filepath.Join(tmpRunner, "orchestra-publish.npmrc")
	wantEnvLine := "NPM_CONFIG_USERCONFIG=" + wantNpmrcPath
	if !strings.Contains(string(envBytes), wantEnvLine) {
		t.Fatalf("GITHUB_ENV=%q, want line %q", string(envBytes), wantEnvLine)
	}
	scopedBytes, err := os.ReadFile(wantNpmrcPath)
	if err != nil {
		t.Fatalf("read scoped npmrc %s: %v", wantNpmrcPath, err)
	}
	for _, want := range []string{
		"@groeponline:registry=https://npm.pkg.github.com",
		"//npm.pkg.github.com/:_authToken=${NODE_AUTH_TOKEN}",
	} {
		if !strings.Contains(string(scopedBytes), want) {
			t.Errorf("scoped npmrc missing %q; got:\n%s", want, string(scopedBytes))
		}
	}
}

func anyStrings(raw any) []string {
	switch v := raw.(type) {
	case string:
		return []string{v}
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
