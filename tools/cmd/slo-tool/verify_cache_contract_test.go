package main

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestVerifyWorkflowHostedGoCachingContract(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	const (
		selfHostedOnly  = "runner.environment == 'self-hosted'"
		selfHostedClean = "always() && runner.environment == 'self-hosted'"
		hostedTrusted   = "runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
		hostedSave      = "success() && runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
	)

	for _, key := range []string{"native-amd64", "native-arm64", "analysis-arm64", "verify-cluster", "verify-cluster-arm64"} {
		steps := jobSteps(t, jobs[key])

		setupGo := findStepByUsesPrefix(t, steps, "actions/setup-go@")
		withMap, _ := setupGo["with"].(map[string]any)
		if got, ok := withMap["cache"].(bool); !ok || got {
			t.Errorf("%s actions/setup-go cache=%#v, want false (self-hosted ARC runners use host/R2 cache)", key, withMap["cache"])
		}

		restoreR2 := findStep(t, steps, "Restore Go caches from R2")
		if got := restoreR2["if"]; got != hostedTrusted {
			t.Errorf("%s r2-restore-cache if=%#v, want %q", key, got, hostedTrusted)
		}
		if got, _ := restoreR2["continue-on-error"].(bool); !got {
			t.Errorf("%s r2-restore-cache continue-on-error=%#v, want true", key, restoreR2["continue-on-error"])
		}
		if runText, _ := restoreR2["run"].(string); !strings.Contains(runText, "smart-load-orchestra/${EXPECTED_ARCH}/go-cache") {
			t.Errorf("%s r2-restore-cache missing expected R2 prefix", key)
		}

		saveR2 := findStep(t, steps, "Save Go caches to R2")
		if got := saveR2["if"]; got != hostedSave {
			t.Errorf("%s r2-save-cache if=%#v, want %q", key, got, hostedSave)
		}
		if got, _ := saveR2["continue-on-error"].(bool); !got {
			t.Errorf("%s r2-save-cache continue-on-error=%#v, want true", key, saveR2["continue-on-error"])
		}
		if runText, _ := saveR2["run"].(string); !strings.Contains(runText, `--also-key "build-${go_ver}-latest-${CACHE_LANE}.tar.gz"`) {
			t.Errorf("%s r2-save-cache missing build latest fallback key write", key)
		}

		scopeCache := findStep(t, steps, "Scope Go caches to shared host cache")
		if got := scopeCache["if"]; got != selfHostedOnly {
			t.Errorf("%s scope-cache if=%#v, want %q", key, got, selfHostedOnly)
		}

		diskBudget := findStep(t, steps, "Keep Go cache inside runner disk budget")
		if got := diskBudget["if"]; got != selfHostedOnly {
			t.Errorf("%s disk-budget if=%#v, want %q", key, got, selfHostedOnly)
		}

		releaseLease := findStep(t, steps, "Release shared host cache lease")
		if got := releaseLease["if"]; got != selfHostedClean {
			t.Errorf("%s release-cache-lease if=%#v, want %q", key, got, selfHostedClean)
		}
	}

	// Best-effort coverage.xml R2 mirror in native-amd64.
	covMirror := findStep(t, jobSteps(t, jobs["native-amd64"]), "Mirror coverage report to R2")
	if got, _ := covMirror["continue-on-error"].(bool); !got {
		t.Errorf("native-amd64 coverage mirror continue-on-error=%#v, want true", covMirror["continue-on-error"])
	}
	if runText, _ := covMirror["run"].(string); !strings.Contains(runText, "smart-load-orchestra/artifacts/${HEAD_SHA}/coverage.xml") {
		t.Errorf("native-amd64 coverage mirror missing expected artifact key")
	}

	verifyJob := jobs["verify"]
	if !isSLORunner(verifyJob["runs-on"], true) {
		t.Errorf("verify runs-on=%#v, want PR/self-hosted ARM64 routing", verifyJob["runs-on"])
	}
	verifySteps := jobSteps(t, verifyJob)
	verifySetupGo := findStepByUsesPrefix(t, verifySteps, "actions/setup-go@")
	verifyWith, _ := verifySetupGo["with"].(map[string]any)
	if got, ok := verifyWith["cache"].(bool); !ok || got {
		t.Errorf("verify actions/setup-go cache=%#v, want false", verifyWith["cache"])
	}

	// Best-effort milestone-evidence.json R2 mirror in verify.
	evidenceMirror := findStep(t, verifySteps, "Mirror milestone evidence to R2")
	if got, _ := evidenceMirror["continue-on-error"].(bool); !got {
		t.Errorf("verify milestone evidence mirror continue-on-error=%#v, want true", evidenceMirror["continue-on-error"])
	}
	if runText, _ := evidenceMirror["run"].(string); !strings.Contains(runText, "smart-load-orchestra/artifacts/${HEAD_SHA}/milestone-evidence.json") {
		t.Errorf("verify milestone evidence mirror missing expected artifact key")
	}
}

func TestMakefileGolangciLintCacheOverridesAndCGOContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmp := t.TempDir()
	customBin := filepath.Join(tmp, "golangci-lint-2.15.0")
	customArchiveCache := filepath.Join(tmp, "golangci-archives")
	customCache := filepath.Join(tmp, "golangci-cache")
	customTmp := filepath.Join(tmp, "golangci-tmp")
	if err := os.WriteFile(customBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	for _, target := range []string{"verify-lint", "verify-lint-go"} {
		cmd := exec.Command("make", "-n", target)
		cmd.Dir = root
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GOLANGCI_BIN=" + customBin,
			"GOLANGCI_ARCHIVE_CACHE=" + customArchiveCache,
			"GOLANGCI_CACHE=" + customCache,
			"GOLANGCI_TMP=" + customTmp,
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n %s failed: %v\n%s", target, err, out)
		}
		plan := string(out)
		for _, want := range []string{
			"sha256sum -c -",
			customArchiveCache,
			"GOLANGCI_LINT_CACHE=" + customCache,
			"TMPDIR=" + customTmp,
			customBin + " run ./...",
			customBin + " run --build-tags integration ./tests/integration/...",
		} {
			if !strings.Contains(plan, want) {
				t.Errorf("make -n %s missing expected token %q", target, want)
			}
		}
		if strings.Contains(plan, filepath.Join(root, customBin)) || strings.Contains(plan, root+"/"+customBin) {
			t.Errorf("make -n %s must not prepend repo root to absolute GOLANGCI_BIN", target)
		}
	}

	for _, tc := range []struct {
		name    string
		env     []string
		wantCGO string
	}{
		{name: "ci-default", env: []string{"PATH=" + os.Getenv("PATH"), "GITHUB_ACTIONS=true"}, wantCGO: "CGO_ENABLED=0"},
		{name: "race-off", env: []string{"PATH=" + os.Getenv("PATH"), "VERIFY_RACE=0"}, wantCGO: "CGO_ENABLED=0"},
		{name: "race-on", env: []string{"PATH=" + os.Getenv("PATH"), "VERIFY_RACE=1"}, wantCGO: "CGO_ENABLED=1"},
	} {
		covCmd := exec.Command("make", "-n", "coverage-profile")
		covCmd.Dir = root
		covCmd.Env = tc.env
		covOut, err := covCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: make -n coverage-profile failed: %v\n%s", tc.name, err, covOut)
		}
		if !strings.Contains(string(covOut), tc.wantCGO) {
			t.Errorf("%s: coverage-profile missing %s (out=%q)", tc.name, tc.wantCGO, strings.TrimSpace(string(covOut)))
		}
	}
}

func buildTestGolangciArchive(t *testing.T, archivePath, assetName string, binContent []byte) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(archivePath), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	hdr := &tar.Header{
		Name: assetName + "/golangci-lint",
		Mode: 0o755,
		Size: int64(len(binContent)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(binContent); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func TestMakefileGolangciLintWarmCacheChecksumContract(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || (runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64") {
		t.Skip("ensure-golangci-lint targets Linux amd64/arm64")
	}
	root := repoRoot(t)
	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "fakebin")
	if err := os.MkdirAll(fakeBin, 0o755); err != nil {
		t.Fatal(err)
	}
	writeExecutableFile(t, filepath.Join(fakeBin, "curl"), []byte("#!/bin/sh\necho 'curl blocked in test' >&2\nexit 99\n"))

	asset := "golangci-lint-2.15.0-linux-" + runtime.GOARCH
	archiveCache := filepath.Join(tmp, "archives")
	tmpArchive := filepath.Join(tmp, "seed.tar.gz")
	verifiedScript := []byte("#!/bin/sh\necho VERIFIED_BIN_OK\n")
	archiveSHA := buildTestGolangciArchive(t, tmpArchive, asset, verifiedScript)

	cachedArchive := filepath.Join(archiveCache, fmt.Sprintf("%s_%s.tar.gz", asset, archiveSHA))
	if err := os.MkdirAll(archiveCache, 0o755); err != nil {
		t.Fatal(err)
	}
	seedBytes, err := os.ReadFile(tmpArchive)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cachedArchive, seedBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	customBin := filepath.Join(tmp, "bin", "golangci-lint-2.15.0")
	sentinel := filepath.Join(tmp, "tampered-ran")
	tamperedScript := []byte("#!/bin/sh\ntouch " + sentinel + "\nexit 0\n")
	if err := os.MkdirAll(filepath.Dir(customBin), 0o755); err != nil {
		t.Fatal(err)
	}
	writeExecutableFile(t, customBin, tamperedScript)

	shaOverride := fmt.Sprintf("GOLANGCI_SHA_%s=%s", runtime.GOARCH, archiveSHA)
	baseEnv := []string{
		"PATH=" + fakeBin + ":" + os.Getenv("PATH"),
		"GOLANGCI_BIN=" + customBin,
		"GOLANGCI_ARCHIVE_CACHE=" + archiveCache,
		"GOLANGCI_CACHE=" + filepath.Join(tmp, "cache"),
		"GOLANGCI_TMP=" + filepath.Join(tmp, "tmp"),
	}

	// 1. Valid warm archive cache must overwrite a pre-seeded tampered binary without network access.
	warmCmd := exec.Command("make", "ensure-golangci-lint", shaOverride)
	warmCmd.Dir = root
	warmCmd.Env = baseEnv
	if out, err := warmCmd.CombinedOutput(); err != nil {
		t.Fatalf("warm-cache ensure-golangci-lint failed: %v\n%s", err, out)
	}
	gotBin, err := os.ReadFile(customBin)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBin) != string(verifiedScript) {
		t.Fatalf("expected warm cache to replace tampered binary, got %q", string(gotBin))
	}

	// 2. Corrupting the cached archive + pre-seeding a tampered binary must fail closed before invocation.
	if err := os.WriteFile(cachedArchive, []byte("corrupted archive bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeExecutableFile(t, customBin, tamperedScript)

	corruptCmd := exec.Command("make", "verify-lint-go", shaOverride)
	corruptCmd.Dir = root
	corruptCmd.Env = baseEnv
	if out, err := corruptCmd.CombinedOutput(); err == nil {
		t.Fatalf("expected corrupted warm cache to fail closed, but succeeded:\n%s", out)
	}
	if _, err := os.Stat(sentinel); !os.IsNotExist(err) {
		t.Fatalf("tampered GOLANGCI_BIN was executed despite checksum mismatch")
	}
}

func TestVerifyWorkflowGolangciCachePersistenceAndArm64PhaseScoping(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	for _, key := range []string{"native-amd64", "native-arm64", "analysis-arm64"} {
		steps := jobSteps(t, jobs[key])
		scopeRun, _ := findStep(t, steps, "Scope Go caches to shared host cache")["run"].(string)
		for _, want := range []string{
			`echo "GOLANGCI_BIN=$RUNNER_TEMP/bin/golangci-lint-${golangci_ver}"`,
			`echo "GOLANGCI_ARCHIVE_CACHE=$cache_root/golangci-lint/archives"`,
			`echo "GOLANGCI_CACHE=$cache_root/golangci-lint/cache"`,
			`echo "GOLANGCI_TMP=$RUNNER_TEMP/golangci-tmp"`,
		} {
			if !strings.Contains(scopeRun, want) {
				t.Errorf("%s scope-cache missing %q", key, want)
			}
		}

		diskRun, _ := findStep(t, steps, "Keep Go cache inside runner disk budget")["run"].(string)
		if !strings.Contains(diskRun, `"$cache_fs/golangci-lint/cache"`) {
			t.Errorf("%s disk-budget must prune shared golangci-lint cache", key)
		}
	}

	amd64Run, _ := findStep(t, jobSteps(t, jobs["native-amd64"]), "Run non-cluster verification phases")["run"].(string)
	for _, want := range []string{"verify-openapi", "verify-lint", "verify-unit-pbt-cov", "verify-security", "TIMING:"} {
		if !strings.Contains(amd64Run, want) {
			t.Errorf("native-amd64 non-cluster step missing %q", want)
		}
	}

	arm64Run, _ := findStep(t, jobSteps(t, jobs["native-arm64"]), "Run non-cluster verification phases")["run"].(string)
	for _, want := range []string{"verify-unit-pbt-cov", "TIMING:"} {
		if !strings.Contains(arm64Run, want) {
			t.Errorf("native-arm64 non-cluster step missing %q", want)
		}
	}
	if strings.Contains(arm64Run, "verify-openapi") {
		t.Errorf("native-arm64 non-cluster step must not duplicate arch-independent verify-openapi")
	}

	analysisJob, ok := jobs["analysis-arm64"]
	if !ok {
		t.Fatal("verify.yml missing analysis-arm64 job for ARM64 target-specific Go lint and govulncheck")
	}
	const wantArm64Route = `${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04-arm"]' || '["self-hosted","Linux","ARM64","slo-arm64","lanes-arm64"]') }}`
	if got := analysisJob["runs-on"]; got != wantArm64Route {
		t.Errorf("analysis-arm64 runs-on=%#v, want %q", got, wantArm64Route)
	}
	analysisRun, _ := findStep(t, jobSteps(t, analysisJob), "Run ARM64 static analysis phases")["run"].(string)
	for _, want := range []string{"verify-lint-go", "verify-security", "TIMING:"} {
		if !strings.Contains(analysisRun, want) {
			t.Errorf("analysis-arm64 static analysis step missing %q", want)
		}
	}

	verifyJob := jobs["verify"]
	rawNeeds, ok := verifyJob["needs"].([]any)
	if !ok {
		t.Fatalf("verify.needs=%#v, want []any", verifyJob["needs"])
	}
	var needs []string
	for _, raw := range rawNeeds {
		if s, ok := raw.(string); ok {
			needs = append(needs, s)
		}
	}
	if !slices.Contains(needs, "analysis-arm64") {
		t.Errorf("verify.needs=%v must include analysis-arm64", needs)
	}
	requireStep := findStep(t, jobSteps(t, verifyJob), "Require both architectures and both cluster lanes")
	requireEnv, _ := requireStep["env"].(map[string]any)
	if got := requireEnv["ARM64_ANALYSIS_RESULT"]; got != "${{ needs['analysis-arm64'].result }}" {
		t.Errorf("verify gate env ARM64_ANALYSIS_RESULT=%#v, want analysis-arm64 result", got)
	}
	if runText, _ := requireStep["run"].(string); !strings.Contains(runText, `test "$ARM64_ANALYSIS_RESULT" = success`) {
		t.Errorf("verify gate must fail if analysis-arm64 does not succeed")
	}
}
