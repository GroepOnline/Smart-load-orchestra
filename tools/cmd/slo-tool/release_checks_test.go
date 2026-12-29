package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"go.yaml.in/yaml/v3"
)

// writeExecutableFile writes an executable test stub while holding
// syscall.ForkLock.RLock so concurrent t.Parallel() exec.Command forks cannot
// inherit the writable file descriptor and trigger ETXTBSY ("Text file busy")
// when the stub is executed (golang/go#22315).
func writeExecutableFile(t *testing.T, path string, data []byte) {
	t.Helper()
	syscall.ForkLock.RLock()
	err := os.WriteFile(path, data, 0o755)
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
}

func loadWorkflowMap(t *testing.T, relPath string) map[string]any {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(relPath)))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal %s: %v", relPath, err)
	}
	return doc
}

func workflowJobs(t *testing.T, doc map[string]any) map[string]map[string]any {
	t.Helper()
	raw, ok := doc["jobs"].(map[string]any)
	if !ok {
		t.Fatal("workflow missing jobs map")
	}
	out := make(map[string]map[string]any, len(raw))
	for k, v := range raw {
		if m, ok := v.(map[string]any); ok {
			out[k] = m
		}
	}
	return out
}

func jobSteps(t *testing.T, job map[string]any) []map[string]any {
	t.Helper()
	raw, _ := job["steps"].([]any)
	out := make([]map[string]any, 0, len(raw))
	for _, s := range raw {
		if m, ok := s.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func findStep(t *testing.T, steps []map[string]any, name string) map[string]any {
	t.Helper()
	for _, s := range steps {
		if s["name"] == name {
			return s
		}
	}
	t.Fatalf("step %q not found", name)
	return nil
}

func TestTriggerScopeAndVerifyContracts(t *testing.T) {
	t.Parallel()
	wantTypes := []string{"opened", "synchronize", "reopened", "ready_for_review", "converted_to_draft"}
	const draftGuard = "${{ github.event_name != 'pull_request' || github.event.pull_request.draft == false }}"
	const prCancel = "${{ github.event_name == 'pull_request' }}"

	for _, wf := range []string{".github/workflows/hygiene.yml", ".github/workflows/verify.yml"} {
		doc := loadWorkflowMap(t, wf)
		onMap, _ := doc["on"].(map[string]any)
		prMap, _ := onMap["pull_request"].(map[string]any)
		rawTypes, _ := prMap["types"].([]any)
		gotTypes := make([]string, 0, len(rawTypes))
		for _, v := range rawTypes {
			gotTypes = append(gotTypes, v.(string))
		}
		if !slices.Equal(gotTypes, wantTypes) {
			t.Errorf("%s pull_request.types=%v, want %v", wf, gotTypes, wantTypes)
		}
		conc, _ := doc["concurrency"].(map[string]any)
		if conc["cancel-in-progress"] != prCancel {
			t.Errorf("%s cancel-in-progress=%v, want %s", wf, conc["cancel-in-progress"], prCancel)
		}
	}

	hygiene := loadWorkflowMap(t, ".github/workflows/hygiene.yml")
	hJob := workflowJobs(t, hygiene)["hygiene"]
	if _, hasIf := hJob["if"]; hasIf {
		t.Error("hygiene job must not have a job-level if")
	}
	hSteps := jobSteps(t, hJob)
	if hSteps[0]["name"] != "Reject draft pull request" || hSteps[1]["name"] != "Checkout" {
		t.Errorf("unexpected hygiene initial steps: %v, %v", hSteps[0]["name"], hSteps[1]["name"])
	}

	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	vJobs := workflowJobs(t, verify)
	if vJobs["verify-cluster"]["name"] != "verify-cluster" || vJobs["verify-cluster-arm64"]["name"] != "verify-cluster (arm64)" {
		t.Error("verify-cluster job names drifted")
	}
	for _, key := range []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"} {
		if vJobs[key]["if"] != draftGuard {
			t.Errorf("verify job %s if=%v, want %s", key, vJobs[key]["if"], draftGuard)
		}
		steps := jobSteps(t, vJobs[key])
		scopeStep := findStep(t, steps, "Scope Go caches to shared host cache")
		runText, _ := scopeStep["run"].(string)
		if !strings.Contains(runText, `echo "GOTMPDIR=$RUNNER_TEMP"`) || !strings.Contains(runText, `echo "TMPDIR=$RUNNER_TEMP"`) {
			t.Errorf("verify job %s missing TMPDIR/GOTMPDIR exports", key)
		}
		_ = findStep(t, steps, "Release shared host cache lease")
	}
	if vJobs["verify"]["if"] != "${{ !cancelled() }}" {
		t.Errorf("verify aggregator if=%v", vJobs["verify"]["if"])
	}
}

func findStepByUsesPrefix(t *testing.T, steps []map[string]any, prefix string) map[string]any {
	t.Helper()
	for _, s := range steps {
		if uses, _ := s["uses"].(string); strings.HasPrefix(uses, prefix) {
			return s
		}
	}
	t.Fatalf("step with uses prefix %q not found", prefix)
	return nil
}

func TestAMD64ReviewJobsUseDisposableRunners(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	const route = `${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04"]' || '["self-hosted","Linux","X64","slo-cluster"]') }}`
	for _, key := range []string{"native-amd64", "verify-cluster"} {
		if got := jobs[key]["runs-on"]; got != route {
			t.Errorf("%s: PR and merge queue must use hosted x64; push and dispatch must keep slo-cluster, got %v", key, got)
		}
	}
}

func TestARM64ReviewJobsUseDisposableRunners(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	const route = `${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04-arm"]' || '["self-hosted","Linux","ARM64","slo-arm64","lanes-arm64"]') }}`
	for _, key := range []string{"native-arm64", "verify-cluster-arm64"} {
		if got := jobs[key]["runs-on"]; got != route {
			t.Errorf("%s: PR and merge queue must use hosted arm64; push and dispatch must keep the chef-af lanes, got %v", key, got)
		}
	}
}

func TestVerifyAggregateJobTimeoutAndEvidenceStepGating(t *testing.T) {
	t.Parallel()
	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	verifyJob := workflowJobs(t, verify)["verify"]
	if verifyJob["timeout-minutes"] != 15 {
		t.Errorf("verify timeout-minutes=%v, want 15", verifyJob["timeout-minutes"])
	}

	const expectedGate = "github.event_name == 'push' || github.event_name == 'workflow_dispatch'"
	steps := jobSteps(t, verifyJob)
	checkoutStep := findStepByUsesPrefix(t, steps, "actions/checkout@")
	setupGoStep := findStepByUsesPrefix(t, steps, "actions/setup-go@")
	evidenceStep := findStep(t, steps, "Write milestone evidence")
	uploadStep := findStepByUsesPrefix(t, steps, "actions/upload-artifact@")

	for _, tc := range []struct {
		label string
		step  map[string]any
	}{
		{"checkout", checkoutStep},
		{"setup-go", setupGoStep},
		{"write-milestone-evidence", evidenceStep},
		{"upload-artifact", uploadStep},
	} {
		if tc.step["if"] != expectedGate {
			t.Errorf("verify step %s if=%v, want %s", tc.label, tc.step["if"], expectedGate)
		}
	}

	for _, tc := range []struct {
		label string
		step  map[string]any
	}{
		{"setup-go", setupGoStep},
		{"write-milestone-evidence", evidenceStep},
	} {
		env, _ := tc.step["env"].(map[string]any)
		if env["GOTMPDIR"] != "${{ runner.temp }}" || env["TMPDIR"] != "${{ runner.temp }}" {
			t.Errorf("verify step %s env=%v, want GOTMPDIR and TMPDIR set to ${{ runner.temp }}", tc.label, env)
		}
	}
}

func TestVerifyDiskBudgetDefersPruneWhenSiblingLeaseActive(t *testing.T) {
	t.Parallel()
	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	vJobs := workflowJobs(t, verify)
	diskStep := findStep(t, jobSteps(t, vJobs["native-amd64"]), "Keep Go cache inside runner disk budget")
	script, _ := diskStep["run"].(string)

	type diskBudgetResult struct {
		exitCode    int
		output      string
		goCalls     []string
		dockerCalls []string
	}

	readLines := func(path string) []string {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" {
			return nil
		}
		return strings.Split(trimmed, "\n")
	}

	runDiskBudget := func(t *testing.T, withSiblingLease bool, dfScript, dockerScript string) diskBudgetResult {
		t.Helper()
		tmp := t.TempDir()
		cacheDir := filepath.Join(tmp, "cache")
		if err := os.MkdirAll(filepath.Join(cacheDir, "go-build"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(cacheDir, ".active-jobs"), 0o755); err != nil {
			t.Fatal(err)
		}
		ownLease := filepath.Join(cacheDir, ".active-jobs", "1-1-native-amd64.lease")
		if err := os.WriteFile(ownLease, []byte("1"), 0o644); err != nil {
			t.Fatal(err)
		}
		if withSiblingLease {
			siblingLease := filepath.Join(cacheDir, ".active-jobs", "1-1-verify-cluster.lease")
			if err := os.WriteFile(siblingLease, []byte("1"), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		fakeBin := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(fakeBin, 0o755); err != nil {
			t.Fatal(err)
		}
		goLog := filepath.Join(tmp, "go.log")
		dockerLog := filepath.Join(tmp, "docker.log")
		stateFile := filepath.Join(tmp, "avail_mib")
		writeExecutableFile(t, filepath.Join(fakeBin, "df"), []byte(dfScript))
		goStub := "#!/usr/bin/env bash\necho \"$*\" >> \"$GO_LOG\"\n"
		writeExecutableFile(t, filepath.Join(fakeBin, "go"), []byte(goStub))
		if dockerScript != "" {
			writeExecutableFile(t, filepath.Join(fakeBin, "docker"), []byte(dockerScript))
		}

		cmd := exec.Command("bash", "-euo", "pipefail", "-c", script)
		cmd.Env = []string{
			"PATH=" + fakeBin + ":/usr/bin:/bin",
			"SLO_SHARED_CACHE_DIR=" + cacheDir,
			"SLO_CACHE_LEASE_FILE=" + ownLease,
			"GOCACHE=" + filepath.Join(cacheDir, "go-build"),
			"VERIFY_RUNNER_CACHE_BUDGET_MIB=12288",
			"VERIFY_RUNNER_MIN_FREE_MIB=8192",
			"GO_LOG=" + goLog,
			"DOCKER_LOG=" + dockerLog,
			"AVAIL_STATE_FILE=" + stateFile,
		}
		out, err := cmd.CombinedOutput()
		rc := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				rc = ee.ExitCode()
			} else {
				t.Fatalf("exec disk budget script: %v", err)
			}
		}
		return diskBudgetResult{
			exitCode:    rc,
			output:      string(out),
			goCalls:     readLines(goLog),
			dockerCalls: readLines(dockerLog),
		}
	}

	const statefulDF = "#!/usr/bin/env bash\n" +
		"avail=\"$(cat \"$AVAIL_STATE_FILE\" 2>/dev/null || echo 7400)\"\n" +
		"echo 'Filesystem 1M-blocks Used Available Capacity Mounted on'\n" +
		"echo \"/dev/sda1 20000 12600 ${avail} 63% /\"\n"

	t.Run("sibling-lease-defers-go-clean-and-aggressive-docker-prune", func(t *testing.T) {
		t.Parallel()
		const aboveMinDF = "#!/usr/bin/env bash\necho 'Filesystem 1M-blocks Used Available Capacity Mounted on'\necho '/dev/sda1 20000 11000 9000 55% /'\n"
		resWithLease := runDiskBudget(t, true, aboveMinDF, "")
		if resWithLease.exitCode != 0 {
			t.Fatalf("expected exit 0 with sibling lease above min free, got %d:\n%s", resWithLease.exitCode, resWithLease.output)
		}
		if len(resWithLease.goCalls) != 0 {
			t.Fatalf("go clean must not run while a sibling lease is active, got %v", resWithLease.goCalls)
		}

		resNoLease := runDiskBudget(t, false, aboveMinDF, "")
		if resNoLease.exitCode != 0 {
			t.Fatalf("expected exit 0 without sibling lease, got %d:\n%s", resNoLease.exitCode, resNoLease.output)
		}
		if !slices.Contains(resNoLease.goCalls, "clean -cache") {
			t.Fatalf("expected go clean -cache after sibling lease removed, got %v", resNoLease.goCalls)
		}

		// When free space is below MIN_FREE_MIB and a sibling lease is active,
		// only stale (>60m) stopped testcontainers may be pruned — never images/builder/volumes.
		const siblingDocker = "#!/usr/bin/env bash\n" +
			"echo \"$*\" >> \"$DOCKER_LOG\"\n" +
			"if [ \"$1\" = \"info\" ]; then exit 0; fi\n" +
			"if [ \"$*\" = \"container prune -f --filter label=org.testcontainers=true --filter until=60m\" ]; then echo 9100 > \"$AVAIL_STATE_FILE\"; exit 0; fi\n" +
			"exit 0\n"
		resLowWithLease := runDiskBudget(t, true, statefulDF, siblingDocker)
		if resLowWithLease.exitCode != 0 {
			t.Fatalf("expected exit 0 when stale container prune recovers space under sibling lease, got %d:\n%s", resLowWithLease.exitCode, resLowWithLease.output)
		}
		if len(resLowWithLease.goCalls) != 0 {
			t.Fatalf("go clean must not run under sibling lease, got %v", resLowWithLease.goCalls)
		}
		if !slices.Contains(resLowWithLease.dockerCalls, "container prune -f --filter label=org.testcontainers=true --filter until=60m") {
			t.Fatalf("expected stale testcontainers prune under sibling lease, got %v", resLowWithLease.dockerCalls)
		}
		for _, call := range resLowWithLease.dockerCalls {
			if strings.HasPrefix(call, "image prune") || strings.HasPrefix(call, "builder prune") || strings.HasPrefix(call, "volume prune") {
				t.Fatalf("aggressive docker prune %q must not run while sibling lease is active (all calls: %v)", call, resLowWithLease.dockerCalls)
			}
		}
	})

	t.Run("graduated-docker-reclamation-stops-once-space-recovered", func(t *testing.T) {
		t.Parallel()
		const recoverAtStage2Docker = "#!/usr/bin/env bash\n" +
			"echo \"$*\" >> \"$DOCKER_LOG\"\n" +
			"case \"$*\" in\n" +
			"  info) exit 0 ;;\n" +
			"  'container prune -f --filter label=org.testcontainers=true') echo 7600 > \"$AVAIL_STATE_FILE\" ;;\n" +
			"  'builder prune -af') echo 9500 > \"$AVAIL_STATE_FILE\" ;;\n" +
			"esac\n" +
			"exit 0\n"
		res := runDiskBudget(t, false, statefulDF, recoverAtStage2Docker)
		if res.exitCode != 0 {
			t.Fatalf("expected exit 0 after stage 2 Docker reclamation, got %d:\n%s", res.exitCode, res.output)
		}
		wantCalls := []string{"info", "container prune -f --filter label=org.testcontainers=true", "image prune -af", "builder prune -af"}
		if !slices.Equal(res.dockerCalls, wantCalls) {
			t.Fatalf("docker calls=%v, want %v (volume prune should be skipped once recovered)", res.dockerCalls, wantCalls)
		}
		if !slices.Contains(res.goCalls, "clean -cache") || !slices.Contains(res.goCalls, "clean -modcache") {
			t.Fatalf("expected go clean -cache and -modcache before docker prune, got %v", res.goCalls)
		}
	})

	t.Run("unrecoverable-disk-pressure-logs-diagnostics-and-fails", func(t *testing.T) {
		t.Parallel()
		const stuckLowDF = "#!/usr/bin/env bash\necho 'Filesystem 1M-blocks Used Available Capacity Mounted on'\necho '/dev/sda1 20000 12633 7367 64% /'\n"
		const diagDocker = "#!/usr/bin/env bash\n" +
			"echo \"$*\" >> \"$DOCKER_LOG\"\n" +
			"if [ \"$*\" = \"system df\" ]; then echo 'TYPE TOTAL ACTIVE SIZE RECLAIMABLE'; echo 'Images 12 0 4.2GB 4.2GB (100%)'; fi\n" +
			"exit 0\n"
		res := runDiskBudget(t, false, stuckLowDF, diagDocker)
		if res.exitCode == 0 {
			t.Fatalf("expected non-zero exit on unrecoverable disk pressure, got 0:\n%s", res.output)
		}
		wantCalls := []string{"info", "container prune -f --filter label=org.testcontainers=true", "image prune -af", "builder prune -af", "volume prune -f", "system df"}
		if !slices.Equal(res.dockerCalls, wantCalls) {
			t.Fatalf("docker calls=%v, want %v", res.dockerCalls, wantCalls)
		}
		for _, want := range []string{"shared cache disk usage (MiB):", "docker disk usage:", "TYPE TOTAL ACTIVE SIZE RECLAIMABLE", "::error::only 7367 MiB available"} {
			if !strings.Contains(res.output, want) {
				t.Errorf("unrecoverable disk pressure output missing %q:\n%s", want, res.output)
			}
		}
	})

	t.Run("unreachable-docker-daemon-handled-gracefully", func(t *testing.T) {
		t.Parallel()
		const unreachableDocker = "#!/usr/bin/env bash\necho \"$*\" >> \"$DOCKER_LOG\"\nexit 1\n"
		const aboveMinDF = "#!/usr/bin/env bash\necho 'Filesystem 1M-blocks Used Available Capacity Mounted on'\necho '/dev/sda1 20000 11000 9000 55% /'\n"
		resOK := runDiskBudget(t, false, aboveMinDF, unreachableDocker)
		if resOK.exitCode != 0 {
			t.Fatalf("expected exit 0 when space is above min and docker is unreachable, got %d:\n%s", resOK.exitCode, resOK.output)
		}

		resLow := runDiskBudget(t, false, statefulDF, unreachableDocker)
		if resLow.exitCode == 0 {
			t.Fatalf("expected non-zero exit when space remains low and docker is unreachable:\n%s", resLow.output)
		}
		if !slices.Equal(resLow.dockerCalls, []string{"info"}) {
			t.Fatalf("expected only docker info when daemon is unreachable, got %v", resLow.dockerCalls)
		}
		if !strings.Contains(resLow.output, "shared cache disk usage (MiB):") || strings.Contains(resLow.output, "docker disk usage:") {
			t.Fatalf("expected cache du diagnostics without docker system df when daemon unreachable:\n%s", resLow.output)
		}
	})
}

func TestVerifyClusterPostCleanupContract(t *testing.T) {
	t.Parallel()
	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	vJobs := workflowJobs(t, verify)

	// Ensure every shell step in verify.yml passes bash -n.
	for jobID, job := range vJobs {
		for _, step := range jobSteps(t, job) {
			runScript, ok := step["run"].(string)
			if !ok {
				continue
			}
			cmd := exec.Command("bash", "-n")
			cmd.Stdin = strings.NewReader(runScript)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("verify.yml %s/%v bash -n failed: %v\n%s", jobID, step["name"], err, out)
			}
		}
	}

	const wantStepName = "Prune exited testcontainers and dangling Docker state"
	const wantIf = "always() && runner.environment == 'self-hosted'"

	runPostClusterCleanup := func(t *testing.T, script string, withSiblingLease bool) []string {
		t.Helper()
		tmp := t.TempDir()
		cacheDir := filepath.Join(tmp, "cache")
		if err := os.MkdirAll(filepath.Join(cacheDir, ".active-jobs"), 0o755); err != nil {
			t.Fatal(err)
		}
		ownLease := filepath.Join(cacheDir, ".active-jobs", "1-1-verify-cluster.lease")
		if err := os.WriteFile(ownLease, []byte("1"), 0o644); err != nil {
			t.Fatal(err)
		}
		if withSiblingLease {
			siblingLease := filepath.Join(cacheDir, ".active-jobs", "1-1-native-amd64.lease")
			if err := os.WriteFile(siblingLease, []byte("1"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		fakeBin := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(fakeBin, 0o755); err != nil {
			t.Fatal(err)
		}
		dockerLog := filepath.Join(tmp, "docker.log")
		dockerStub := "#!/usr/bin/env bash\necho \"$*\" >> \"$DOCKER_LOG\"\nexit 0\n"
		writeExecutableFile(t, filepath.Join(fakeBin, "docker"), []byte(dockerStub))
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", script)
		cmd.Env = []string{
			"PATH=" + fakeBin + ":/usr/bin:/bin",
			"SLO_SHARED_CACHE_DIR=" + cacheDir,
			"SLO_CACHE_LEASE_FILE=" + ownLease,
			"DOCKER_LOG=" + dockerLog,
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("post-cluster cleanup script failed: %v\n%s", err, out)
		}
		raw, err := os.ReadFile(dockerLog)
		if err != nil {
			t.Fatalf("read docker log: %v", err)
		}
		return strings.Split(strings.TrimSpace(string(raw)), "\n")
	}

	for _, jobID := range []string{"verify-cluster", "verify-cluster-arm64"} {
		steps := jobSteps(t, vJobs[jobID])
		cleanupStep := findStep(t, steps, wantStepName)
		if cleanupStep["if"] != wantIf {
			t.Errorf("%s cleanup step if=%v, want %q", jobID, cleanupStep["if"], wantIf)
		}
		if cont, _ := cleanupStep["continue-on-error"].(bool); !cont {
			t.Errorf("%s cleanup step must set continue-on-error: true", jobID)
		}
		cleanupScript, _ := cleanupStep["run"].(string)
		if strings.TrimSpace(cleanupScript) == "" {
			t.Fatalf("%s cleanup step has empty run script", jobID)
		}

		t.Run(jobID+"/scopes-container-prune-to-testcontainers-with-sibling-lease", func(t *testing.T) {
			t.Parallel()
			got := runPostClusterCleanup(t, cleanupScript, true)
			want := []string{
				"info",
				"container prune -f --filter label=org.testcontainers=true --filter until=60m",
				"builder prune -f --filter until=60m",
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s post-cluster docker calls with sibling lease=%v, want %v", jobID, got, want)
			}
		})

		t.Run(jobID+"/scopes-container-prune-to-testcontainers-without-sibling-lease", func(t *testing.T) {
			t.Parallel()
			got := runPostClusterCleanup(t, cleanupScript, false)
			want := []string{
				"info",
				"container prune -f --filter label=org.testcontainers=true",
				"builder prune -f",
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s post-cluster docker calls without sibling lease=%v, want %v", jobID, got, want)
			}
		})
	}
}

func TestInstallToolingLintersVerifiesCachedArchives(t *testing.T) {
	t.Parallel()
	action := loadWorkflowMap(t, ".github/actions/install-tooling-linters/action.yml")
	runs, _ := action["runs"].(map[string]any)
	steps, _ := runs["steps"].([]any)
	runScript, _ := steps[0].(map[string]any)["run"].(string)
	for _, want := range []string{"fetch_verified_archive", `bin_dir="${RUNNER_TEMP}/bin"`, "trap cleanup EXIT", `rm -f "${staged_file}"`} {
		if !strings.Contains(runScript, want) {
			t.Errorf("install-tooling-linters missing %q", want)
		}
	}
	idx := strings.Index(runScript, "fetch_verified_archive \\")
	if idx < 0 {
		t.Fatal("could not locate fetch_verified_archive invocation")
	}
	helpers := runScript[:idx]

	tmp := t.TempDir()
	runnerTemp := filepath.Join(tmp, "runner-temp")
	_ = os.MkdirAll(runnerTemp, 0o755)
	shared := filepath.Join(tmp, "shared")
	goodPayload := filepath.Join(tmp, "good.tar.gz")
	_ = os.WriteFile(goodPayload, []byte("trusted-archive-bytes"), 0o644)
	sum := sha256.Sum256([]byte("trusted-archive-bytes"))
	goodSHA := hex.EncodeToString(sum[:])

	fakeBin := filepath.Join(tmp, "bin")
	_ = os.MkdirAll(fakeBin, 0o755)
	curlLog := filepath.Join(tmp, "curl.log")
	curlScript := "#!/usr/bin/env bash\nif [ \"$1\" = '--help' ]; then echo '--retry-all-errors'; exit 0; fi\necho \"$*\" >> '" + curlLog + "'\nwhile [ $# -gt 0 ]; do if [ \"$1\" = '-o' ]; then cp '" + goodPayload + "' \"$2\"; exit 0; fi; shift; done\nexit 1\n"
	writeExecutableFile(t, filepath.Join(fakeBin, "curl"), []byte(curlScript))
	writeExecutableFile(t, filepath.Join(fakeBin, "uname"), []byte("#!/usr/bin/env bash\necho x86_64\n"))

	cacheName := "tool_1.0_amd64_" + goodSHA + ".tar.gz"
	cachedPath := filepath.Join(shared, "amd64", "tooling-linters", "archives", cacheName)
	_ = os.MkdirAll(filepath.Dir(cachedPath), 0o755)
	_ = os.WriteFile(cachedPath, []byte("tampered-payload"), 0o644)

	probe := helpers + "\n" +
		`fetch_verified_archive "https://example.invalid/tool.tar.gz" "` + goodSHA + `" "` + cacheName + `" "${tmpdir}/out.tar.gz"` + "\n" +
		`fetch_verified_archive "https://example.invalid/tool.tar.gz" "` + goodSHA + `" "` + cacheName + `" "${tmpdir}/out2.tar.gz"` + "\n"
	cmd := exec.Command("bash", "-euo", "pipefail", "-c", probe)
	cmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"RUNNER_ENVIRONMENT=self-hosted",
		"RUNNER_TEMP=" + runnerTemp,
		"SLO_SHARED_CACHE_DIR=" + shared,
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install-tooling-linters probe failed: %v\n%s", err, out)
	}
	rawCurl, _ := os.ReadFile(curlLog)
	lines := strings.Split(strings.TrimSpace(string(rawCurl)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 curl call (tampered cache rejected, second call hit cache), got %d", len(lines))
	}
	for _, wantFlag := range []string{"--retry 5", "--retry-delay 2", "--connect-timeout 15", "--max-time 120", "--retry-all-errors"} {
		if !strings.Contains(lines[0], wantFlag) {
			t.Fatalf("expected curl download args to contain %q, got: %q", wantFlag, lines[0])
		}
	}
	gotCached, _ := os.ReadFile(cachedPath)
	if string(gotCached) != "trusted-archive-bytes" {
		t.Fatalf("cached archive not replaced with verified bytes: %q", string(gotCached))
	}
}

func TestReleaseWorkflowContract(t *testing.T) {
	t.Parallel()
	wf := loadWorkflowMap(t, ".github/workflows/release.yml")
	if perms, ok := wf["permissions"].(map[string]any); !ok || len(perms) != 0 {
		t.Fatalf("release.yml top-level permissions must be empty, got %#v", wf["permissions"])
	}
	jobs := workflowJobs(t, wf)
	if len(jobs) != 4 {
		t.Fatalf("expected 4 release jobs, got %d", len(jobs))
	}
	for _, jobID := range []string{"validate-and-build", "publish-github-release", "publish-oci-image", "stage-m4-release"} {
		job, ok := jobs[jobID]
		if !ok {
			t.Fatalf("missing release job %s", jobID)
		}
		for _, step := range jobSteps(t, job) {
			uses, _ := step["uses"].(string)
			if uses == "" {
				continue
			}
			parts := strings.SplitN(uses, "@", 2)
			if len(parts) != 2 || len(parts[1]) != 40 {
				t.Errorf("release job %s uses unpinned action %q", jobID, uses)
			}
		}
	}
	onMap, _ := wf["on"].(map[string]any)
	if _, hasReleaseTrigger := onMap["release"]; hasReleaseTrigger {
		t.Error("release.yml must not rely on a release:published trigger from a GITHUB_TOKEN producer")
	}
	ghPub := jobs["publish-github-release"]
	if ghPub["needs"] != "validate-and-build" {
		t.Errorf("publish-github-release needs=%v", ghPub["needs"])
	}
	ociPub := jobs["publish-oci-image"]
	rawOCINeeds, _ := ociPub["needs"].([]any)
	gotOCINeeds := make([]string, 0, len(rawOCINeeds))
	for _, n := range rawOCINeeds {
		if s, ok := n.(string); ok {
			gotOCINeeds = append(gotOCINeeds, s)
		}
	}
	for _, wantNeed := range []string{"validate-and-build", "publish-github-release"} {
		if !slices.Contains(gotOCINeeds, wantNeed) {
			t.Errorf("publish-oci-image needs=%v, missing %q", ociPub["needs"], wantNeed)
		}
	}
	ociPerms, _ := ociPub["permissions"].(map[string]any)
	if ociPerms["contents"] != "write" {
		t.Errorf("publish-oci-image permissions.contents=%v, want \"write\"", ociPerms["contents"])
	}
	ghSteps := jobSteps(t, ghPub)
	var (
		foundChecksums bool
		createIdx      = -1
		attestIdx      = -1
		verifyIdx      = -1
		publishIdx     = -1
	)
	for i, step := range ghSteps {
		name, _ := step["name"].(string)
		run, _ := step["run"].(string)
		if strings.Contains(run, "sha256sum -c SHA256SUMS") {
			foundChecksums = true
		}
		switch name {
		case "Create or complete GitHub release":
			createIdx = i
			if !strings.Contains(run, "--draft") {
				t.Error("Create or complete GitHub release must pass --draft to gh release create")
			}
			if !strings.Contains(run, "repos/$GITHUB_REPOSITORY/releases") {
				t.Error("Create or complete GitHub release must include release-list fallback for draft lookup")
			}
		case "Attest release artifacts":
			attestIdx = i
		case "Verify release artifact attestations":
			verifyIdx = i
			for _, want := range []string{
				"gh attestation verify",
				"--signer-workflow",
				`--source-ref "refs/tags/${TAG}"`,
				`--source-sha "$TARGET"`,
				"linux_amd64.tar.gz",
				"linux_arm64.tar.gz",
				"SHA256SUMS",
			} {
				if !strings.Contains(run, want) {
					t.Errorf("Verify release artifact attestations missing %q", want)
				}
			}
		case "Publish verified GitHub release":
			publishIdx = i
			if !strings.Contains(run, `gh release edit "$TAG" --draft=false`) {
				t.Error(`Publish verified GitHub release must run gh release edit "$TAG" --draft=false`)
			}
		}
	}
	if !foundChecksums {
		t.Error("publish-github-release missing sha256sum -c SHA256SUMS")
	}
	if createIdx < 0 || attestIdx < 0 || verifyIdx < 0 || publishIdx < 0 {
		t.Fatalf("publish-github-release missing required steps: create=%d attest=%d verify=%d publish=%d", createIdx, attestIdx, verifyIdx, publishIdx)
	}
	if createIdx >= attestIdx || attestIdx >= verifyIdx || verifyIdx >= publishIdx {
		t.Errorf("publish-github-release step order must be create < attest < verify < publish, got %d, %d, %d, %d", createIdx, attestIdx, verifyIdx, publishIdx)
	}

	ociSteps := jobSteps(t, ociPub)
	for _, s := range ociSteps {
		if s["id"] == "oci_attest_check" || s["name"] == "Check chef-relay OCI attestation" {
			t.Errorf("publish-oci-image must not have legacy re-attestation check step %v", s["name"])
		}
	}
	ociPublishStep := findStep(t, ociSteps, "Build and push multi-arch chef-relay OCI image")
	ociRun, _ := ociPublishStep["run"].(string)
	ociActive := stripShellComments(ociRun)
	aliasIdx := strings.Index(ociActive, `OCI tag aliases disagree`)
	argsIdx := strings.Index(ociActive, `attest_args=(`)
	sourceSHAIdx := strings.Index(ociActive, `--source-sha "$TARGET"`)
	tagIdx := strings.Index(ociActive, `--tag "$TAG"`)
	legacyIdx := strings.Index(ociActive, `attest_args+=(--allow-legacy-receipt)`)
	checkIdx := strings.Index(ociActive, `slo-tool check-attestations "${attest_args[@]}"`)
	mirrorIdx := strings.Index(ociActive, `docker buildx imagetools create`)
	if aliasIdx < 0 || argsIdx < 0 || sourceSHAIdx < argsIdx || tagIdx < argsIdx ||
		legacyIdx < argsIdx || checkIdx < legacyIdx || mirrorIdx < checkIdx {
		t.Errorf("oci_publish must verify alias agreement and invoke slo-tool check-attestations with --source-sha, --tag, and --allow-legacy-receipt (when legacy retry) before any mirror/latest write (alias=%d args=%d src=%d tag=%d legacy=%d check=%d mirror=%d)",
			aliasIdx, argsIdx, sourceSHAIdx, tagIdx, legacyIdx, checkIdx, mirrorIdx)
	}
	ociAttestStep := findStep(t, ociSteps, "Attest chef-relay OCI image")
	wantOCIIf := "steps.oci_publish.outputs.built == 'true'"
	if ociAttestStep["if"] != wantOCIIf {
		t.Errorf("Attest chef-relay OCI image if=%v, want %q", ociAttestStep["if"], wantOCIIf)
	}
	ociWriteReceiptStep := findStep(t, ociSteps, "Write legacy OCI target-source receipt")
	if run, _ := ociWriteReceiptStep["run"].(string); !strings.Contains(run, `OCI_TARGET_SOURCE_RECEIPT.json`) {
		t.Errorf("Write legacy OCI target-source receipt must write OCI_TARGET_SOURCE_RECEIPT.json")
	}
	ociUploadReceiptStep := findStep(t, ociSteps, "Upload legacy OCI target-source receipt")
	if _, hasUses := ociUploadReceiptStep["uses"]; hasUses {
		t.Errorf("Upload legacy OCI target-source receipt must upload to GitHub Release, not an Actions artifact (uses=%v)", ociUploadReceiptStep["uses"])
	}
	if run, _ := ociUploadReceiptStep["run"].(string); !strings.Contains(run, `gh release upload "$TAG" "${RUNNER_TEMP}/OCI_TARGET_SOURCE_RECEIPT.json" --clobber`) {
		t.Errorf("Upload legacy OCI target-source receipt must run gh release upload --clobber for OCI_TARGET_SOURCE_RECEIPT.json")
	}
	ociVerifyStep := findStep(t, ociSteps, "Verify chef-relay OCI attestation")
	if run, _ := ociVerifyStep["run"].(string); !strings.Contains(run, `gh attestation verify "oci://${IMAGE_NAME}@${IMAGE_DIGEST}"`) || !strings.Contains(run, `--source-sha "$TARGET"`) || !strings.Contains(run, `if [ "$LEGACY_RETRY" = "true" ]; then`) || !strings.Contains(run, `--allow-legacy-receipt`) {
		t.Errorf("Verify chef-relay OCI attestation missing source-bound or built=false legacy retry verification")
	}

	stageM4 := jobs["stage-m4-release"]
	rawNeeds, _ := stageM4["needs"].([]any)
	gotNeeds := make([]string, 0, len(rawNeeds))
	for _, n := range rawNeeds {
		if s, ok := n.(string); ok {
			gotNeeds = append(gotNeeds, s)
		}
	}
	for _, wantNeed := range []string{"validate-and-build", "publish-github-release", "publish-oci-image"} {
		if !slices.Contains(gotNeeds, wantNeed) {
			t.Errorf("stage-m4-release needs=%v, missing %q", gotNeeds, wantNeed)
		}
	}
	if stageM4["if"] != "needs.validate-and-build.outputs.milestone_profile == 'm4'" {
		t.Errorf("stage-m4-release if=%v", stageM4["if"])
	}
	stageSteps := jobSteps(t, stageM4)
	for _, s := range stageSteps {
		uses, _ := s["uses"].(string)
		with, _ := s["with"].(map[string]any)
		if s["name"] == "Download legacy OCI target-source receipt" ||
			(strings.Contains(uses, "actions/download-artifact") && with["name"] == "oci-target-source-receipt") {
			t.Errorf("stage-m4-release must not download ephemeral oci-target-source-receipt Actions artifact")
		}
	}
	stageStep := findStep(t, stageSteps, "Verify published M4 release and emit staging handoff")
	stageEnv, _ := stageStep["env"].(map[string]any)
	if stageEnv["TAG"] != "${{ needs.validate-and-build.outputs.tag }}" ||
		stageEnv["RUN_ID"] != "${{ github.run_id }}" ||
		stageEnv["RUN_ATTEMPT"] != "${{ github.run_attempt }}" {
		t.Errorf("stage-m4-release must consume validated tag and run/attempt from upstream outputs, got env=%v", stageEnv)
	}
	if run, _ := stageStep["run"].(string); !strings.Contains(run, `slo-tool write-m4-staging-handoff`) || !strings.Contains(run, `--source-sha "$TARGET"`) || !strings.Contains(run, `--expected-oci-digest "$OCI_DIGEST"`) || !strings.Contains(run, `handoff_only_not_applied; production_admission=false`) || strings.Contains(run, `legacy-receipts/oci-target-source-receipt.json`) {
		t.Errorf("stage-m4-release must invoke slo-tool write-m4-staging-handoff with digest agreement, explicit handoff semantics, and persisted release receipts")
	}
}

func TestWriteM4StagingHandoffCLIValidation(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	rc := run([]string{"write-m4-staging-handoff", "--help"}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("write-m4-staging-handoff --help rc=%d, want 0 (stderr=%s)", rc, stderr.String())
	}
	stderr.Reset()
	rc = run([]string{
		"write-m4-staging-handoff",
		"--repo", "GroepOnline/Smart-load-orchestra",
		"--tag", "v0.20.0-m4",
		"--version", "0.20.0-m4+build1",
		"--owner", "groeponline",
		"--source-sha", "invalid-sha",
		"--oci-image", "ghcr.io/groeponline/chef-relay",
		"--expected-oci-digest", "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		"--handoff-run-id", "123",
		"--handoff-run-attempt", "1",
		"--output", filepath.Join(t.TempDir(), "handoff.json"),
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 2 || !strings.Contains(stderr.String(), "invalid expected source SHA") {
		t.Fatalf("expected rc=2 for invalid source SHA, got rc=%d stderr=%s", rc, stderr.String())
	}
}

func TestVerifyWorkflowDecouplesRaceFromNormalCI(t *testing.T) {
	t.Parallel()
	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	topEnv, _ := verify["env"].(map[string]any)
	if topEnv["VERIFY_RACE"] != "0" {
		t.Errorf("verify.yml top-level env.VERIFY_RACE=%v, want \"0\"", topEnv["VERIFY_RACE"])
	}
	vJobs := workflowJobs(t, verify)
	for _, key := range []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"} {
		jobEnv, _ := vJobs[key]["env"].(map[string]any)
		if jobEnv["VERIFY_RACE"] != "0" {
			t.Errorf("verify.yml job %s env.VERIFY_RACE=%v, want \"0\"", key, jobEnv["VERIFY_RACE"])
		}
	}
	for jobID, job := range vJobs {
		for _, step := range jobSteps(t, job) {
			run, _ := step["run"].(string)
			if strings.Contains(run, "-race") || strings.Contains(strings.ToLower(run), "arena") {
				t.Errorf("verify.yml job %s step %v must not invoke -race or arena", jobID, step["name"])
			}
		}
	}

	nightly := loadWorkflowMap(t, ".github/workflows/flaky-nightly.yml")
	onMap, _ := nightly["on"].(map[string]any)
	if _, hasSched := onMap["schedule"]; !hasSched {
		t.Error("flaky-nightly.yml must retain schedule trigger")
	}
	if _, hasDispatch := onMap["workflow_dispatch"]; !hasDispatch {
		t.Error("flaky-nightly.yml must retain workflow_dispatch trigger")
	}
	sweep := findStep(t, jobSteps(t, workflowJobs(t, nightly)["flaky"]), "Flaky detection sweep (5 runs, shuffled)")
	if run, _ := sweep["run"].(string); !strings.Contains(run, "-race") {
		t.Errorf("flaky-nightly.yml sweep must retain -race, got %q", run)
	}
}

func TestMakefileCoverageProfileRaceFlag(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cases := []struct {
		name     string
		env      []string
		wantRace bool
	}{
		{name: "local-default", env: []string{"PATH=" + os.Getenv("PATH")}, wantRace: true},
		{name: "github-actions", env: []string{"PATH=" + os.Getenv("PATH"), "GITHUB_ACTIONS=true"}, wantRace: false},
		{name: "explicit-off", env: []string{"PATH=" + os.Getenv("PATH"), "VERIFY_RACE=0"}, wantRace: false},
		{name: "ci-explicit-on", env: []string{"PATH=" + os.Getenv("PATH"), "GITHUB_ACTIONS=true", "VERIFY_RACE=1"}, wantRace: true},
	}
	for _, tc := range cases {
		cmd := exec.Command("make", "-n", "coverage-profile")
		cmd.Dir = root
		cmd.Env = tc.env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: make -n coverage-profile failed: %v\n%s", tc.name, err, out)
		}
		gotRace := strings.Contains(string(out), " -race")
		if gotRace != tc.wantRace {
			t.Errorf("%s: gotRace=%v, want %v (out=%q)", tc.name, gotRace, tc.wantRace, strings.TrimSpace(string(out)))
		}
	}
}

func TestVerifyClusterProfileRaceFlag(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(fakeBin, 0o755); err != nil {
		t.Fatal(err)
	}
	goStub := "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"list\" ]; then echo 'example.com/pkg'; exit 0; fi\necho \"$*\" >> \"$GO_CALLS_LOG\"\n"
	writeExecutableFile(t, filepath.Join(fakeBin, "go"), []byte(goStub))
	prebuiltDir := filepath.Join(tmp, "prebuilt")
	if err := os.MkdirAll(prebuiltDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		extraEnv []string
		wantRace bool
	}{
		{name: "local-default", wantRace: true},
		{name: "github-actions", extraEnv: []string{"GITHUB_ACTIONS=true"}, wantRace: false},
		{name: "explicit-off", extraEnv: []string{"VERIFY_RACE=0"}, wantRace: false},
		{name: "ci-explicit-on", extraEnv: []string{"GITHUB_ACTIONS=true", "VERIFY_RACE=1"}, wantRace: true},
	}
	for _, tc := range cases {
		logFile := filepath.Join(tmp, tc.name+".log")
		cmd := exec.Command("bash", filepath.Join(root, "tools/verify-cluster-profile.sh"), "m0")
		cmd.Dir = root
		cmd.Env = append([]string{
			"PATH=" + fakeBin + ":/usr/bin:/bin",
			"SLO_INTEGRATION_BIN_DIR=" + prebuiltDir,
			"GO_CALLS_LOG=" + logFile,
		}, tc.extraEnv...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: verify-cluster-profile.sh failed: %v\n%s", tc.name, err, out)
		}
		raw, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatalf("%s: read log: %v", tc.name, err)
		}
		gotRace := strings.Contains(string(raw), " -race ")
		if gotRace != tc.wantRace {
			t.Errorf("%s: gotRace=%v, want %v (calls=%q)", tc.name, gotRace, tc.wantRace, strings.TrimSpace(string(raw)))
		}
	}
}

func TestVerifyBothArchesEnforceCoverageAndClusterUploadsFailureLogs(t *testing.T) {
	t.Parallel()
	vJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	for _, jobID := range []string{"native-amd64", "native-arm64"} {
		step := findStep(t, jobSteps(t, vJobs[jobID]), "Run non-cluster verification phases")
		if run, _ := step["run"].(string); !strings.Contains(run, "verify-unit-pbt-cov") {
			t.Errorf("%s must enforce verify-unit-pbt-cov, got %q", jobID, run)
		}
	}

	for _, jobID := range []string{"verify-cluster", "verify-cluster-arm64"} {
		steps := jobSteps(t, vJobs[jobID])
		clusterStep := findStep(t, steps, "Run cumulative cluster integration (testcontainers)")
		env, _ := clusterStep["env"].(map[string]any)
		if env["VERIFY_CLUSTER_LOG_DIR"] == "" || env["VERIFY_CLUSTER_LOG_DIR"] == nil {
			t.Errorf("%s: cluster step must set VERIFY_CLUSTER_LOG_DIR", jobID)
		}
		uploadStep := findStep(t, steps, "Upload cluster failure logs")
		if uploadStep["if"] != "failure()" {
			t.Errorf("%s: upload cluster failure logs if=%v, want failure()", jobID, uploadStep["if"])
		}
	}
}

func TestVerifyClusterProfileCleansTempLogDirOnExit(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(fakeBin, 0o755); err != nil {
		t.Fatal(err)
	}
	goStub := `#!/usr/bin/env bash
if [ "${1:-}" = "list" ]; then
  echo 'github.com/GroepOnline/Smart-load-orchestra/tests/integration/control'
  exit 0
fi
echo "PASS"
exit 0
`
	if err := os.WriteFile(filepath.Join(fakeBin, "go"), []byte(goStub), 0o755); err != nil {
		t.Fatal(err)
	}
	prebuiltDir := filepath.Join(tmp, "prebuilt")
	if err := os.MkdirAll(prebuiltDir, 0o755); err != nil {
		t.Fatal(err)
	}
	isolatedTmp := filepath.Join(tmp, "tmpdir")
	if err := os.MkdirAll(isolatedTmp, 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", filepath.Join(root, "tools/verify-cluster-profile.sh"), "m0")
	cmd.Dir = root
	cmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"SLO_INTEGRATION_BIN_DIR=" + prebuiltDir,
		"TMPDIR=" + isolatedTmp,
		"VERIFY_RACE=0",
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("verify-cluster-profile.sh failed: %v\n%s", err, out)
	}
	leftovers, err := filepath.Glob(filepath.Join(isolatedTmp, "slo-cluster-logs.*"))
	if err != nil {
		t.Fatalf("glob temp log dirs: %v", err)
	}
	if len(leftovers) != 0 {
		t.Errorf("expected EXIT trap to remove temp log dir, found leftovers: %v", leftovers)
	}
}

func TestVerifyClusterProfileFailureSummaryAndLogArtifact(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(fakeBin, 0o755); err != nil {
		t.Fatal(err)
	}
	goStub := `#!/usr/bin/env bash
if [ "${1:-}" = "list" ]; then
  echo 'github.com/GroepOnline/Smart-load-orchestra/tests/integration/control'
  exit 0
fi
echo "=== RUN   TestExampleFailure"
echo "    example_test.go:42: expected 200, got 503"
echo "--- FAIL: TestExampleFailure (0.12s)"
echo "FAIL	github.com/GroepOnline/Smart-load-orchestra/tests/integration/control	0.15s"
exit 1
`
	if err := os.WriteFile(filepath.Join(fakeBin, "go"), []byte(goStub), 0o755); err != nil {
		t.Fatal(err)
	}
	prebuiltDir := filepath.Join(tmp, "prebuilt")
	if err := os.MkdirAll(prebuiltDir, 0o755); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(tmp, "cluster-logs")
	cmd := exec.Command("bash", filepath.Join(root, "tools/verify-cluster-profile.sh"), "m0")
	cmd.Dir = root
	cmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"SLO_INTEGRATION_BIN_DIR=" + prebuiltDir,
		"VERIFY_CLUSTER_LOG_DIR=" + logDir,
		"VERIFY_RACE=0",
	}
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit from failing cluster package, got nil\n%s", out)
	}
	output := string(out)
	for _, want := range []string{
		"=== verify-cluster failure summary:",
		"--- FAIL: TestExampleFailure",
		"example_test.go:42: expected 200, got 503",
		"Full cluster log saved to:",
	} {
		if !strings.Contains(output, want) {
			t.Errorf("failure output missing %q\n%s", want, output)
		}
	}
	savedLog := filepath.Join(logDir, "tests_integration_control.log")
	raw, err := os.ReadFile(savedLog)
	if err != nil {
		t.Fatalf("expected saved cluster log at %s: %v", savedLog, err)
	}
	if !strings.Contains(string(raw), "example_test.go:42: expected 200, got 503") {
		t.Errorf("saved cluster log missing failure line: %s", raw)
	}
}

func runsOnHardPinsEphemeral(runsOn any) bool {
	hasUnconditionalEphemeral := func(s string) bool {
		if !strings.Contains(s, "chefgroep-ci-ephemeral") {
			return false
		}
		return !strings.Contains(s, "||") && !strings.Contains(s, "fromJSON(")
	}
	switch v := runsOn.(type) {
	case string:
		return hasUnconditionalEphemeral(v)
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && hasUnconditionalEphemeral(s) {
				return true
			}
		}
	case map[string]any:
		if group, ok := v["group"].(string); ok && hasUnconditionalEphemeral(group) {
			return true
		}
		return runsOnHardPinsEphemeral(v["labels"])
	}
	return false
}

func TestWorkflowsDoNotHardPinEphemeralRunner(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	matches, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	if err != nil {
		t.Fatalf("glob workflows: %v", err)
	}
	if len(matches) == 0 {
		t.Fatal("expected at least one workflow under .github/workflows/*.yml")
	}
	for _, absPath := range matches {
		relPath, err := filepath.Rel(root, absPath)
		if err != nil {
			t.Fatalf("rel path %s: %v", absPath, err)
		}
		relSlash := filepath.ToSlash(relPath)
		doc := loadWorkflowMap(t, relSlash)
		for jobID, job := range workflowJobs(t, doc) {
			if runsOnHardPinsEphemeral(job["runs-on"]) {
				t.Errorf("%s job %q hard-pins chefgroep-ci-ephemeral without an approved fallback: %#v", relSlash, jobID, job["runs-on"])
			}
		}
	}

	statelessJobs := map[string][]string{
		".github/workflows/verify.yml":             {"upload-coverage-go", "verify"},
		".github/workflows/hygiene.yml":            {"hygiene"},
		".github/workflows/auto-tag.yml":           {"auto-tag"},
		".github/workflows/release.yml":            {"validate-and-build", "publish-github-release", "stage-m4-release"},
		".github/workflows/flaky-nightly.yml":      {"flaky", "deps-tidy"},
		".github/workflows/sync-linear-notion.yml": {"sync"},
		".github/workflows/error-to-insight.yml":   {"classify", "triage"},
	}
	for relPath, wantJobs := range statelessJobs {
		jobs := workflowJobs(t, loadWorkflowMap(t, relPath))
		for _, jobID := range wantJobs {
			job, ok := jobs[jobID]
			if !ok {
				t.Errorf("%s missing expected stateless job %q", relPath, jobID)
				continue
			}
			if got := job["runs-on"]; got != "ubuntu-24.04" {
				t.Errorf("%s job %q runs-on=%#v, want \"ubuntu-24.04\"", relPath, jobID, got)
			}
		}
	}
}

func TestMilestoneEvidenceAPIFallbackContractsAndEndToEnd(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	// 1. verify.yml lowers milestone-evidence retention-days to 14.
	verify := loadWorkflowMap(t, ".github/workflows/verify.yml")
	verifyJob := workflowJobs(t, verify)["verify"]
	uploadStep := findStepByUsesPrefix(t, jobSteps(t, verifyJob), "actions/upload-artifact@")
	uploadWith, _ := uploadStep["with"].(map[string]any)
	if uploadWith["name"] != "milestone-evidence" || uploadWith["retention-days"] != 14 {
		t.Errorf("verify.yml milestone-evidence upload with=%#v, want name=milestone-evidence and retention-days=14", uploadWith)
	}

	// 2. auto-tag.yml and release.yml invoke --api-fallback only after artifact download exhaustion.
	autoDoc := loadWorkflowMap(t, ".github/workflows/auto-tag.yml")
	autoComputeStep := findStep(t, jobSteps(t, workflowJobs(t, autoDoc)["auto-tag"]), "Validate verified main commit and compute next SemVer")
	autoScript, _ := autoComputeStep["run"].(string)

	releaseDoc := loadWorkflowMap(t, ".github/workflows/release.yml")
	releaseValidateStep := findStep(t, jobSteps(t, workflowJobs(t, releaseDoc)["validate-and-build"]), "Validate immutable tag target")
	releaseScript, _ := releaseValidateStep["run"].(string)

	for _, tc := range []struct {
		name   string
		script string
	}{
		{"auto-tag.yml", autoScript},
		{"release.yml", releaseScript},
	} {
		downloadIdx := strings.Index(tc.script, `gh run download "$run_id" --name milestone-evidence`)
		fallbackIdx := strings.Index(tc.script, `--api-fallback`)
		if downloadIdx < 0 || fallbackIdx < 0 || fallbackIdx <= downloadIdx {
			t.Errorf("%s must attempt artifact download before --api-fallback (download=%d, fallback=%d)", tc.name, downloadIdx, fallbackIdx)
		}
		for _, want := range []string{
			`git archive "$target" | tar -x -C "$target_tree"`,
			`make -C "$target_tree"`,
			`actions/runs/$run_id/jobs?per_page=100`,
			`--workflow-runs "$runs_file"`,
			`--run-jobs "$jobs_file"`,
			`--commit-profile "$target_profile"`,
			`actions/runs/$run_id/artifacts?name=milestone-evidence&per_page=100`,
			`done < "$fallback_ids"`,
		} {
			if !strings.Contains(tc.script, want) {
				t.Errorf("%s missing %q", tc.name, want)
			}
		}
	}

	// 3. End-to-end dry-run of auto-tag.yml compute step and release.yml validate step + release-notes.sh
	// against a green main commit whose push verify.yml run lacks a downloadable milestone-evidence artifact.
	sloToolBin := buildSloToolBinary(t)
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "GNUmakefile"), []byte("VERIFY_PROFILE ?= m4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "GNUmakefile")
	runGit("commit", "-m", "chore: initial baseline")
	runGit("tag", "-a", "v0.20.0-m4", "-m", "baseline")

	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("change\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "fix: allow milestone evidence API fallback")
	targetSHA := runGit("rev-parse", "HEAD")
	runGit("update-ref", "refs/remotes/origin/main", targetSHA)
	runGit("tag", "-a", "v0.20.1-m4", "-m", "release tag", targetSHA)
	// Remove the tag temporarily for auto-tag compute dry-run so it computes v0.20.1-m4 as next_tag.
	runGit("tag", "-d", "v0.20.1-m4")

	fakeBin := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(fakeBin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sloToolBin, filepath.Join(fakeBin, "slo-tool")); err != nil {
		t.Fatal(err)
	}

	ghStub := `#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = "run" ] && [ "${2:-}" = "download" ]; then
  out_dir="${@: -1}"
  case "${TEST_ARTIFACT_STATE:-missing}" in
    invalid)
      printf '{"schema_version":999}\n' > "$out_dir/milestone-evidence.json"
      exit 0
      ;;
    invalid-profile)
      printf '{"schema_version":1,"profile":"m3","sha":"%s","run_id":8001,"run_attempt":1,"workflow_url":"https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/8001","required_checks":["verify (amd64)","verify (arm64)","verify-cluster","verify-cluster (arm64)","verify"]}\n' "$TEST_TARGET_SHA" > "$out_dir/milestone-evidence.json"
      exit 0
      ;;
    missing-member)
      exit 0
      ;;
  esac
  echo "no artifact milestone-evidence found" >&2
  exit 1
fi
if [ "${1:-}" = "api" ]; then
  endpoint=""
  for arg in "$@"; do
    case "$arg" in
      repos/*) endpoint="$arg" ;;
    esac
  done
  case "$endpoint" in
    */commits/*/check-runs*)
      printf '%s\n' \
        '{"id":1,"name":"verify (amd64)","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}' \
        '{"id":2,"name":"verify (arm64)","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}' \
        '{"id":3,"name":"verify-cluster","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}' \
        '{"id":4,"name":"verify-cluster (arm64)","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}' \
        '{"id":5,"name":"verify","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}' \
        '{"id":6,"name":"Structural hygiene","head_sha":"'"$TEST_TARGET_SHA"'","status":"completed","conclusion":"success","app":{"slug":"github-actions"}}'
      exit 0
      ;;
    */actions/workflows/verify.yml/runs*)
      # Include a newer workflow_dispatch run (id 8002) and an older push run (id 8001).
      # API fallback must skip 8002 and accept 8001.
      printf '%s\n' \
        '{"id":8002,"path":".github/workflows/verify.yml","created_at":"2026-12-28T02:00:00Z","head_sha":"'"$TEST_TARGET_SHA"'","event":"workflow_dispatch","status":"completed","conclusion":"success"}' \
        '{"id":8001,"path":".github/workflows/verify.yml","created_at":"2026-12-28T01:00:00Z","head_sha":"'"$TEST_TARGET_SHA"'","event":"push","status":"completed","conclusion":"success"}'
      exit 0
      ;;
    */actions/runs/*/artifacts*)
      case "${TEST_ARTIFACT_STATE:-missing}" in
        listed-unavailable) printf '%s\n' 9001 ;;
        list-error) exit 1 ;;
      esac
      exit 0
      ;;
    */actions/runs/8002/jobs*)
      printf '%s\n' \
        '{"id":21,"run_id":8002,"name":"verify (amd64)","status":"completed","conclusion":"success"}' \
        '{"id":22,"run_id":8002,"name":"verify (arm64)","status":"completed","conclusion":"success"}' \
        '{"id":23,"run_id":8002,"name":"verify-cluster","status":"completed","conclusion":"success"}' \
        '{"id":24,"run_id":8002,"name":"verify-cluster (arm64)","status":"completed","conclusion":"success"}' \
        '{"id":25,"run_id":8002,"name":"verify","status":"completed","conclusion":"success"}'
      exit 0
      ;;
    */actions/runs/8001/jobs*)
      printf '%s\n' \
        '{"id":11,"run_id":8001,"name":"verify (amd64)","status":"completed","conclusion":"success"}' \
        '{"id":12,"run_id":8001,"name":"verify (arm64)","status":"completed","conclusion":"success"}' \
        '{"id":13,"run_id":8001,"name":"verify-cluster","status":"completed","conclusion":"success"}' \
        '{"id":14,"run_id":8001,"name":"verify-cluster (arm64)","status":"completed","conclusion":"success"}' \
        '{"id":15,"run_id":8001,"name":"verify","status":"completed","conclusion":"success"}'
      exit 0
      ;;
  esac
fi
echo "unexpected gh invocation: $*" >&2
exit 1
`
	writeExecutableFile(t, filepath.Join(fakeBin, "gh"), []byte(ghStub))

	// Run auto-tag.yml compute step (dry run).
	autoOutput := filepath.Join(tmp, "auto-tag.output")
	if err := os.WriteFile(autoOutput, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	autoCmd := exec.Command("bash", "-euo", "pipefail", "-c", autoScript)
	autoCmd.Dir = repoDir
	autoCmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"GH_TOKEN=test-token",
		"GITHUB_ACTOR=tester",
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_REPOSITORY_OWNER=GroepOnline",
		"GITHUB_SERVER_URL=https://github.com",
		"GITHUB_OUTPUT=" + autoOutput,
		"INPUT_TARGET_SHA=" + targetSHA,
		"WORKFLOW_RUN_SHA=",
		"TEST_TARGET_SHA=" + targetSHA,
	}
	if out, err := autoCmd.CombinedOutput(); err != nil {
		t.Fatalf("auto-tag compute fallback dry-run failed: %v\n%s", err, out)
	}
	autoOutBytes, err := os.ReadFile(autoOutput)
	if err != nil {
		t.Fatal(err)
	}
	autoOutText := string(autoOutBytes)
	for _, want := range []string{
		"next_tag=v0.20.1-m4",
		"milestone_profile=m4",
		"milestone_run_id=8001",
	} {
		if !strings.Contains(autoOutText, want) {
			t.Errorf("auto-tag output missing %q:\n%s", want, autoOutText)
		}
	}

	for _, state := range []string{"expired", "invalid", "invalid-profile", "missing-member", "listed-unavailable", "list-error"} {
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", autoScript)
		cmd.Dir = repoDir
		cmd.Env = append(append([]string(nil), autoCmd.Env...), "TEST_ARTIFACT_STATE="+state)
		out, err := cmd.CombinedOutput()
		if state == "expired" {
			if err != nil || !strings.Contains(string(out), "validated via GitHub API fallback") {
				t.Errorf("auto-tag rejected expired artifact: %v\n%s", err, out)
			}
		} else if err == nil || !strings.Contains(string(out), "no valid m4 milestone-evidence artifact or API fallback push run found") {
			t.Errorf("auto-tag did not fail closed for artifact state %s: %v\n%s", state, err, out)
		}
	}

	// Re-create the immutable tag and run release.yml validate step + tools/release-notes.sh.
	runGit("tag", "-a", "v0.20.1-m4", "-m", "release tag", targetSHA)
	relOutput := filepath.Join(tmp, "release.output")
	relEnv := filepath.Join(tmp, "release.env")
	if err := os.WriteFile(relOutput, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(relEnv, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	relCmd := exec.Command("bash", "-euo", "pipefail", "-c", releaseScript)
	relCmd.Dir = repoDir
	relCmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"GH_TOKEN=test-token",
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_SERVER_URL=https://github.com",
		"GITHUB_REF_NAME=v0.20.1-m4",
		"GITHUB_OUTPUT=" + relOutput,
		"GITHUB_ENV=" + relEnv,
		"INPUT_TAG=v0.20.1-m4",
		"INPUT_LEGACY_RETRY=false",
		"EVENT_NAME=workflow_dispatch",
		"WORKFLOW_REF=refs/tags/v0.20.1-m4",
		"WORKFLOW_SHA=" + targetSHA,
		"TEST_TARGET_SHA=" + targetSHA,
	}
	if out, err := relCmd.CombinedOutput(); err != nil {
		t.Fatalf("release validate fallback failed: %v\n%s", err, out)
	}
	relEnvBytes, err := os.ReadFile(relEnv)
	if err != nil {
		t.Fatal(err)
	}
	relEnvText := string(relEnvBytes)
	wantRunURL := "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/8001"
	for _, want := range []string{
		"milestone_profile=m4",
		"milestone_run_id=8001",
		"milestone_run_url=" + wantRunURL,
	} {
		if !strings.Contains(relEnvText, want) {
			t.Errorf("release GITHUB_ENV missing %q:\n%s", want, relEnvText)
		}
	}

	// Render release notes using the exported environment variables.
	distDir := filepath.Join(tmp, "dist")
	if err := os.MkdirAll(distDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(distDir, "SHA256SUMS"), []byte("abc123  chef-orchestrator_0.20.1-m4_linux_amd64.tar.gz\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	notesPath := filepath.Join(tmp, "release-notes.md")
	notesCmd := exec.Command("bash", filepath.Join(root, "tools/release-notes.sh"), "0.20.1-m4", distDir, notesPath)
	notesCmd.Dir = repoDir
	notesCmd.Env = []string{
		"PATH=/usr/bin:/bin",
		"milestone_profile=m4",
		"milestone_run_url=" + wantRunURL,
	}
	if out, err := notesCmd.CombinedOutput(); err != nil {
		t.Fatalf("release-notes.sh failed: %v\n%s", err, out)
	}
	notesBytes, err := os.ReadFile(notesPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(notesBytes), wantRunURL) || !strings.Contains(string(notesBytes), "`m4`") {
		t.Errorf("release-notes.md missing expected profile/run URL:\n%s", string(notesBytes))
	}

	// 4. Verify expired artifact falls back while invalid/missing-member/listed-unavailable/list-error fail closed.
	for _, state := range []string{"expired", "invalid", "invalid-profile", "missing-member", "listed-unavailable", "list-error"} {
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", releaseScript)
		cmd.Dir = repoDir
		cmd.Env = append(append([]string(nil), relCmd.Env...), "TEST_ARTIFACT_STATE="+state)
		out, err := cmd.CombinedOutput()
		if state == "expired" {
			if err != nil || !strings.Contains(string(out), "validated via GitHub API fallback") {
				t.Errorf("release rejected expired artifact: %v\n%s", err, out)
			}
		} else if err == nil || !strings.Contains(string(out), "no valid milestone evidence found") {
			t.Errorf("release did not fail closed for artifact state %s: %v\n%s", state, err, out)
		}
	}

	// 5. Verify relative GNUmakefile includes resolve against the target commit tree,
	// not the workflow checkout working directory (both fail-closed m3-target/m4-checkout
	// and passing m4-target/m3-checkout).
	runGit("checkout", "main")
	mkDir := filepath.Join(repoDir, "mk")
	if err := os.MkdirAll(mkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "GNUmakefile"), []byte("include mk/profile.mk\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mkDir, "profile.mk"), []byte("VERIFY_PROFILE ?= m3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "GNUmakefile", "mk/profile.mk")
	runGit("commit", "-m", "fix: commit with m3 profile via relative include")
	m3TargetSHA := runGit("rev-parse", "HEAD")
	runGit("tag", "-a", "v0.20.2-m4", "-m", "m4 tag on m3 commit", m3TargetSHA)

	if err := os.WriteFile(filepath.Join(mkDir, "profile.mk"), []byte("VERIFY_PROFILE ?= m4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "mk/profile.mk")
	runGit("commit", "-m", "fix: bump main checkout profile to m4")
	m4TargetSHA := runGit("rev-parse", "HEAD")
	runGit("tag", "-a", "v0.20.3-m4", "-m", "m4 tag on m4 commit", m4TargetSHA)

	if err := os.WriteFile(filepath.Join(mkDir, "profile.mk"), []byte("VERIFY_PROFILE ?= m3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "mk/profile.mk")
	runGit("commit", "-m", "chore: checkout has m3 while older tag has m4")
	m3HeadSHA := runGit("rev-parse", "HEAD")
	runGit("update-ref", "refs/remotes/origin/main", m3HeadSHA)

	// 5a. release.yml against v0.20.3-m4 (m4 in tag tree) while checkout is at m3HeadSHA (m3):
	// must resolve mk/profile.mk from v0.20.3-m4's tree and succeed.
	relIncludePassCmd := exec.Command("bash", "-euo", "pipefail", "-c", releaseScript)
	relIncludePassCmd.Dir = repoDir
	relIncludePassCmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"GH_TOKEN=test-token",
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_SERVER_URL=https://github.com",
		"GITHUB_REF_NAME=v0.20.3-m4",
		"GITHUB_OUTPUT=" + relOutput,
		"GITHUB_ENV=" + relEnv,
		"INPUT_TAG=v0.20.3-m4",
		"INPUT_LEGACY_RETRY=false",
		"EVENT_NAME=workflow_dispatch",
		"WORKFLOW_REF=refs/tags/v0.20.3-m4",
		"WORKFLOW_SHA=" + m4TargetSHA,
		"TEST_TARGET_SHA=" + m4TargetSHA,
	}
	if out, err := relIncludePassCmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "validated via GitHub API fallback") {
		t.Fatalf("release failed to resolve relative GNUmakefile include from target tag tree: %v\n%s", err, out)
	}

	// 5b. Switch checkout to m4TargetSHA (mk/profile.mk = m4) and validate v0.20.2-m4 / m3TargetSHA (mk/profile.mk = m3):
	// both release.yml and auto-tag.yml must resolve m3 from the target tree and fail closed.
	runGit("checkout", m4TargetSHA)
	relIncludeFailCmd := exec.Command("bash", "-euo", "pipefail", "-c", releaseScript)
	relIncludeFailCmd.Dir = repoDir
	relIncludeFailCmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"GH_TOKEN=test-token",
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_SERVER_URL=https://github.com",
		"GITHUB_REF_NAME=v0.20.2-m4",
		"GITHUB_OUTPUT=" + relOutput,
		"GITHUB_ENV=" + relEnv,
		"INPUT_TAG=v0.20.2-m4",
		"INPUT_LEGACY_RETRY=false",
		"EVENT_NAME=workflow_dispatch",
		"WORKFLOW_REF=refs/tags/v0.20.2-m4",
		"WORKFLOW_SHA=" + m3TargetSHA,
		"TEST_TARGET_SHA=" + m3TargetSHA,
	}
	if out, err := relIncludeFailCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "tag requires at least m4, evidence has m3") {
		t.Fatalf("release did not reject m3 target tree when checkout had m4: err=%v\n%s", err, out)
	}

	runGit("tag", "-d", "v0.20.2-m4")
	autoIncludeFailCmd := exec.Command("bash", "-euo", "pipefail", "-c", autoScript)
	autoIncludeFailCmd.Dir = repoDir
	autoIncludeFailCmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"GH_TOKEN=test-token",
		"GITHUB_ACTOR=tester",
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_REPOSITORY_OWNER=GroepOnline",
		"GITHUB_SERVER_URL=https://github.com",
		"GITHUB_OUTPUT=" + autoOutput,
		"INPUT_TARGET_SHA=" + m3TargetSHA,
		"WORKFLOW_RUN_SHA=",
		"TEST_TARGET_SHA=" + m3TargetSHA,
	}
	if out, err := autoIncludeFailCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "tag requires at least m4, evidence has m3") {
		t.Fatalf("auto-tag did not reject m3 target tree when checkout had m4: err=%v\n%s", err, out)
	}
}

func stripShellComments(script string) string {
	lines := strings.Split(script, "\n")
	active := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		active = append(active, line)
	}
	return strings.Join(active, "\n")
}
