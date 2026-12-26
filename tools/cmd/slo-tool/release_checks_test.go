package main

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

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
		if err := os.WriteFile(filepath.Join(fakeBin, "df"), []byte(dfScript), 0o755); err != nil {
			t.Fatal(err)
		}
		goStub := "#!/usr/bin/env bash\necho \"$*\" >> \"$GO_LOG\"\n"
		if err := os.WriteFile(filepath.Join(fakeBin, "go"), []byte(goStub), 0o755); err != nil {
			t.Fatal(err)
		}
		if dockerScript != "" {
			if err := os.WriteFile(filepath.Join(fakeBin, "docker"), []byte(dockerScript), 0o755); err != nil {
				t.Fatal(err)
			}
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
		if err := os.WriteFile(filepath.Join(fakeBin, "docker"), []byte(dockerStub), 0o755); err != nil {
			t.Fatal(err)
		}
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
	curlScript := "#!/usr/bin/env bash\necho \"$*\" >> '" + curlLog + "'\nwhile [ $# -gt 0 ]; do if [ \"$1\" = '-o' ]; then cp '" + goodPayload + "' \"$2\"; exit 0; fi; shift; done\nexit 1\n"
	_ = os.WriteFile(filepath.Join(fakeBin, "curl"), []byte(curlScript), 0o755)
	_ = os.WriteFile(filepath.Join(fakeBin, "uname"), []byte("#!/usr/bin/env bash\necho x86_64\n"), 0o755)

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
	if lines := strings.Split(strings.TrimSpace(string(rawCurl)), "\n"); len(lines) != 1 {
		t.Fatalf("expected 1 curl call (tampered cache rejected, second call hit cache), got %d", len(lines))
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
	if len(jobs) != 3 {
		t.Fatalf("expected 3 release jobs, got %d", len(jobs))
	}
	for _, jobID := range []string{"validate-and-build", "publish-github-release", "publish-oci-image"} {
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
	ghPub := jobs["publish-github-release"]
	if ghPub["needs"] != "validate-and-build" {
		t.Errorf("publish-github-release needs=%v", ghPub["needs"])
	}
	ociPub := jobs["publish-oci-image"]
	if ociPub["needs"] != "validate-and-build" {
		t.Errorf("publish-oci-image needs=%v", ociPub["needs"])
	}
	ghSteps := jobSteps(t, ghPub)
	var foundChecksums bool
	for _, step := range ghSteps {
		if run, _ := step["run"].(string); strings.Contains(run, "sha256sum -c SHA256SUMS") {
			foundChecksums = true
		}
	}
	if !foundChecksums {
		t.Error("publish-github-release missing sha256sum -c SHA256SUMS")
	}

	stepIndex := func(steps []map[string]any, name string) int {
		for i, s := range steps {
			if s["name"] == name {
				return i
			}
		}
		return -1
	}

	createStep := findStep(t, ghSteps, "Create or complete GitHub release")
	createRun, _ := createStep["run"].(string)
	if !strings.Contains(createRun, "--draft") {
		t.Error("publish-github-release Create or complete GitHub release must pass --draft to gh release create")
	}
	if !strings.Contains(createRun, `gh release upload "$TAG" "$file"`) {
		t.Error("publish-github-release must retain idempotent gh release upload loop")
	}

	attestRelStep := findStep(t, ghSteps, "Attest release artifacts")
	if attestRelStep["id"] != "attest_release" {
		t.Errorf("Attest release artifacts id=%v, want attest_release", attestRelStep["id"])
	}
	if uses, _ := attestRelStep["uses"].(string); !strings.HasPrefix(uses, "actions/attest-build-provenance@") {
		t.Errorf("Attest release artifacts uses=%q", uses)
	}

	verifyRelStep := findStep(t, ghSteps, "Verify signed SLSA attestations for release artifacts")
	verifyRelEnv, _ := verifyRelStep["env"].(map[string]any)
	for k, want := range map[string]string{
		"GH_TOKEN":        "${{ secrets.GITHUB_TOKEN }}",
		"VERSION":         "${{ needs.validate-and-build.outputs.version }}",
		"ATTESTATION_URL": "${{ steps.attest_release.outputs.attestation-url }}",
		"BUNDLE_PATH":     "${{ steps.attest_release.outputs.bundle-path }}",
	} {
		if verifyRelEnv[k] != want {
			t.Errorf("Verify signed SLSA attestations for release artifacts env.%s=%v, want %q", k, verifyRelEnv[k], want)
		}
	}
	verifyRelRun, _ := verifyRelStep["run"].(string)
	for _, want := range []string{
		".dsseEnvelope.payload",
		".dsseEnvelope.signatures",
		".verificationMaterial",
		`gh attestation verify "$file" --repo "$GITHUB_REPOSITORY" --format json`,
		`jq -e 'type == "array" and length > 0'`,
		`chef-orchestrator_${VERSION}_linux_amd64.tar.gz`,
		`chef-orchestrator_${VERSION}_linux_arm64.tar.gz`,
		`SHA256SUMS`,
	} {
		if !strings.Contains(verifyRelRun, want) {
			t.Errorf("Verify signed SLSA attestations for release artifacts missing %q", want)
		}
	}

	publishRelStep := findStep(t, ghSteps, "Publish attested GitHub release")
	publishRelEnv, _ := publishRelStep["env"].(map[string]any)
	if publishRelEnv["GH_TOKEN"] != "${{ secrets.GITHUB_TOKEN }}" || publishRelEnv["TAG"] != "${{ needs.validate-and-build.outputs.tag }}" {
		t.Errorf("Publish attested GitHub release env=%v", publishRelEnv)
	}
	publishRelRun, _ := publishRelStep["run"].(string)
	for _, want := range []string{
		`gh release view "$TAG" --json isDraft --jq '.isDraft'`,
		`gh release edit "$TAG" --draft=false`,
	} {
		if !strings.Contains(publishRelRun, want) {
			t.Errorf("Publish attested GitHub release missing %q", want)
		}
	}

	createIdx := stepIndex(ghSteps, "Create or complete GitHub release")
	attestRelIdx := stepIndex(ghSteps, "Attest release artifacts")
	verifyRelIdx := stepIndex(ghSteps, "Verify signed SLSA attestations for release artifacts")
	publishRelIdx := stepIndex(ghSteps, "Publish attested GitHub release")
	if !(createIdx < attestRelIdx && attestRelIdx < verifyRelIdx && verifyRelIdx < publishRelIdx) {
		t.Errorf("publish-github-release step order invalid: create=%d attest=%d verify=%d publish=%d", createIdx, attestRelIdx, verifyRelIdx, publishRelIdx)
	}

	ociSteps := jobSteps(t, ociPub)
	ensureGHStep := findStep(t, ociSteps, "Ensure GitHub CLI")
	if run, _ := ensureGHStep["run"].(string); !strings.Contains(run, "bash tools/ensure-gh.sh") {
		t.Errorf("publish-oci-image Ensure GitHub CLI run=%q, want bash tools/ensure-gh.sh", run)
	}
	checkoutIdx := -1
	for i, s := range ociSteps {
		if uses, _ := s["uses"].(string); strings.HasPrefix(uses, "actions/checkout@") {
			checkoutIdx = i
			break
		}
	}
	ensureGHIdx := stepIndex(ociSteps, "Ensure GitHub CLI")
	if checkoutIdx < 0 || ensureGHIdx <= checkoutIdx {
		t.Errorf("publish-oci-image Ensure GitHub CLI (idx=%d) must run after checkout (idx=%d)", ensureGHIdx, checkoutIdx)
	}

	attestOCIStep := findStep(t, ociSteps, "Attest chef-relay OCI image")
	if attestOCIStep["id"] != "attest_oci" {
		t.Errorf("Attest chef-relay OCI image id=%v, want attest_oci", attestOCIStep["id"])
	}
	if uses, _ := attestOCIStep["uses"].(string); !strings.HasPrefix(uses, "actions/attest-build-provenance@") {
		t.Errorf("Attest chef-relay OCI image uses=%q", uses)
	}

	verifyOCIStep := findStep(t, ociSteps, "Verify signed SLSA attestation for chef-relay OCI image")
	if _, hasIf := verifyOCIStep["if"]; hasIf {
		t.Errorf("Verify signed SLSA attestation for chef-relay OCI image must not have an if guard so reruns with built=false still verify OCI provenance")
	}
	verifyOCIEnv, _ := verifyOCIStep["env"].(map[string]any)
	for k, want := range map[string]string{
		"GH_TOKEN":        "${{ secrets.GITHUB_TOKEN }}",
		"BUILT":           "${{ steps.oci_publish.outputs.built }}",
		"IMAGE_NAME":      "${{ steps.oci_publish.outputs.image_name }}",
		"IMAGE_DIGEST":    "${{ steps.oci_publish.outputs.image_digest }}",
		"ATTESTATION_URL": "${{ steps.attest_oci.outputs.attestation-url }}",
		"BUNDLE_PATH":     "${{ steps.attest_oci.outputs.bundle-path }}",
	} {
		if verifyOCIEnv[k] != want {
			t.Errorf("Verify signed SLSA attestation for chef-relay OCI image env.%s=%v, want %q", k, verifyOCIEnv[k], want)
		}
	}
	if ghCfg, _ := verifyOCIEnv["GH_CONFIG_DIR"].(string); !strings.HasPrefix(ghCfg, "${{ runner.temp }}/") {
		t.Errorf("Verify signed SLSA attestation for chef-relay OCI image GH_CONFIG_DIR=%q, want under ${{ runner.temp }}/", ghCfg)
	}
	verifyOCIRun, _ := verifyOCIStep["run"].(string)
	for _, want := range []string{
		`if [ "$BUILT" = "true" ]`,
		".dsseEnvelope.payload",
		".dsseEnvelope.signatures",
		".verificationMaterial",
		`gh attestation verify "oci://${IMAGE_NAME}@${IMAGE_DIGEST}" --repo "$GITHUB_REPOSITORY" --format json`,
		`jq -e 'type == "array" and length > 0'`,
	} {
		if !strings.Contains(verifyOCIRun, want) {
			t.Errorf("Verify signed SLSA attestation for chef-relay OCI image missing %q", want)
		}
	}
}

func TestReleaseSLSAVerificationAndDraftPromotionScripts(t *testing.T) {
	t.Parallel()
	wf := loadWorkflowMap(t, ".github/workflows/release.yml")
	jobs := workflowJobs(t, wf)
	ghSteps := jobSteps(t, jobs["publish-github-release"])
	ociSteps := jobSteps(t, jobs["publish-oci-image"])

	verifyRelScript := findStep(t, ghSteps, "Verify signed SLSA attestations for release artifacts")["run"].(string)
	publishRelScript := findStep(t, ghSteps, "Publish attested GitHub release")["run"].(string)
	verifyOCIScript := findStep(t, ociSteps, "Verify signed SLSA attestation for chef-relay OCI image")["run"].(string)

	const validBundle = `{"dsseEnvelope":{"payload":"e30=","signatures":[{"sig":"abc"}]},"verificationMaterial":{"tlogEntries":[]}}`

	runScript := func(t *testing.T, script, ghStub string, extraEnv []string) (int, string, []string) {
		t.Helper()
		tmp := t.TempDir()
		binDir := filepath.Join(tmp, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		ghLog := filepath.Join(tmp, "gh.log")
		if err := os.WriteFile(filepath.Join(binDir, "gh"), []byte(ghStub), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", script)
		cmd.Env = append([]string{
			"PATH=" + binDir + ":" + os.Getenv("PATH"),
			"GH_LOG=" + ghLog,
			"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
			"GH_TOKEN=stub-token",
		}, extraEnv...)
		out, err := cmd.CombinedOutput()
		rc := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				rc = ee.ExitCode()
			} else {
				t.Fatalf("exec script: %v", err)
			}
		}
		var calls []string
		if raw, err := os.ReadFile(ghLog); err == nil {
			trimmed := strings.TrimSpace(string(raw))
			if trimmed != "" {
				calls = strings.Split(trimmed, "\n")
			}
		}
		return rc, string(out), calls
	}

	t.Run("release-archive-verify-passes-and-fails-closed", func(t *testing.T) {
		t.Parallel()
		tmp := t.TempDir()
		bundlePath := filepath.Join(tmp, "bundle.json")
		if err := os.WriteFile(bundlePath, []byte(validBundle), 0o644); err != nil {
			t.Fatal(err)
		}
		ghOK := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\necho '[{\"verificationResult\":{}}]'\n"
		rc, out, calls := runScript(t, verifyRelScript, ghOK, []string{
			"VERSION=1.2.3",
			"ATTESTATION_URL=https://github.com/GroepOnline/Smart-load-orchestra/attestations/1",
			"BUNDLE_PATH=" + bundlePath,
		})
		if rc != 0 || len(calls) != 3 {
			t.Fatalf("expected rc=0 and 3 gh attestation verify calls, got rc=%d calls=%v out=%s", rc, calls, out)
		}

		// Empty JSON array fails closed.
		ghEmpty := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\necho '[]'\n"
		rc, _, _ = runScript(t, verifyRelScript, ghEmpty, []string{
			"VERSION=1.2.3",
			"ATTESTATION_URL=https://github.com/GroepOnline/Smart-load-orchestra/attestations/1",
			"BUNDLE_PATH=" + bundlePath,
		})
		if rc == 0 {
			t.Fatal("expected non-zero exit when gh attestation verify returns empty array")
		}

		// Malformed DSSE bundle fails closed before invoking gh.
		badBundle := filepath.Join(tmp, "bad.json")
		if err := os.WriteFile(badBundle, []byte(`{"dsseEnvelope":{"payload":"","signatures":[]}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		rc, _, calls = runScript(t, verifyRelScript, ghOK, []string{
			"VERSION=1.2.3",
			"ATTESTATION_URL=https://github.com/GroepOnline/Smart-load-orchestra/attestations/1",
			"BUNDLE_PATH=" + badBundle,
		})
		if rc == 0 || len(calls) != 0 {
			t.Fatalf("expected malformed bundle to fail closed before gh, got rc=%d calls=%v", rc, calls)
		}
	})

	t.Run("draft-promotion-only-edits-drafts", func(t *testing.T) {
		t.Parallel()
		ghDraft := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\nif [ \"$2\" = \"view\" ]; then echo true; fi\n"
		rc, out, calls := runScript(t, publishRelScript, ghDraft, []string{"TAG=v1.2.3"})
		if rc != 0 || len(calls) != 2 || calls[1] != "release edit v1.2.3 --draft=false" {
			t.Fatalf("draft release should be promoted, got rc=%d calls=%v out=%s", rc, calls, out)
		}

		ghPublished := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\nif [ \"$2\" = \"view\" ]; then echo false; fi\n"
		rc, out, calls = runScript(t, publishRelScript, ghPublished, []string{"TAG=v1.2.3"})
		if rc != 0 || len(calls) != 1 {
			t.Fatalf("already-published release should skip edit, got rc=%d calls=%v out=%s", rc, calls, out)
		}
	})

	t.Run("oci-verify-checks-bundle-when-built-and-verifies-on-rerun", func(t *testing.T) {
		t.Parallel()
		tmp := t.TempDir()
		bundlePath := filepath.Join(tmp, "oci-bundle.json")
		if err := os.WriteFile(bundlePath, []byte(validBundle), 0o644); err != nil {
			t.Fatal(err)
		}
		ghOK := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\necho '[{\"verificationResult\":{}}]'\n"
		const img = "ghcr.io/groeponline/chef-relay"
		const digest = "sha256:abcdef0123456789"

		rc, out, calls := runScript(t, verifyOCIScript, ghOK, []string{
			"GH_CONFIG_DIR=" + filepath.Join(tmp, "gh-built"),
			"BUILT=true",
			"IMAGE_NAME=" + img,
			"IMAGE_DIGEST=" + digest,
			"ATTESTATION_URL=https://github.com/GroepOnline/Smart-load-orchestra/attestations/2",
			"BUNDLE_PATH=" + bundlePath,
		})
		if rc != 0 || len(calls) != 1 || !strings.Contains(calls[0], "oci://"+img+"@"+digest) {
			t.Fatalf("built=true OCI verify failed: rc=%d calls=%v out=%s", rc, calls, out)
		}

		// Rerun with built=false skips local bundle check but still runs gh attestation verify.
		rc, out, calls = runScript(t, verifyOCIScript, ghOK, []string{
			"GH_CONFIG_DIR=" + filepath.Join(tmp, "gh-rerun"),
			"BUILT=false",
			"IMAGE_NAME=" + img,
			"IMAGE_DIGEST=" + digest,
			"ATTESTATION_URL=",
			"BUNDLE_PATH=",
		})
		if rc != 0 || len(calls) != 1 || !strings.Contains(calls[0], "oci://"+img+"@"+digest) {
			t.Fatalf("built=false OCI verify failed: rc=%d calls=%v out=%s", rc, calls, out)
		}

		// Rerun with built=false fails closed if gh attestation verify fails (e.g. unattested image).
		ghFail := "#!/usr/bin/env bash\necho \"$*\" >> \"$GH_LOG\"\nexit 1\n"
		rc, _, calls = runScript(t, verifyOCIScript, ghFail, []string{
			"GH_CONFIG_DIR=" + filepath.Join(tmp, "gh-rerun-fail"),
			"BUILT=false",
			"IMAGE_NAME=" + img,
			"IMAGE_DIGEST=" + digest,
			"ATTESTATION_URL=",
			"BUNDLE_PATH=",
		})
		if rc == 0 || len(calls) != 1 {
			t.Fatalf("expected built=false with unattested OCI image to fail closed, got rc=%d calls=%v", rc, calls)
		}
	})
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
	if err := os.WriteFile(filepath.Join(fakeBin, "go"), []byte(goStub), 0o755); err != nil {
		t.Fatal(err)
	}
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
		".github/workflows/release.yml":            {"validate-and-build", "publish-github-release"},
		".github/workflows/flaky-nightly.yml":      {"flaky", "deps-tidy"},
		".github/workflows/sync-linear-notion.yml": {"sync"},
		".github/workflows/error-to-insight.yml":   {"triage"},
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
