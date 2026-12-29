//go:build integration

package node

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func liveEvidenceEnvDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func liveEvidenceEnvPositiveInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		t.Fatalf("%s must be a positive integer millisecond value: %q", name, raw)
	}
	return value
}

func liveEvidenceStringListJSON(t *testing.T, name string, fallback []string, maxLen int) []string {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	var values []string
	if err := json.Unmarshal([]byte(raw), &values); err != nil || len(values) == 0 || len(values) > 20 {
		t.Fatalf("%s must be a bounded JSON string array: %v", name, err)
	}
	for _, value := range values {
		if value == "" || len(value) > maxLen || strings.ContainsRune(value, '\x00') {
			t.Fatalf("%s contains an invalid value %q", name, value)
		}
	}
	return values
}

func liveEvidenceCommandParts(t *testing.T, fallback []string) []string {
	t.Helper()
	return liveEvidenceStringListJSON(t, "SMART_LIVE_COMMAND_PARTS_JSON", fallback, 512)
}

func liveEvidenceOptionalBool(t *testing.T, name string) *bool {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		t.Fatalf("%s must be a boolean: %q", name, raw)
	}
	return &value
}

func probeLiveNode22Version(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("node", "--version").Output()
	if err != nil {
		t.Fatalf("probe live node toolchain: %v", err)
	}
	version := strings.TrimPrefix(strings.TrimSpace(string(out)), "v")
	if !domain.ToolchainVersionSatisfies("22", version) {
		t.Fatalf("live node probe output %q does not satisfy exact major version 22", strings.TrimSpace(string(out)))
	}
	return version
}

func resolveLivePullRequestMergeEvidence(t *testing.T, repo, resolverTokenFile string, pullNumber int, baseSHA, candidateHeadSHA, workflowPath string) (mergeSHA, mergeTreeSHA, workflowBlobSHA string) {
	t.Helper()
	tokenBytes, err := os.ReadFile(resolverTokenFile)
	if err != nil {
		t.Fatalf("read live resolver token file: %v", err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		t.Fatal("live resolver token file is empty")
	}
	client, err := githubbridge.NewChecksClient("https://api.github.com", token, "smart-live-local-evidence", 15*time.Second)
	if err != nil {
		t.Fatalf("construct live GitHub resolver: %v", err)
	}
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("live repo %q is not owner/repo", repo)
	}
	mergeRef := "refs/pull/" + strconv.Itoa(pullNumber) + "/merge"
	mergeSHA, err = client.GetRefHead(t.Context(), owner, repoName, mergeRef)
	if err != nil {
		t.Fatalf("resolve live pull merge ref: %v", err)
	}
	parents, err := client.GetCommitParents(t.Context(), owner, repoName, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live pull merge parents: %v", err)
	}
	if len(parents) != 2 || parents[0] != baseSHA || parents[1] != candidateHeadSHA {
		t.Fatalf("live pull merge parents do not exactly bind base/candidate provenance")
	}
	mergeTreeSHA, err = client.GetCommitTree(t.Context(), owner, repoName, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live pull merge tree: %v", err)
	}
	_, workflowBlobSHA, err = client.GetFileContent(t.Context(), owner, repoName, workflowPath, mergeSHA)
	if err != nil {
		t.Fatalf("resolve live merge workflow blob: %v", err)
	}
	return mergeSHA, mergeTreeSHA, workflowBlobSHA
}

// TestLivePrivateGitHubDiscoveryEvidenceEndToEnd is an opt-in live-network
// rehearsal. It uses a caller-provided least-privilege token file for the real
// private GitHub API and git remote, while evidence publication remains
// projected to the bounded fake Checks API so the rehearsal performs no GitHub
// mutation. The harness supplies exact current candidate head/tree identity in
// the environment; this test re-resolves the exact pull merge commit, parents,
// tree and workflow blob through the authenticated API before execution.
// SMART_LIVE_* overrides select the exact workflow/job/command and expected
// trigger, concurrency and toolchain evidence; the defaults preserve the
// original chefgroep-auth rehearsal.
func TestLivePrivateGitHubDiscoveryEvidenceEndToEnd(t *testing.T) {
	if os.Getenv("SMART_LIVE_PRIVATE_GITHUB_E2E") != "1" {
		t.Skip("live private GitHub evidence rehearsal is opt-in")
	}
	required := []string{
		"SMART_LIVE_GITHUB_TOKEN_FILE",
		"SMART_LIVE_GITHUB_RESOLVER_TOKEN_FILE",
		"SMART_LIVE_GITHUB_REPO",
		"SMART_LIVE_GITHUB_BRANCH",
		"SMART_LIVE_GITHUB_PULL_NUMBER",
		"SMART_LIVE_GITHUB_BASE_REF",
		"SMART_LIVE_GITHUB_BASE_SHA",
		"SMART_LIVE_GITHUB_DRAFT",
		"SMART_LIVE_GITHUB_HEAD_SHA",
		"SMART_LIVE_GITHUB_TREE_SHA",
	}
	missing := make([]string, 0)
	for _, name := range required {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		t.Skipf("live private GitHub metadata incomplete: %s", strings.Join(missing, ","))
	}
	tokenFile := os.Getenv("SMART_LIVE_GITHUB_TOKEN_FILE")
	resolverTokenFile := os.Getenv("SMART_LIVE_GITHUB_RESOLVER_TOKEN_FILE")
	repo := os.Getenv("SMART_LIVE_GITHUB_REPO")
	branch := os.Getenv("SMART_LIVE_GITHUB_BRANCH")
	headSHA := os.Getenv("SMART_LIVE_GITHUB_HEAD_SHA")
	treeSHA := os.Getenv("SMART_LIVE_GITHUB_TREE_SHA")
	pullNumber, err := strconv.Atoi(os.Getenv("SMART_LIVE_GITHUB_PULL_NUMBER"))
	if err != nil || pullNumber <= 0 {
		t.Fatalf("SMART_LIVE_GITHUB_PULL_NUMBER is not positive: %q err=%v", os.Getenv("SMART_LIVE_GITHUB_PULL_NUMBER"), err)
	}
	if !validLiveEvidenceSHA(headSHA) || !validLiveEvidenceSHA(treeSHA) {
		t.Fatal("live candidate head/tree identity must be lowercase 40-character hex")
	}
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || repoName == "" || strings.ContainsAny(branch, "\x00\r\n") {
		t.Fatalf("live repo/branch metadata invalid repo=%q branch=%q", repo, branch)
	}
	gitTokenBytes, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("read live GitHub token file: %v", err)
	}
	gitToken := strings.TrimSpace(string(gitTokenBytes))
	if gitToken == "" {
		t.Fatal("live GitHub token file is empty")
	}

	scenario := localEvidenceScenario{
		eventType:          "pull_request",
		branch:             branch,
		workflowFile:       liveEvidenceEnvDefault("SMART_LIVE_WORKFLOW_FILE", "ui-slop-gate.yml"),
		workflowJobID:      liveEvidenceEnvDefault("SMART_LIVE_WORKFLOW_JOB_ID", "ui-slop-gate"),
		command:            liveEvidenceEnvDefault("SMART_LIVE_COMMAND", "python3 -m unittest tests/test_check_ui_slop.py -v"),
		executionSemantics: "CANDIDATE_MERGE_EVENT",
		sourceIdentity:     "pull/" + strconv.Itoa(pullNumber),
		sourceEventRef:     branch,
		pullNumber:         pullNumber,
		baseRef:            os.Getenv("SMART_LIVE_GITHUB_BASE_REF"),
		controlTimeout:     liveEvidenceEnvDefault("SMART_LIVE_CONTROL_TIMEOUT", "90s"),
		toolchainNode:      os.Getenv("SMART_LIVE_TOOLCHAIN_NODE") == "true",
	}
	acceptLeaseMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_ACCEPT_LEASE_MS", 45000)
	runningLeaseMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_RUNNING_LEASE_MS", 60000)
	materializeMS := liveEvidenceEnvPositiveInt(t, "SMART_LIVE_MATERIALIZE_MS", 10000)
	nodeVersion := "22.23.2"
	if scenario.toolchainNode {
		nodeVersion = probeLiveNode22Version(t)
	}
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithTimingAndNode(t, valkeyAddr, int64(acceptLeaseMS), int64(runningLeaseMS), nodeVersion)
	brokerURL, brokerSecret := startFakeGitHubAppBroker(t, gitToken)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         strconv.Itoa(acceptLeaseMS),
		"CHEF_RUNNING_LEASE_TTL_MS":  strconv.Itoa(runningLeaseMS),
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
		"CHEF_GITHUB_API_BASE_URL":   brokerURL,
		"CHEF_TEST_GH_APP_SECRET":    brokerSecret,
		"CHEF_CREDENTIAL_LEDGER_KEY": "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
	})
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlEvidence := harness.ControlToken(t, key, jwks.URL, "control:read control:lease:worker")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	const checksToken = "live-local-checks-token"
	const unusedResolverToken = "unused-local-resolver-token"
	github, checks := startFakeGitHubAPI(t, owner, repoName, branch, headSHA, treeSHA, unusedResolverToken, checksToken)
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := os.Getenv("SMART_LIVE_ROUTE_INVENTORY")
	classifierPath := os.Getenv("SMART_LIVE_CLASSIFIER_COMMAND")
	if routeInventoryPath == "" || classifierPath == "" {
		t.Skip("SMART_LIVE_ROUTE_INVENTORY and SMART_LIVE_CLASSIFIER_COMMAND must name the pinned ci-runners contracts for live evidence")
	}
	executionHeadSHA, executionTreeSHA, executionWorkflowBlobSHA := resolveLivePullRequestMergeEvidence(t, repo, resolverTokenFile, pullNumber, os.Getenv("SMART_LIVE_GITHUB_BASE_SHA"), headSHA, scenario.workflowPath())
	createdJobID := runLocalEvidenceDiscoveryAdmission(t, scenario, bridgeBin, base, controlReader, controlWriter, policyPath, "https://api.github.com", resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA, executionHeadSHA)
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	proveLocalEvidenceExecution(t, localEvidenceExecutionInput{
		scenario:          scenario,
		runnerBin:         runnerBin,
		bridgeBin:         bridgeBin,
		base:              base,
		controlReader:     controlReader,
		controlEvidence:   controlEvidence,
		controlWriter:     controlWriter,
		createdJobID:      createdJobID,
		systemID:          systemID,
		poolID:            poolID,
		profileID:         profileID,
		repo:              repo,
		headSHA:           executionHeadSHA,
		treeSHA:           executionTreeSHA,
		workflowBlobSHA:   executionWorkflowBlobSHA,
		remoteBase:        "https://github.com",
		gitToken:          gitToken,
		caRequired:        false,
		acceptLeaseMS:     acceptLeaseMS,
		runningLeaseMS:    runningLeaseMS,
		materializeMS:     materializeMS,
		probeFile:         liveEvidenceEnvDefault("SMART_LIVE_PROBE_FILE", "tests/test_check_ui_slop.py"),
		logMarker:         liveEvidenceEnvDefault("SMART_LIVE_LOG_MARKER", "OK"),
		commandParts:      liveEvidenceCommandParts(t, []string{scenario.executionCommand(), "scripts/check-ui-slop.py --format github"}),
		triggerEvents:     liveEvidenceStringListJSON(t, "SMART_LIVE_TRIGGER_EVENTS_JSON", []string{scenario.eventType}, 64),
		concurrencyGroup:  os.Getenv("SMART_LIVE_CONCURRENCY_GROUP"),
		concurrencyCancel: liveEvidenceOptionalBool(t, "SMART_LIVE_CONCURRENCY_CANCEL_IN_PROGRESS"),
		githubURL:         github.URL,
		checksToken:       checksToken,
		checks:            checks,
		nodeToken:         nodeToken,
	})
}

// TestLocalDirectSourceEvidenceEndToEnd is the artifact/cache-free local
// migration rehearsal for signed direct push ingress. The pull_request variant
// below proves the same real process chain with candidate-merge semantics.
func TestLocalDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePushScenario())
}

func TestLocalDirectSourceIncompleteLogEvidenceEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	// Emit one logical line larger than two offline-log buffers. The line writer
	// splits it into full-buffer chunks; whether or not a heartbeat flush drains
	// the first chunk, the later remainder must evict a full chunk and therefore
	// attests incomplete logs deterministically.
	overflowBytes := 2*integrationOfflineLogBufferBytes + 1
	scenario.command = fmt.Sprintf(`python3 -c "print(chr(97)*%d)"`, overflowBytes)
	scenario.expectIncompleteLogs = true
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceRustProbes(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	probes := map[string]string{
		"rustc":   "#!/bin/sh\nprintf 'rustc 1.98.0 (012345678 2026-01-01)\n'\n",
		"rustfmt": "#!/bin/sh\nprintf 'rustfmt 1.8.0-stable (0123456789 2026-01-01)\n'\n",
		"cargo":   "#!/bin/sh\nif [ \"$1\" = clippy ] && [ \"$2\" = --version ]; then printf 'clippy 0.1.98 (0123456789 2026-01-01)\n'; else exit 64; fi\n",
	}
	for name, content := range probes {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestRustToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceRustProbes(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainRust = true
	scenario.command = localEvidenceCommand + "; rustc --version | grep -q \"rustc 1.98.0\"; rustfmt --version >/dev/null; cargo clippy --version >/dev/null"
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceGoProbe(t *testing.T) {
	t.Helper()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain unavailable")
	}
	bin := t.TempDir()
	script := "#!/bin/sh\nif [ \"$1\" = version ] && [ \"$#\" -eq 1 ]; then printf 'go version go1.23.0 linux/amd64\\n'; exit 0; fi\nexec " + strconv.Quote(realGo) + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestGoModToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceGoProbe(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainGoMod = true
	scenario.command = localEvidenceCommand + "; test \"$(go version)\" = \"go version go1.23.0 linux/amd64\"; grep -q \"go 1.23.0\" go.mod"
	runLocalEvidenceScenario(t, scenario)
}

func installLocalEvidenceUVProbe(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte("#!/bin/sh\nprintf 'uv 0.13.15 (x86_64-unknown-linux-gnu)\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestLocalPullRequestUVToolchainExecutesEndToEnd(t *testing.T) {
	installLocalEvidenceUVProbe(t)
	scenario := localEvidencePullRequestScenario()
	scenario.toolchainUV = true
	scenario.command = localEvidenceCommand + "; test \"$(uv --version)\" = \"uv 0.13.15 (x86_64-unknown-linux-gnu)\""
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestSecondaryCheckoutExecutesEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	scenario.secondaryCheckout = true
	scenario.command = localEvidenceCommand + "; test \"$(cat .design-system-validator/scripts/validate-consumer-contract.py)\" = validator"
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestFullHistoryCheckoutExecutesEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	scenario.checkoutFullHistory = true
	scenario.command = localEvidenceCommand + "; test \"$(git rev-list --count HEAD)\" -ge 4"
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalPullRequestDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidencePullRequestScenario())
}

func TestLocalMergeGroupDirectSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenario(t, localEvidenceMergeGroupScenario())
}

func TestLocalDirectSourceToolchainEvidenceEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	scenario.toolchainNode = true
	scenario.command = `test "$(node --version)" = v22.23.2`
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "node"), []byte("#!/bin/sh\nprintf 'v22.23.2\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	runLocalEvidenceScenario(t, scenario)
}

func TestLocalDirectSourceEvidenceFailureEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	scenario.secondRun = "test -z \"${SMART_STEP_LEAK+x}\"\nprintf 'direct-source-failing-''step\\n'\nexit 7"
	scenario.expectedExitCode = 7
	runLocalEvidenceScenario(t, scenario)
}

// TestLocalDiscoverySourceEvidenceEndToEnd proves the ci-runners read-only
// polling-discovery ingress over the same real admission/execution/evidence
// process chain without Smart polling or fabricating webhook delivery identity.
func TestLocalDiscoverySourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenarioWithIngress(t, localEvidencePushScenario(), localEvidenceDiscoveryIngress)
}

func TestLocalDiscoveryPullRequestSourceEvidenceEndToEnd(t *testing.T) {
	runLocalEvidenceScenarioWithIngress(t, localEvidencePullRequestScenario(), localEvidenceDiscoveryIngress)
}
