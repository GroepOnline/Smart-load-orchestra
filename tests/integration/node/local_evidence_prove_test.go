//go:build integration

package node

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	smartruntime "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type localEvidenceExecutionInput struct {
	scenario          localEvidenceScenario
	runnerBin         string
	bridgeBin         string
	base              string
	controlReader     string
	controlEvidence   string
	controlWriter     string
	createdJobID      string
	systemID          string
	poolID            string
	profileID         string
	repo              string
	headSHA           string
	treeSHA           string
	workflowBlobSHA   string
	remoteBase        string
	gitCAFile         string
	gitToken          string
	caRequired        bool
	acceptLeaseMS     int
	runningLeaseMS    int
	materializeMS     int
	probeFile         string
	logMarker         string
	expectedExitCode  int
	probeContent      string
	commandParts      []string
	triggerEvents     []string
	concurrencyGroup  string
	concurrencyCancel *bool
	githubURL         string
	checksToken       string
	checks            *fakeGitHubAPI
	nodeToken         string
}

func readAndVerifyAdmittedLocalJob(t *testing.T, in localEvidenceExecutionInput) domain.Job {
	t.Helper()
	status, jobBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs/"+in.createdJobID, in.controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read admitted job status=%d body=%s", status, jobBody)
	}
	var admittedJob domain.Job
	if err := json.Unmarshal(jobBody, &admittedJob); err != nil {
		t.Fatalf("decode admitted job: %v\n%s", err, jobBody)
	}
	status, listBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs", in.controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list admitted jobs status=%d body=%s", status, listBody)
	}
	var jobPage struct {
		Items []domain.Job `json:"items"`
	}
	if err := json.Unmarshal(listBody, &jobPage); err != nil {
		t.Fatalf("decode admitted job list: %v\n%s", err, listBody)
	}
	if len(jobPage.Items) != 1 || jobPage.Items[0].ID != in.createdJobID {
		t.Fatalf("stale provenance created extra control-plane jobs: %#v", jobPage.Items)
	}
	status, deniedReadBody, _ := harness.Request(t, http.MethodGet, in.base+"/v1/control/jobs/"+in.createdJobID, in.controlWriter, "", nil)
	if status != http.StatusForbidden {
		t.Fatalf("write-only admission credential read status=%d body=%s", status, deniedReadBody)
	}
	status, deniedWriteBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/jobs", in.controlReader, "{}", nil)
	if status != http.StatusForbidden {
		t.Fatalf("read-only evidence credential write status=%d body=%s", status, deniedWriteBody)
	}
	if admittedJob.Impact == nil {
		t.Fatal("admitted job misses canonical impact")
	}
	return admittedJob
}

func verifyLocalToolchainRequirements(t *testing.T, scenario localEvidenceScenario, reqs []domain.ImpactToolchainRequirement) {
	t.Helper()
	switch {
	case scenario.toolchainNode:
		if len(reqs) != 1 || reqs[0].Toolchain != domain.ToolchainNode || reqs[0].VersionSpec != "22" || reqs[0].Action != "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020" {
			t.Fatalf("canonical toolchain requirements=%+v", reqs)
		}
	case scenario.toolchainGoMod:
		if len(reqs) != 1 || reqs[0].Toolchain != domain.ToolchainGo || reqs[0].VersionSpec != "1.23.0" || reqs[0].Action != "actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff" {
			t.Fatalf("canonical go toolchain requirements=%+v", reqs)
		}
	case scenario.toolchainUV:
		if len(reqs) != 1 || reqs[0].Toolchain != domain.ToolchainUV || reqs[0].VersionSpec != "0.13.15" || reqs[0].Action != "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951" {
			t.Fatalf("canonical uv toolchain requirements=%+v", reqs)
		}
	case scenario.toolchainRust:
		if len(reqs) != 1 || reqs[0].Toolchain != domain.ToolchainRust || reqs[0].VersionSpec != "1.98.0" || reqs[0].Action != "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca" || !slices.Equal(reqs[0].Components, []string{domain.ToolchainComponentClippy, domain.ToolchainComponentRustfmt}) {
			t.Fatalf("canonical rust toolchain requirements=%+v", reqs)
		}
	case len(reqs) != 0:
		t.Fatalf("unexpected canonical toolchain requirements=%+v", reqs)
	}
}

func verifyLocalJobCanonicalImpact(t *testing.T, in localEvidenceExecutionInput, impact *domain.JobImpact) {
	t.Helper()
	commandParts := in.commandParts
	if len(commandParts) == 0 {
		commandParts = []string{in.scenario.executionCommand(), "SMART_STEP_LEAK+x", "SMART_PORTABLE_GLOBAL=workflow", "SMART_PORTABLE_JOB=job", "--noprofile --norc", "cd -- ", "nested-content"}
	}
	missingCommandParts := make([]string, 0)
	for _, part := range commandParts {
		if !strings.Contains(impact.Command, part) {
			missingCommandParts = append(missingCommandParts, part)
		}
	}
	wantFreshnessRef := "refs/heads/" + in.scenario.branch
	if in.scenario.eventType == "pull_request" {
		wantFreshnessRef = "refs/pull/" + strconv.Itoa(in.scenario.pullNumber) + "/merge"
	}
	if impact.Repo != in.repo || impact.HeadSHA != in.headSHA || impact.TreeSHA != in.treeSHA || impact.FreshnessRef != wantFreshnessRef || impact.Command == in.scenario.executionCommand() || len(missingCommandParts) != 0 || !impact.UnknownChanges {
		t.Fatalf("canonical impact=%+v missing_command_parts=%q", impact, missingCommandParts)
	}
	if impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("canonical dependency closure lost empty-array shape: %#v", impact.DependencyClosure)
	}
	verifyLocalToolchainRequirements(t, in.scenario, impact.ToolchainRequirements)
	verifyLocalJobSourceEvent(t, in, impact.SourceEvent)
}

func verifyLocalJobSourceEvent(t *testing.T, in localEvidenceExecutionInput, se *domain.ImpactSourceEvent) {
	t.Helper()
	if se == nil || se.EventType != in.scenario.eventType || se.Ref != in.scenario.sourceEventRef || se.PullNumber != in.scenario.pullNumber || se.WorkflowPath != in.scenario.workflowPath() || se.WorkflowJobID != in.scenario.jobID() || se.WorkflowBlobSHA != in.workflowBlobSHA {
		t.Fatalf("canonical source event=%+v", se)
	}
	triggerEvents := in.triggerEvents
	if len(triggerEvents) == 0 {
		triggerEvents = []string{in.scenario.eventType}
	}
	if !slices.Equal(se.TriggerEvents, triggerEvents) || se.ExecutionSemantics != in.scenario.executionSemantics || se.SelectorState != "STATIC" || !se.TargetUntrustedEphemeral {
		t.Fatalf("canonical classification evidence=%+v want triggers=%q", se, triggerEvents)
	}
	if se.Capabilities == nil || se.Capabilities.WritePermissions == nil || se.Capabilities.SecretReferences == nil {
		t.Fatalf("canonical capability evidence incomplete: %+v", se.Capabilities)
	}
	wantGroup := "local-evidence-" + in.scenario.sourceEventRef
	wantCancel := false
	if in.scenario.eventType == "pull_request" {
		wantGroup = fmt.Sprintf("local-evidence-%d", in.scenario.pullNumber)
		wantCancel = true
	}
	if in.concurrencyGroup != "" {
		wantGroup = in.concurrencyGroup
	}
	if in.concurrencyCancel != nil {
		wantCancel = *in.concurrencyCancel
	}
	if se.Concurrency == nil || se.Concurrency.Group != wantGroup || se.Concurrency.CancelInProgress != wantCancel {
		t.Fatalf("canonical concurrency evidence=%+v want group=%q cancel=%v", se.Concurrency, wantGroup, wantCancel)
	}
}

func runDerivedLocalEvidenceRunner(t *testing.T, in localEvidenceExecutionInput) string {
	t.Helper()
	acceptLeaseMS := in.acceptLeaseMS
	if acceptLeaseMS == 0 {
		acceptLeaseMS = 15000
	}
	runningLeaseMS := in.runningLeaseMS
	if runningLeaseMS == 0 {
		runningLeaseMS = 15000
	}
	materializeMS := in.materializeMS
	if materializeMS == 0 {
		materializeMS = 10000
	}
	attemptID := offeredAttemptIDForJob(t, in.base, in.controlReader, in.createdJobID)
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	if err := os.WriteFile(tokenFile, []byte(in.nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	runner := exec.CommandContext(ctx, in.runnerBin,
		"--run-next", "--derive-job-command", "--node-endpoints", "http://127.0.0.1:1,"+in.base, "--system-id", in.systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", strconv.Itoa(acceptLeaseMS), "--running-lease-ttl-ms", strconv.Itoa(runningLeaseMS),
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", workspaceRoot, "--git-base-url", in.remoteBase, "--git-ca-file", in.gitCAFile, "--repo-materialize-timeout-ms", strconv.Itoa(materializeMS), "--toolchain-probe-timeout-ms", strconv.Itoa(materializeMS), "--exec-env-allow", "PATH",
	)
	out, err := runner.CombinedOutput()
	runnerOut := string(out)
	safeRunnerOut := redactLocalEvidenceSecretMaterial(runnerOut, in.gitToken, in.checksToken)
	expectedExitCode := in.expectedExitCode
	if expectedExitCode == 0 {
		if err != nil {
			t.Fatalf("derived chef-runner err=%v out=%s", err, safeRunnerOut)
		}
	} else {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != expectedExitCode {
			t.Fatalf("derived chef-runner err=%v out=%s, want exit code %d", err, safeRunnerOut, expectedExitCode)
		}
	}
	if strings.Contains(runnerOut, in.gitToken) || strings.Contains(runnerOut, base64.StdEncoding.EncodeToString([]byte("x-access-token:"+in.gitToken))) {
		t.Fatalf("runner output leaks git credential material: %s", safeRunnerOut)
	}
	wantOK := "true"
	if expectedExitCode != 0 {
		wantOK = "false"
	}
	if !strings.Contains(runnerOut, `"attempt_id":"`+attemptID+`"`) || !strings.Contains(runnerOut, `"exit_code":`+strconv.Itoa(expectedExitCode)) || !strings.Contains(runnerOut, `"ok":`+wantOK) {
		t.Fatalf("runner output does not prove derived attempt %q with exit %d: %s", attemptID, expectedExitCode, safeRunnerOut)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("derived execution leaked workspace entries=%v", entries)
	}
	return attemptID
}

func verifyLocalCompletionEvent(t *testing.T, in localEvidenceExecutionInput, attemptID string) (domain.Event, string) {
	t.Helper()
	_ = waitForAttemptLog(t, in.base, in.controlReader, attemptID, in.logMarker)
	completion := waitForLocalCompletionEvent(t, in.base, in.controlReader, attemptID)
	wantState := string(domain.AttemptSucceeded)
	wantOutcome := string(domain.OutcomeClassPassed)
	wantConclusion := "success"
	if in.expectedExitCode != 0 {
		wantState = string(domain.AttemptFailed)
		wantOutcome = string(domain.OutcomeClassFailed)
		wantConclusion = "failure"
	}
	if completion.Data["state"] != wantState || completion.Data["outcome_class"] != wantOutcome {
		t.Fatalf("completion state/outcome=%q/%q want %q/%q", completion.Data["state"], completion.Data["outcome_class"], wantState, wantOutcome)
	}
	measuredUsage, measuredOK := completion.Data["measured_usage"].(float64)
	if !measuredOK || measuredUsage < 1 || measuredUsage > 30 {
		t.Fatalf("completion measured_usage=%v, want bounded positive wall-clock seconds", completion.Data["measured_usage"])
	}
	measuredDurationMS, durationOK := completion.Data["measured_duration_ms"].(float64)
	if !durationOK || measuredDurationMS < 1 || measuredDurationMS > 30000 {
		t.Fatalf("completion measured_duration_ms=%v, want bounded positive wall-clock milliseconds", completion.Data["measured_duration_ms"])
	}
	if measuredDurationMS > measuredUsage*1000 || measuredDurationMS <= (measuredUsage-1)*1000 {
		t.Fatalf("completion measured_duration_ms=%v inconsistent with ceiling measured_usage seconds=%v", measuredDurationMS, measuredUsage)
	}
	logComplete, logCompleteOK := completion.Data["log_complete"].(bool)
	if !logCompleteOK || logComplete == in.scenario.expectIncompleteLogs {
		t.Fatalf("completion log_complete=%v, want exact %v", completion.Data["log_complete"], !in.scenario.expectIncompleteLogs)
	}
	t.Logf("measured usage=%v seconds measured duration=%v milliseconds", measuredUsage, measuredDurationMS)
	return completion, wantConclusion
}

func runLocalEvidencePublisher(t *testing.T, in localEvidenceExecutionInput, githubTokenFile, cursor string) (string, string, error) {
	t.Helper()
	args := []string{
		"publish-local-evidence",
		"--control-url", in.base,
		"--telemetry-url", in.base,
		"--github-api-url", in.githubURL,
		"--github-token-file", githubTokenFile,
		"--cursor-file", cursor,
		"--lease-key", "worker:smart-ci-evidence:projection",
		"--lease-holder-id", "integration-projector-" + in.scenario.eventType,
		"--lease-ttl", "21s",
		"--lease-renew-interval", "500ms",
		"--max-events", "500",
	}
	cmd := exec.CommandContext(t.Context(), in.bridgeBin, args...)
	cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+in.controlEvidence)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func verifyPublishedCheckRun(t *testing.T, in localEvidenceExecutionInput, attemptID string, completion domain.Event, wantConclusion, stdout, stderr string) map[string]any {
	t.Helper()
	in.checks.mu.Lock()
	createdCount := len(in.checks.created)
	var createdRun, createBody map[string]any
	if createdCount != 0 {
		createdRun = in.checks.created[0]
		createBody = in.checks.createBodies[0]
	}
	in.checks.mu.Unlock()
	if createdCount != 1 {
		t.Fatalf("created check count=%d", createdCount)
	}
	if createdRun["name"] != "local/smart-ci" || createdRun["head_sha"] != in.headSHA || createdRun["external_id"] != "smart-local-ci:v1:"+in.createdJobID+":"+attemptID {
		t.Fatalf("created check run=%#v", createdRun)
	}
	eventDigest, _ := completion.Data["executor_digest"].(string)
	if createBody["status"] != "completed" || createBody["conclusion"] != wantConclusion || createBody["details_url"] != in.base+"/v1/telemetry/attempts/"+attemptID {
		t.Fatalf("created check body identity=%#v", createBody)
	}
	output, ok := createBody["output"].(map[string]any)
	if !ok {
		t.Fatalf("created check output missing: %#v", createBody)
	}
	text, _ := output["text"].(string)
	for _, required := range []string{in.headSHA, in.treeSHA, eventDigest, in.createdJobID, attemptID, in.systemID, in.poolID, in.profileID, "log_complete"} {
		if !strings.Contains(text, required) {
			t.Fatalf("check output omits exact evidence %q:\n%s", required, text)
		}
	}
	if in.scenario.executionTimeoutSec != 0 {
		expectedTimeout := fmt.Sprintf("<code>&#34;%d&#34;</code>", in.scenario.executionTimeoutSec)
		for _, required := range []string{"execution_timeout_sec", expectedTimeout} {
			if !strings.Contains(text, required) {
				t.Fatalf("check output omits exact timeout evidence %q:\n%s", required, text)
			}
		}
	}
	gitBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + in.gitToken))
	if strings.Contains(text, in.logMarker) || strings.Contains(text, in.checksToken) || strings.Contains(stdout+stderr, in.checksToken) || strings.Contains(text, in.gitToken) || strings.Contains(text, gitBasic) || strings.Contains(stdout+stderr, in.gitToken) || strings.Contains(stdout+stderr, gitBasic) {
		t.Fatalf("publisher output violates evidence boundary stdout=%q stderr=%q text=%q", redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(text, in.gitToken, in.checksToken))
	}
	return createdRun
}

func proveLocalEvidencePublisher(t *testing.T, in localEvidenceExecutionInput, attemptID string, completion domain.Event, wantConclusion string) map[string]any {
	t.Helper()
	deniedStatus, deniedBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/exclusive-leases/acquire", in.controlReader, `{"key":"worker:smart-ci-evidence:projection","holder_id":"read-only-denied","ttl_ms":1000}`, nil)
	if deniedStatus != http.StatusForbidden {
		t.Fatalf("read-only control token acquired worker lease status=%d body=%s", deniedStatus, deniedBody)
	}

	githubTokenFile := writeLocalEvidenceSecret(t, "github-token", in.checksToken)
	cursorFile := filepath.Join(t.TempDir(), "evidence-cursor")
	stdout, stderr, err := runLocalEvidencePublisher(t, in, githubTokenFile, cursorFile)
	if err != nil {
		t.Fatalf("publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
	}
	var report struct {
		Published     int  `json:"published"`
		TerminalError bool `json:"terminal_error"`
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode evidence report %q: %v", stdout, err)
	}
	if report.Published != 1 || report.TerminalError {
		t.Fatalf("evidence report=%+v output=%s", report, stdout)
	}
	createdRun := verifyPublishedCheckRun(t, in, attemptID, completion, wantConclusion, stdout, stderr)
	cursorRaw, err := os.ReadFile(cursorFile)
	if err != nil || strings.TrimSpace(string(cursorRaw)) == "" {
		t.Fatalf("evidence cursor missing or unreadable: %q err=%v", string(cursorRaw), err)
	}

	secondCursor := filepath.Join(t.TempDir(), "evidence-cursor-second")
	stdout, stderr, err = runLocalEvidencePublisher(t, in, githubTokenFile, secondCursor)
	if err != nil {
		t.Fatalf("second publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
	}
	in.checks.mu.Lock()
	createdCount, patchedCount := len(in.checks.created), len(in.checks.patched)
	in.checks.mu.Unlock()
	if createdCount != 1 || patchedCount != 1 {
		t.Fatalf("dedupe convergence created=%d patched=%d, want 1/1", createdCount, patchedCount)
	}

	stdout, stderr, err = runLocalEvidencePublisher(t, in, githubTokenFile, cursorFile)
	if err != nil {
		t.Fatalf("same-cursor publish-local-evidence failed: %v\nstderr=%s\nstdout=%s", err, redactLocalEvidenceSecretMaterial(stderr, in.gitToken, in.checksToken), redactLocalEvidenceSecretMaterial(stdout, in.gitToken, in.checksToken))
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode same-cursor evidence report %q: %v", stdout, err)
	}
	if report.Published != 0 || report.TerminalError {
		t.Fatalf("same-cursor evidence report=%+v output=%s", report, stdout)
	}
	in.checks.mu.Lock()
	createdCount, patchedCount = len(in.checks.created), len(in.checks.patched)
	in.checks.mu.Unlock()
	if createdCount != 1 || patchedCount != 1 {
		t.Fatalf("clean processed-event cursor repeated mutation created=%d patched=%d, want 1/1", createdCount, patchedCount)
	}
	return createdRun
}

func verifyConcurrencyReleaseAfterTerminal(t *testing.T, in localEvidenceExecutionInput, admittedJob domain.Job) {
	t.Helper()
	releaseInput := map[string]any{
		"tenant_id":       admittedJob.TenantID,
		"pool_id":         admittedJob.PoolID,
		"source_id":       admittedJob.SourceID,
		"profile_id":      admittedJob.ProfileID,
		"priority":        admittedJob.Priority,
		"trust_tier":      admittedJob.TrustTier,
		"handoff_mode":    admittedJob.HandoffMode,
		"estimated_units": admittedJob.EstimatedUnits,
		"idempotency_key": "concurrency-release-probe",
		"impact":          admittedJob.Impact,
	}
	releaseRaw, err := json.Marshal(releaseInput)
	if err != nil {
		t.Fatal(err)
	}
	releaseHeaders := http.Header{}
	releaseHeaders.Set("Idempotency-Key", "concurrency-release-"+in.createdJobID)
	status, releaseBody, _ := harness.Request(t, http.MethodPost, in.base+"/v1/control/jobs", in.controlWriter, string(releaseRaw), releaseHeaders)
	if status != http.StatusCreated {
		t.Fatalf("workflow concurrency admission after terminal release status=%d body=%s, want 201", status, releaseBody)
	}
}

func proveLocalEvidenceExecution(t *testing.T, in localEvidenceExecutionInput) {
	t.Helper()
	admittedJob := readAndVerifyAdmittedLocalJob(t, in)
	verifyLocalJobCanonicalImpact(t, in, admittedJob.Impact)
	proveLocalEvidenceAuthenticatedMaterialization(t, in.remoteBase, in.gitCAFile, in.gitToken, *admittedJob.Impact, in.caRequired, in.probeFile, in.probeContent)
	attemptID := runDerivedLocalEvidenceRunner(t, in)
	completion, wantConclusion := verifyLocalCompletionEvent(t, in, attemptID)
	createdRun := proveLocalEvidencePublisher(t, in, attemptID, completion, wantConclusion)
	proveLocalParityProjection(t, in, completion)
	verifyConcurrencyReleaseAfterTerminal(t, in, admittedJob)
	t.Logf("direct-source evidence proved repo=%s head=%s tree=%s workflow=%s job=%s exit=%d marker=%q conclusion=%s check=%s", in.repo, in.headSHA, in.treeSHA, in.scenario.workflowPath(), in.scenario.jobID(), in.expectedExitCode, in.logMarker, wantConclusion, createdRun["name"])
}

func proveLocalParityProjection(t *testing.T, in localEvidenceExecutionInput, completion domain.Event) {
	t.Helper()
	cohortPath := writeLocalEvidenceJSON(t, "parity-cohort.json", map[string]any{
		"schema_version":       "ci03-shadow-cohort/v2",
		"repo":                 in.repo,
		"workflow":             in.scenario.workflowPath(),
		"workflow_name":        "Local Evidence CI",
		"runner_labels":        []string{"chefgroep-ci-oci"},
		"minimum_events":       1,
		"minimum_comparisons":  1,
		"required_event_types": []string{in.scenario.eventType},
		"required_injections":  []string{"none"},
		"required_gates": []map[string]any{{
			"job":                    in.scenario.jobID(),
			"gate":                   in.scenario.jobID(),
			"fixture_duration_scale": 100,
		}},
		"required_checks_evidence": map[string]any{
			"type":                   "documented-required-checks",
			"source_repository":      in.repo,
			"source_sha":             in.headSHA,
			"path":                   "docs/evidence.md",
			"live_branch_protection": "not-verified",
		},
	})
	outputPath := filepath.Join(t.TempDir(), "orchestrator.jsonl")
	cmd := exec.CommandContext(t.Context(), in.bridgeBin,
		"project-parity-evidence",
		"--control-url", in.base,
		"--telemetry-url", in.base,
		"--cohort", cohortPath,
		"--output", outputPath,
		"--stability-min-runs", "2",
		"--window-start", completion.CreatedAt.Add(-time.Minute).UTC().Format(time.RFC3339Nano),
		"--window-end", completion.CreatedAt.Add(time.Minute).UTC().Format(time.RFC3339Nano),
	)
	cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+in.controlEvidence)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	var report struct {
		ScannedEvents      int            `json:"scanned_events"`
		CompletionEvents   int            `json:"completion_events"`
		ProjectedRecords   int            `json:"projected_records"`
		SkippedCompletions int            `json:"skipped_completions"`
		SkipReasons        map[string]int `json:"skip_reasons"`
		CostModel          string         `json:"cost_model"`
		WindowStart        string         `json:"window_start"`
		WindowEnd          string         `json:"window_end"`
		ArtifactMode       string         `json:"artifact_mode"`
		CacheState         string         `json:"cache_state"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode parity projection report %q: %v stderr=%s", stdout.String(), err, stderr.String())
	}
	if report.ScannedEvents == 0 || report.CompletionEvents == 0 || report.WindowStart == "" || report.WindowEnd == "" || report.CostModel != "runner_budget_seconds_microunits_v1" || report.ArtifactMode != "logs-only" || report.CacheState != "disabled" {
		t.Fatalf("parity projection report=%+v stderr=%s", report, stderr.String())
	}
	if runErr != nil {
		t.Fatalf("project-parity-evidence failed: %v\nstderr=%s\nstdout=%s", runErr, stderr.String(), stdout.String())
	}
	if report.ProjectedRecords != 1 || report.SkippedCompletions != 0 {
		t.Fatalf("parity projection report=%+v", report)
	}
	raw, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("parity JSONL lines=%d raw=%q", len(lines), raw)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("decode parity record: %v\n%s", err, lines[0])
	}
	wantRef := in.scenario.sourceEventRef
	if in.scenario.eventType == "pull_request" {
		wantRef = "refs/pull/" + strconv.Itoa(in.scenario.pullNumber) + "/merge"
	}
	wantEventID := "direct-src-v1:" + in.scenario.eventType + ":" + in.repo + ":" + wantRef + ":" + in.headSHA
	for field, want := range map[string]string{
		"event_id":      wantEventID,
		"repo":          in.repo,
		"ref":           wantRef,
		"head_sha":      in.headSHA,
		"workflow":      in.scenario.workflowPath(),
		"job":           in.scenario.jobID(),
		"gate":          in.scenario.jobID(),
		"event_type":    in.scenario.eventType,
		"injection":     "none",
		"cost_model":    "runner_budget_seconds_microunits_v1",
		"cache_state":   "disabled",
		"stability":     "unknown",
		"artifact_mode": "logs-only",
	} {
		if record[field] != want {
			t.Fatalf("parity record %s=%v want %q record=%v", field, record[field], want, record)
		}
	}
	artifacts, ok := record["artifact_hashes"].(map[string]any)
	if !ok || len(artifacts) != 0 {
		t.Fatalf("parity artifact_hashes=%v, want exact empty object", record["artifact_hashes"])
	}
	durationValue, ok := completion.Data["measured_duration_ms"].(float64)
	if !ok {
		t.Fatalf("completion measured duration missing: %+v", completion.Data)
	}
	durationMS := int64(durationValue)
	measuredUsageValue, ok := completion.Data["measured_usage"].(float64)
	if !ok {
		t.Fatalf("completion measured usage missing: %+v", completion.Data)
	}
	wantCostMicros := int64(measuredUsageValue) * 1000000
	if int64(record["duration_ms"].(float64)) != durationMS || int64(record["cost_micros"].(float64)) != wantCostMicros {
		t.Fatalf("parity duration/cost=%v/%v want duration %d and exact budget-second micro-units %d", record["duration_ms"], record["cost_micros"], durationMS, wantCostMicros)
	}
	if record["log_complete"] != completion.Data["log_complete"] {
		t.Fatalf("parity log_complete=%v completion=%v", record["log_complete"], completion.Data["log_complete"])
	}
	wantOutcome := "failure"
	switch completion.Data["outcome_class"] {
	case string(domain.OutcomeClassPassed):
		wantOutcome = "success"
	case string(domain.OutcomeClassTimedOut):
		wantOutcome = "timed_out"
	case string(domain.OutcomeClassSkipped), string(domain.OutcomeClassCancelled), string(domain.OutcomeClassSuperseded):
		wantOutcome = "cancelled"
	}
	if record["outcome"] != wantOutcome || record["outcome_class"] != completion.Data["outcome_class"] {
		t.Fatalf("parity outcome=%v/%v completion outcome=%v", record["outcome"], record["outcome_class"], completion.Data["outcome_class"])
	}
}

func proveLocalEvidenceAuthenticatedMaterialization(t *testing.T, remoteBase, caFile, gitToken string, impact domain.JobImpact, caRequired bool, probeFile, probeContent string) {
	t.Helper()
	workspaceRoot := filepath.Join(t.TempDir(), "materialize-probes")
	newMaterializer := func(token, caPath string) *smartruntime.ExactRepoMaterializer {
		t.Helper()
		materializer, err := smartruntime.NewExactRepoMaterializer(smartruntime.ExactRepoMaterializerConfig{
			WorkspaceRoot:      workspaceRoot,
			RemoteBase:         remoteBase,
			GitToken:           token,
			GitCAFile:          caPath,
			MaterializeTimeout: 15 * time.Second,
		})
		if err != nil {
			t.Fatalf("authenticated materializer config: %v", err)
		}
		return materializer
	}
	assertWorkspaceEmpty := func() {
		t.Helper()
		entries, err := os.ReadDir(workspaceRoot)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("failed authenticated materialization leaked workspace entries=%v", entries)
		}
	}
	for _, token := range []string{"", "wrong-git-token"} {
		checkout, err := newMaterializer(token, caFile).Materialize(t.Context(), "att_auth_negative", impact)
		if err == nil {
			_ = checkout.Cleanup()
			t.Fatal("missing or wrong git token materialized a private HTTPS repository")
		}
		assertWorkspaceEmpty()
	}
	if caRequired {
		checkout, err := newMaterializer(gitToken, "").Materialize(t.Context(), "att_auth_no_ca", impact)
		if err == nil {
			_ = checkout.Cleanup()
			t.Fatal("private HTTPS materialization trusted the fixture without the explicit CA bundle")
		}
		assertWorkspaceEmpty()
	}

	checkout, err := newMaterializer(gitToken, caFile).Materialize(t.Context(), "att_auth_positive", impact)
	if err != nil {
		t.Fatalf("authenticated HTTPS materialization failed: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(checkout.Dir, probeFile))
	if err != nil {
		t.Fatal(err)
	}
	if probeContent != "" {
		if string(content) != probeContent {
			t.Fatalf("authenticated checkout content=%q", content)
		}
	} else if len(content) == 0 {
		t.Fatalf("authenticated checkout probe %s is empty", probeFile)
	}
	configRaw, err := os.ReadFile(filepath.Join(checkout.Dir, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + gitToken))
	if strings.Contains(string(configRaw), gitToken) || strings.Contains(string(configRaw), basic) || strings.Contains(string(configRaw), "extraheader") {
		t.Fatalf("git credential material persisted in checkout config:\n%s", configRaw)
	}
	if err := checkout.Cleanup(); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceEmpty()
}

func contextWithLocalEvidenceTimeout(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), 120*time.Second)
}
