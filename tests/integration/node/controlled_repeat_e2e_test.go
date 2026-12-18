//go:build integration

package node

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func controlledRepeatIntegrationImpact(scenario localEvidenceScenario, repo, headSHA, treeSHA, workflowBlobSHA string) *domain.JobImpact {
	group := "chefgroep-ci-ephemeral"
	timeout := int64(30)
	return &domain.JobImpact{
		WorkloadID:          repo + ":" + scenario.jobID(),
		WorkloadVersion:     "1",
		Repo:                repo,
		RepositoryID:        1001,
		HeadSHA:             headSHA,
		CurrentHeadSHA:      headSHA,
		FreshnessRef:        "refs/heads/" + scenario.branch,
		TreeSHA:             treeSHA,
		Command:             `printf 'controlled-repeat-measurement\n'`,
		LockfileDigest:      "sha256:" + strings.Repeat("c", 64),
		Platform:            goruntime.GOOS + "/" + goruntime.GOARCH,
		PolicyDigest:        "sha256:" + strings.Repeat("d", 64),
		ScanFreshnessSec:    3600,
		ExecutionTimeoutSec: &timeout,
		ScannedAt:           time.Now().UTC(),
		DependencyClosure:   []domain.ImpactDependency{},
		UnknownChanges:      true,
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:                   scenario.eventType,
			Ref:                         scenario.sourceEventRef,
			WorkflowPath:                scenario.workflowPath(),
			WorkflowJobID:               scenario.jobID(),
			WorkflowBlobSHA:             workflowBlobSHA,
			TriggerEvents:               []string{scenario.eventType},
			ExecutionSemantics:          scenario.executionSemantics,
			SelectorState:               "STATIC",
			Selectors:                   []domain.ImpactWorkflowSelector{{Group: &group, Labels: []string{"chefgroep-ci-oci"}}},
			TargetUntrustedEphemeral:    true,
			Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
			Concurrency:                 &domain.ImpactWorkflowConcurrency{Group: "local-evidence-" + scenario.sourceEventRef, CancelInProgress: false},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    time.Now().UTC(),
		},
	}
}

func runControlledRepeatIntegrationJob(t *testing.T, runnerBin, base, controlReader, jobID, systemID, remoteBase, gitCAFile, gitToken, nodeToken string) domain.Event {
	t.Helper()
	attemptID := offeredAttemptIDForJob(t, base, controlReader, jobID)
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	runner := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--derive-job-command", "--node-endpoints", base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "15000", "--running-lease-ttl-ms", "15000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", workspaceRoot, "--git-base-url", remoteBase, "--git-ca-file", gitCAFile, "--repo-materialize-timeout-ms", "10000", "--toolchain-probe-timeout-ms", "10000", "--exec-env-allow", "PATH",
	)
	out, err := runner.CombinedOutput()
	if err != nil {
		t.Fatalf("controlled-repeat chef-runner err=%v out=%s", err, redactLocalEvidenceSecretMaterial(string(out), gitToken))
	}
	if !strings.Contains(string(out), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(string(out), `"exit_code":0`) || !strings.Contains(string(out), `"ok":true`) {
		t.Fatalf("runner output does not prove attempt %q success: %s", attemptID, redactLocalEvidenceSecretMaterial(string(out), gitToken))
	}
	_ = waitForAttemptLog(t, base, controlReader, attemptID, "controlled-repeat-measurement")
	completion := waitForLocalCompletionEvent(t, base, controlReader, attemptID)
	if completion.Data["job_id"] != jobID || completion.Data["state"] != string(domain.AttemptSucceeded) || completion.Data["outcome_class"] != string(domain.OutcomeClassPassed) {
		t.Fatalf("controlled-repeat completion for job %q=%+v", jobID, completion.Data)
	}
	if _, ok := completion.Data["measured_duration_ms"].(float64); !ok {
		t.Fatalf("controlled-repeat completion misses measured duration: %+v", completion.Data)
	}
	if complete, ok := completion.Data["log_complete"].(bool); !ok || !complete {
		t.Fatalf("controlled-repeat completion misses exact complete logs: %+v", completion.Data)
	}
	return completion
}

// TestControlledRepeatShadowMeasurementEndToEnd proves the explicit operator
// measurement admission path creates an exact second execution of the same
// canonical impact in shadow mode and that parity projection can consequently
// classify stability instead of remaining structurally unknown.
func TestControlledRepeatShadowMeasurementEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := harness.StartValkey(t)
	harness.ActivateDrainedJobConcurrencyIdentityCutover(t, valkeyAddr)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithTimingAndNodeMode(t, valkeyAddr, 15000, 15000, "22.23.2", domain.DispatchShadow)
	const gitToken = "controlled-repeat-git-token"
	brokerURL, brokerSecret := startFakeGitHubAppBroker(t, gitToken)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "15000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "15000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
		"CHEF_GITHUB_API_BASE_URL":   brokerURL,
		"CHEF_TEST_GH_APP_SECRET":    brokerSecret,
		"CHEF_CREDENTIAL_LEDGER_KEY": "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20",
	})
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	controlOperator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	controlEvidence := harness.ControlToken(t, key, jwks.URL, "control:read control:lease:worker")
	fixture := createLocalEvidenceGitRemote(t, scenario, gitToken)
	remoteBase, repo, gitCAFile := fixture.remoteBase, fixture.repo, fixture.caFile
	impact := controlledRepeatIntegrationImpact(scenario, repo, fixture.headSHA, fixture.treeSHA, fixture.workflowBlobSHA)
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("controlled-repeat fixture impact invalid: %v", err)
	}

	admissionInput := map[string]any{
		"tenant_id":       "m4-integration",
		"pool_id":         poolID,
		"source_id":       sourceID,
		"profile_id":      profileID,
		"priority":        int64(50),
		"trust_tier":      "trusted",
		"handoff_mode":    string(domain.HandoffJITEphemeral),
		"estimated_units": int64(1),
		"idempotency_key": "controlled-repeat-source",
		"impact":          impact,
	}
	raw, err := json.Marshal(admissionInput)
	if err != nil {
		t.Fatal(err)
	}
	headers := http.Header{}
	headers.Set("Idempotency-Key", "controlled-repeat-source")
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", controlWriter, string(raw), headers)
	if status != http.StatusCreated {
		t.Fatalf("controlled-repeat source admission status=%d body=%s", status, body)
	}
	var sourceJob domain.Job
	if err := json.Unmarshal(body, &sourceJob); err != nil {
		t.Fatalf("decode controlled-repeat source job: %v\n%s", err, body)
	}
	if err := domain.ValidateEntityID(domain.KindJob, sourceJob.ID); err != nil {
		t.Fatalf("controlled-repeat source job id invalid: %v", err)
	}

	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	firstCompletion := runControlledRepeatIntegrationJob(t, runnerBin, base, controlReader, sourceJob.ID, systemID, remoteBase, gitCAFile, gitToken, nodeToken)

	ctx, cancel := contextWithLocalEvidenceTimeout(t)
	defer cancel()
	type controlledRepeatExecutionReport struct {
		SourceJobID     string `json:"source_job_id"`
		ControlDispatch string `json:"control_dispatch_mode"`
		ControlDedupe   string `json:"control_dedupe_policy"`
		CreatedRepeats  int    `json:"created_repeats"`
		ImpactIdentity  string `json:"impact_identity"`
		TerminalError   string `json:"terminal_error"`
		Results         []struct {
			JobID               string `json:"job_id"`
			AdmissionReason     string `json:"admission_reason"`
			ImpactIdentityMatch bool   `json:"impact_identity_match"`
		} `json:"results"`
	}
	runRepeatMeasurement := func() controlledRepeatExecutionReport {
		t.Helper()
		repeat := exec.CommandContext(ctx, bridgeBin,
			"repeat-shadow-measurement",
			"--control-url", base,
			"--job-id", sourceJob.ID,
			"--measurement-id", "local-proof",
			"--repeats", "1",
		)
		repeat.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlOperator)
		var repeatOut, repeatErr bytes.Buffer
		repeat.Stdout = &repeatOut
		repeat.Stderr = &repeatErr
		if err := repeat.Run(); err != nil {
			t.Fatalf("repeat-shadow-measurement failed: %v\nstderr=%s\nstdout=%s", err, repeatErr.String(), repeatOut.String())
		}
		var report controlledRepeatExecutionReport
		if err := json.Unmarshal(repeatOut.Bytes(), &report); err != nil {
			t.Fatalf("decode repeat report %q: %v", repeatOut.String(), err)
		}
		if report.SourceJobID != sourceJob.ID || report.ControlDispatch != "shadow" || report.ControlDedupe != "none" || report.CreatedRepeats != 1 || report.TerminalError != "" || len(report.Results) != 1 {
			t.Fatalf("repeat report=%+v stdout=%s", report, repeatOut.String())
		}
		return report
	}
	repeatReport := runRepeatMeasurement()
	if converged := runRepeatMeasurement(); converged.Results[0].JobID != repeatReport.Results[0].JobID {
		t.Fatalf("repeat measurement retry did not converge on the same job: first=%+v second=%+v", repeatReport.Results[0], converged.Results[0])
	}
	repeatResult := repeatReport.Results[0]
	if repeatResult.JobID == "" || repeatResult.JobID == sourceJob.ID || !repeatResult.ImpactIdentityMatch || repeatResult.AdmissionReason != "admission_posted" {
		t.Fatalf("repeat result=%+v", repeatResult)
	}
	if repeatReport.ImpactIdentity == "" || repeatReport.ImpactIdentity != sourceJob.ImpactIdentitySHA256() {
		t.Fatalf("repeat impact identity=%q source=%q", repeatReport.ImpactIdentity, sourceJob.ImpactIdentitySHA256())
	}
	secondCompletion := runControlledRepeatIntegrationJob(t, runnerBin, base, controlReader, repeatResult.JobID, systemID, remoteBase, gitCAFile, gitToken, nodeToken)

	cohortPath := writeLocalEvidenceJSON(t, "controlled-repeat-cohort.json", map[string]any{
		"schema_version":       "ci03-shadow-cohort/v2",
		"repo":                 repo,
		"workflow":             scenario.workflowPath(),
		"workflow_name":        "local-evidence",
		"runner_labels":        []string{"chefgroep-ci-oci"},
		"minimum_events":       1,
		"minimum_comparisons":  1,
		"required_event_types": []string{"push"},
		"required_injections":  []string{"none"},
		"required_gates": []map[string]any{{
			"job":                    scenario.jobID(),
			"gate":                   scenario.jobID(),
			"fixture_duration_scale": 100,
		}},
		"required_checks_evidence": map[string]any{
			"type":                   "documented-required-checks",
			"source_repository":      repo,
			"source_sha":             fixture.headSHA,
			"path":                   "docs/evidence.md",
			"live_branch_protection": "not-verified",
		},
	})
	outputPath := filepath.Join(t.TempDir(), "controlled-repeat-orchestrator.jsonl")
	project := exec.CommandContext(ctx, bridgeBin,
		"project-parity-evidence",
		"--control-url", base,
		"--telemetry-url", base,
		"--cohort", cohortPath,
		"--output", outputPath,
		"--stability-min-runs", "2",
		"--window-start", firstCompletion.CreatedAt.Add(-time.Minute).UTC().Format(time.RFC3339Nano),
		"--window-end", secondCompletion.CreatedAt.Add(time.Minute).UTC().Format(time.RFC3339Nano),
	)
	project.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlEvidence)
	var projectOut, projectErr bytes.Buffer
	project.Stdout = &projectOut
	project.Stderr = &projectErr
	if err := project.Run(); err != nil {
		t.Fatalf("project-parity-evidence failed: %v\nstderr=%s\nstdout=%s", err, projectErr.String(), projectOut.String())
	}
	var projectReport struct {
		CompletionEvents   int `json:"completion_events"`
		ProjectedRecords   int `json:"projected_records"`
		SkippedCompletions int `json:"skipped_completions"`
	}
	if err := json.Unmarshal(projectOut.Bytes(), &projectReport); err != nil {
		t.Fatalf("decode projection report %q: %v", projectOut.String(), err)
	}
	if projectReport.CompletionEvents < 2 || projectReport.ProjectedRecords != 1 || projectReport.SkippedCompletions != 0 {
		t.Fatalf("projection report=%+v stdout=%s", projectReport, projectOut.String())
	}
	rawProjection, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawProjection)), "\n")
	if len(lines) != 1 {
		t.Fatalf("controlled-repeat JSONL lines=%d raw=%q", len(lines), rawProjection)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("decode controlled-repeat parity record: %v\n%s", err, lines[0])
	}
	if record["stability"] != "stable" || record["outcome"] != "success" || record["outcome_class"] != string(domain.OutcomeClassPassed) || record["log_complete"] != true {
		t.Fatalf("controlled-repeat parity record=%v", record)
	}
	if record["event_id"] != "direct-src-v1:push:"+repo+":"+scenario.sourceEventRef+":"+fixture.headSHA || record["artifact_mode"] != "logs-only" || record["cache_state"] != "disabled" || record["injection"] != "none" {
		t.Fatalf("controlled-repeat parity identity/mode=%v", record)
	}
	if got := int64(record["cost_micros"].(float64)); got <= 0 {
		t.Fatalf("controlled-repeat parity cost_micros=%d, want positive exact budget evidence", got)
	}
	if got := int64(record["duration_ms"].(float64)); got <= 0 {
		t.Fatalf("controlled-repeat parity duration_ms=%d, want positive measured evidence", got)
	}
	if got := int64(record["cost_micros"].(float64)); got%1000000 != 0 {
		t.Fatalf("controlled-repeat parity cost_micros is not whole-second microunits: %v", record["cost_micros"])
	}
	t.Logf("controlled repeat shadow measurement stable source=%s repeat=%s event=%s", sourceJob.ID, repeatResult.JobID, record["event_id"])
}
