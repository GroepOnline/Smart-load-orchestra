//go:build integration

package node

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestLocalDiscoveryPollingLoopConvergesEndToEnd(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "poll-discovery-resolver-token"
	const checksToken = "poll-discovery-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ntest \"${CHEF_AUTH_TOKEN+x}\" != x || exit 23\ncat "+discoveryPath+"\nprintf 'hidden-discovery-stderr\\n' >&2\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	runPoll := func(maxCycles string) (string, string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", maxCycles,
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		combined := stdout.String() + stderr.String()
		if strings.Contains(combined, resolverToken) || strings.Contains(combined, "hidden-discovery-stderr") {
			t.Fatalf("poll-discovery output leaks credential or command stderr stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String(), runErr
	}
	stdout, _, err := runPoll("2")
	if err != nil {
		t.Fatalf("poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
	}
	type pollCycle struct {
		Cycle     int                          `json:"cycle"`
		Result    string                       `json:"result"`
		Admission localEvidenceDiscoveryReport `json:"admission"`
	}
	cycles := make([]pollCycle, 0, len(lines))
	for _, line := range lines {
		var cycle pollCycle
		if err := json.Unmarshal([]byte(line), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", line, err)
		}
		if cycle.Result != "completed" || len(cycle.Admission.Items) != 1 || len(cycle.Admission.Items[0].Admissions) != 1 {
			t.Fatalf("poll cycle=%+v", cycle)
		}
		cycles = append(cycles, cycle)
	}
	first := cycles[0].Admission.Items[0].Admissions[0]
	second := cycles[1].Admission.Items[0].Admissions[0]
	if first.ControlJobID == "" || second.ControlJobID != first.ControlJobID || first.IdempotencyKey != second.IdempotencyKey {
		t.Fatalf("polling cycles did not converge: first=%+v second=%+v", first, second)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("polling loop created %d control-plane jobs", count)
	}

	changedHeadSHA := strings.Repeat("a", 40)
	changedTreeSHA := strings.Repeat("b", 40)
	githubState.mu.Lock()
	githubState.refs["refs/heads/"+scenario.branch] = changedHeadSHA
	githubState.commits[changedHeadSHA] = fakeGitHubCommit{treeSHA: changedTreeSHA}
	githubState.mu.Unlock()
	githubState.setFileAtCommit(changedHeadSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	changedDiscoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, changedHeadSHA, changedTreeSHA)
	changedDiscovery, err := os.ReadFile(changedDiscoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, changedDiscovery, 0o600); err != nil {
		t.Fatal(err)
	}
	changedStdout, _, changedErr := runPoll("1")
	if changedErr != nil {
		t.Fatalf("changed-head poll-discovery failed: %v\nstdout=%s", changedErr, changedStdout)
	}
	changedLines := strings.Split(strings.TrimSpace(changedStdout), "\n")
	if len(changedLines) != 1 {
		t.Fatalf("changed-head poll-discovery lines=%d stdout=%s", len(changedLines), changedStdout)
	}
	var changedCycle pollCycle
	if err := json.Unmarshal([]byte(changedLines[0]), &changedCycle); err != nil {
		t.Fatalf("decode changed-head poll cycle: %v", err)
	}
	if changedCycle.Result != "completed" || len(changedCycle.Admission.Items) != 1 || len(changedCycle.Admission.Items[0].Admissions) != 1 {
		t.Fatalf("changed-head poll cycle=%+v", changedCycle)
	}
	changed := changedCycle.Admission.Items[0].Admissions[0]
	if changed.ControlJobID == "" || changed.ControlJobID == first.ControlJobID || changed.HTTPStatus != http.StatusCreated || changed.AdmissionReason != "admission_posted" || changed.IdempotencyKey == first.IdempotencyKey {
		t.Fatalf("changed head was not admitted as a separate pending workflow occupant: first=%+v changed=%+v", first, changed)
	}
	firstStatus, firstBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+first.ControlJobID, controlReader, "", nil)
	if firstStatus != http.StatusOK {
		t.Fatalf("read first holder status=%d body=%s", firstStatus, firstBody)
	}
	var firstJob struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(firstBody, &firstJob); err != nil {
		t.Fatalf("decode first holder: %v", err)
	}
	if firstJob.State == string(domain.JobCancelled) {
		t.Fatalf("cancel-in-progress=false changed head cancelled the active holder: %+v", firstJob)
	}
	changedStatus, changedBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+changed.ControlJobID, controlReader, "", nil)
	if changedStatus != http.StatusOK {
		t.Fatalf("read changed pending job status=%d body=%s", changedStatus, changedBody)
	}
	var changedJob struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(changedBody, &changedJob); err != nil {
		t.Fatalf("decode changed pending job: %v", err)
	}
	if changedJob.State != string(domain.JobQueued) {
		t.Fatalf("changed head state=%q, want queued pending occupant", changedJob.State)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 2 {
		t.Fatalf("changed-head polling loop created %d control-plane jobs, want holder plus pending replacement", count)
	}
}

func TestLocalDiscoveryPollingPullRequestStaleHeadSupersedesExactOccupantEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "poll-stale-head-resolver-token"
	const checksToken = "poll-stale-head-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ncat "+discoveryPath+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	runPoll := func() (string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", "1",
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if strings.Contains(stdout.String()+stderr.String(), resolverToken) {
			t.Fatalf("poll-discovery output leaks resolver credential stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), runErr
	}
	decodeAdmission := func(stdout string) (string, string) {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(stdout), "\n")
		if len(lines) != 1 {
			t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
		}
		var cycle struct {
			Result    string                       `json:"result"`
			Admission localEvidenceDiscoveryReport `json:"admission"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", lines[0], err)
		}
		if cycle.Result != "completed" || len(cycle.Admission.Items) != 1 || len(cycle.Admission.Items[0].Admissions) != 1 {
			t.Fatalf("poll cycle=%+v", cycle)
		}
		admission := cycle.Admission.Items[0].Admissions[0]
		if admission.ControlJobID == "" || admission.HTTPStatus != http.StatusCreated || admission.AdmissionReason != "admission_posted" {
			t.Fatalf("admission=%+v", admission)
		}
		return admission.ControlJobID, admission.IdempotencyKey
	}
	readJob := func(jobID string) domain.Job {
		t.Helper()
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, controlReader, "", nil)
		if status != http.StatusOK {
			t.Fatalf("read job %s status=%d body=%s", jobID, status, body)
		}
		var job domain.Job
		if err := json.Unmarshal(body, &job); err != nil {
			t.Fatalf("decode job %s: %v\n%s", jobID, err, body)
		}
		return job
	}

	stdout, err := runPoll()
	if err != nil {
		t.Fatalf("initial poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	firstJobID, firstKey := decodeAdmission(stdout)
	firstJob := readJob(firstJobID)
	if firstJob.Impact == nil || firstJob.Impact.HeadSHA != fakePullMergeSHA || firstJob.Impact.TreeSHA != fakePullMergeTreeSHA {
		t.Fatalf("initial impact=%+v", firstJob.Impact)
	}

	changedHeadSHA := strings.Repeat("a", 40)
	changedTreeSHA := strings.Repeat("b", 40)
	changedMergeSHA := strings.Repeat("c", 40)
	changedMergeTreeSHA := strings.Repeat("d", 40)
	githubState.setRefCommit("refs/heads/"+scenario.branch, changedHeadSHA, changedTreeSHA, nil)
	githubState.setPullMerge(scenario.pullNumber, changedMergeSHA, changedMergeTreeSHA, fakePullBaseSHA, changedHeadSHA)
	githubState.setFileAtCommit(changedHeadSHA, workflowFile)
	githubState.setFileAtCommit(changedMergeSHA, workflowFile)
	changedDiscoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, changedHeadSHA, changedTreeSHA, fakePullBaseSHA)
	changedDiscovery, err := os.ReadFile(changedDiscoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, changedDiscovery, 0o600); err != nil {
		t.Fatal(err)
	}

	stdout, err = runPoll()
	if err != nil {
		t.Fatalf("stale-head poll-discovery failed: %v\nstdout=%s", err, stdout)
	}
	replacementJobID, replacementKey := decodeAdmission(stdout)
	if replacementJobID == firstJobID || replacementKey == firstKey {
		t.Fatalf("stale head did not produce a distinct exact admission first=%q/%q replacement=%q/%q", firstJobID, firstKey, replacementJobID, replacementKey)
	}
	firstAfter := readJob(firstJobID)
	if firstAfter.State != domain.JobCancelled {
		t.Fatalf("stale first job state=%q, want cancelled", firstAfter.State)
	}
	replacement := readJob(replacementJobID)
	if replacement.State != domain.JobQueued && replacement.State != domain.JobDispatching {
		t.Fatalf("replacement state=%q, want active queued/dispatching occupancy", replacement.State)
	}
	if replacement.Impact == nil || replacement.Impact.HeadSHA != changedMergeSHA || replacement.Impact.TreeSHA != changedMergeTreeSHA || replacement.Impact.RepositoryID != localEvidenceRepositoryID {
		t.Fatalf("replacement impact=%+v", replacement.Impact)
	}
	if replacement.Impact.SourceEvent == nil || replacement.Impact.SourceEvent.PullNumber != scenario.pullNumber || replacement.Impact.SourceEvent.Concurrency == nil || !replacement.Impact.SourceEvent.Concurrency.CancelInProgress {
		t.Fatalf("replacement source event=%+v", replacement.Impact.SourceEvent)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 2 {
		t.Fatalf("stale-head polling created %d control-plane jobs, want cancelled predecessor plus replacement", count)
	}
}

func TestLocalDiscoveryPollingReconcilesAbsentPullRequestEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "poll-reconcile-resolver-token"
	const checksToken = "poll-reconcile-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	discoveryCommand := filepath.Join(t.TempDir(), "discovery-command")
	if err := os.WriteFile(discoveryCommand, []byte("#!/bin/sh\ncat "+discoveryPath+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	runPoll := func() (string, string, error) {
		cmd := exec.CommandContext(t.Context(), bridgeBin,
			"poll-discovery",
			"--policy", policyPath,
			"--discovery-command", discoveryCommand,
			"--github-api-url", github.URL,
			"--github-token-file", resolverTokenFile,
			"--route-inventory", routeInventoryPath,
			"--classifier-command", classifierPath,
			"--endpoint", base,
			"--interval", "1ms",
			"--discovery-timeout", "2s",
			"--control-timeout", scenario.discoveryControlTimeout(),
			"--max-cycles", "1",
			"--max-consecutive-failures", "1",
		)
		cmd.Env = append(os.Environ(), "CHEF_AUTH_TOKEN="+controlWriter)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if strings.Contains(stdout.String()+stderr.String(), resolverToken) {
			t.Fatalf("poll-discovery output leaks resolver credential stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String(), runErr
	}
	decodeCycle := func(stdout string) localEvidenceDiscoveryReport {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(stdout), "\n")
		if len(lines) != 1 {
			t.Fatalf("poll-discovery lines=%d stdout=%s", len(lines), stdout)
		}
		var cycle struct {
			Result    string                       `json:"result"`
			Admission localEvidenceDiscoveryReport `json:"admission"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &cycle); err != nil {
			t.Fatalf("decode poll cycle %q: %v", lines[0], err)
		}
		if cycle.Result != "completed" {
			t.Fatalf("poll cycle result=%q admission=%+v", cycle.Result, cycle.Admission)
		}
		return cycle.Admission
	}

	stdout, stderr, err := runPoll()
	if err != nil {
		t.Fatalf("initial poll-discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	initial := decodeCycle(stdout)
	if initial.CandidatesSeen != 1 || initial.CandidatesEligible != 1 || len(initial.Items) != 1 || len(initial.Items[0].Admissions) != 1 {
		t.Fatalf("initial admission=%+v", initial)
	}
	jobID := initial.Items[0].Admissions[0].ControlJobID
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		t.Fatalf("initial job id %q invalid: %v", jobID, err)
	}
	if initial.Reconciliation == nil || initial.Reconciliation.Matched != 0 || initial.Reconciliation.Cancelled != 0 {
		t.Fatalf("initial reconciliation=%+v", initial.Reconciliation)
	}

	raw, err := os.ReadFile(discoveryPath)
	if err != nil {
		t.Fatal(err)
	}
	var emptyReport map[string]any
	if err := json.Unmarshal(raw, &emptyReport); err != nil {
		t.Fatal(err)
	}
	repositories, ok := emptyReport["repositories"].([]any)
	if !ok || len(repositories) != 1 {
		t.Fatalf("discovery repositories shape=%T %v", emptyReport["repositories"], emptyReport["repositories"])
	}
	repository, ok := repositories[0].(map[string]any)
	if !ok {
		t.Fatalf("discovery repository shape=%T", repositories[0])
	}
	repository["candidates"] = []any{}
	emptyReport["source_candidates"] = 0
	raw, err = json.Marshal(emptyReport)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(discoveryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, err = runPoll()
	if err != nil {
		t.Fatalf("absence poll-discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	absence := decodeCycle(stdout)
	if absence.CandidatesSeen != 0 || len(absence.Items) != 0 {
		t.Fatalf("absence admission=%+v", absence)
	}
	reconciliation := absence.Reconciliation
	if reconciliation == nil || reconciliation.Scanned != 1 || reconciliation.Matched != 1 || reconciliation.Cancelled != 1 || len(reconciliation.Items) != 1 {
		t.Fatalf("absence reconciliation=%+v admission=%+v", reconciliation, absence)
	}
	item := reconciliation.Items[0]
	if item.JobID != jobID || item.RepositoryID != localEvidenceRepositoryID || item.PullNumber != scenario.pullNumber || item.Reason != "absent_from_complete_discovery" || item.Result != "cancelled" {
		t.Fatalf("reconciliation item=%+v want job %q", item, jobID)
	}
	status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, controlReader, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read reconciled job status=%d body=%s", status, body)
	}
	var job struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(body, &job); err != nil {
		t.Fatalf("decode reconciled job: %v\n%s", err, body)
	}
	if job.State != string(domain.JobCancelled) {
		t.Fatalf("reconciled job state=%q, want cancelled", job.State)
	}
}

func TestLocalDiscoveryWorkflowFilterNeedsExactDiffEvidence(t *testing.T) {
	scenario := localEvidencePushScenario()
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, _, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control")
	controlReader := harness.ControlToken(t, key, jwks.URL, "control:read")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")

	repo := "GroepOnline/private-evidence"
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}
	headSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	trigger := "on:\n  push:\n    branches: [main]\n    paths:\n      - checked.txt"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-filter-resolver-token"
	const checksToken = "discovery-filter-checks-token"
	github, _ := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err == nil {
		t.Fatalf("paths-filtered discovery without exact diff evidence unexpectedly succeeded stdout=%s stderr=%s", stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if admission.AdmissionReason != "workflow_filter_binding_unverified" || admission.ControlJobID != "" {
		t.Fatalf("paths-filtered discovery was not fail-closed: %+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("paths-filtered discovery created %d control-plane jobs", count)
	}
}
