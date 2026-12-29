//go:build integration

package node

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestLocalDirectSourceWorkflowCommandBindingFailClosed(t *testing.T) {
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
	initialContent := localEvidenceWorkflowYAML(scenario)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "binding-resolver-token"
	const checksToken = "binding-checks-token"
	const webhookSecret = "binding-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	cases := []struct {
		name    string
		content []byte
	}{
		{name: "selector command missing", content: localEvidenceWorkflowBindingVariant(scenario, "echo different-command", "")},
		{name: "duplicate portable command", content: localEvidenceWorkflowBindingVariant(scenario, scenario.executionCommand(), "      - run: >-\n          "+scenario.executionCommand()+"\n")},
		{name: "unsupported step modifiers", content: localEvidenceWorkflowBindingVariant(scenario, scenario.executionCommand(), "        continue-on-error: true\n")},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blobSHA := localEvidenceGitBlobSHA(tc.content)
			setFakeWorkflowFile(githubState, scenario, fakeGitHubFile{path: scenario.workflowPath(), sha: blobSHA, content: tc.content})
			rewriteLocalEvidenceClassifierBlob(t, classifierPath, previousSHA, blobSHA)
			previousSHA = blobSHA
			payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA)
			status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "workflow-binding-invalid-"+strconv.Itoa(i), payload)
			if status != http.StatusAccepted {
				t.Fatalf("status=%d body=%s", status, body)
			}
			var response struct {
				Result          string `json:"result"`
				AdmissionReason string `json:"admission_reason"`
			}
			if err := json.Unmarshal(body, &response); err != nil {
				t.Fatalf("decode ingress response: %v\n%s", err, body)
			}
			if response.Result != "skipped" || response.AdmissionReason != "workflow_command_binding_invalid" {
				t.Fatalf("response=%+v body=%s", response, body)
			}
			status, listBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/jobs", controlReader, "", nil)
			if status != http.StatusOK {
				t.Fatalf("list jobs status=%d body=%s", status, listBody)
			}
			var page struct {
				Items []domain.Job `json:"items"`
			}
			if err := json.Unmarshal(listBody, &page); err != nil {
				t.Fatalf("decode jobs: %v\n%s", err, listBody)
			}
			if len(page.Items) != 0 {
				t.Fatalf("invalid workflow binding created control-plane jobs: %#v", page.Items)
			}
		})
	}
}

func assertLocalEvidenceWorkflowFilterRejected(t *testing.T, scenario localEvidenceScenario, githubState *fakeGitHubAPI, classifierPath, webhookURL, webhookSecret, eventType, deliveryID, trigger string, payload []byte, base, controlReader string, previousSHA string, wantJobs int) string {
	t.Helper()
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	blobSHA := localEvidenceGitBlobSHA(content)
	setFakeWorkflowFile(githubState, scenario, fakeGitHubFile{path: scenario.workflowPath(), sha: blobSHA, content: content})
	rewriteLocalEvidenceClassifierBlob(t, classifierPath, previousSHA, blobSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, eventType, deliveryID, payload)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", status, body)
	}
	var response struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode ingress response: %v\n%s", err, body)
	}
	if response.Result != "skipped" || response.AdmissionReason != "workflow_filter_binding_invalid" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != wantJobs {
		t.Fatalf("invalid workflow filter created wrong control-plane job count: count=%d want=%d", count, wantJobs)
	}
	return blobSHA
}

func TestLocalDirectSourceWorkflowFilterBinding(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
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
	initialTrigger := "on:\n  pull_request:\n    types: [opened, synchronize]\n    branches: [main]\n    paths:\n      - checked.txt"
	initialContent := localEvidenceWorkflowYAMLWithTrigger(scenario, initialTrigger)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "filter-resolver-token"
	const checksToken = "filter-checks-token"
	const webhookSecret = "filter-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	if scenario.eventType == "pull_request" {
		configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	}
	githubState.setCompareFiles(strings.Repeat("3", 40), headSHA, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "workflow-filter-positive", payload)
	if status != http.StatusOK {
		t.Fatalf("positive filter admission status=%d body=%s", status, body)
	}
	var positive struct {
		Result  string `json:"result"`
		Results []struct {
			Posted       bool   `json:"posted"`
			ControlJobID string `json:"control_job_id"`
		} `json:"results"`
	}
	if err := json.Unmarshal(body, &positive); err != nil {
		t.Fatalf("decode positive response: %v\n%s", err, body)
	}
	if positive.Result != "admitted" || len(positive.Results) != 1 || !positive.Results[0].Posted || positive.Results[0].ControlJobID == "" {
		t.Fatalf("positive filter response=%+v body=%s", positive, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("positive filter created %d jobs, want 1", count)
	}

	cases := []struct {
		name    string
		trigger string
	}{
		{name: "paths mismatch", trigger: "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - unrelated.txt"},
		{name: "branch mismatch", trigger: "on:\n  pull_request:\n    branches: [dev]\n    paths:\n      - checked.txt"},
		{name: "unsupported path glob", trigger: "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - \"**.txt\""},
		{name: "activity type mismatch", trigger: "on:\n  pull_request:\n    types: [opened]\n    paths:\n      - checked.txt"},
		{name: "unknown activity type", trigger: "on:\n  pull_request:\n    types: [not_a_documented_type]\n    paths:\n      - checked.txt"},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previousSHA = assertLocalEvidenceWorkflowFilterRejected(t, scenario, githubState, classifierPath, webhookURL, webhookSecret, scenario.eventType, "workflow-filter-invalid-"+strconv.Itoa(i), tc.trigger, payload, base, controlReader, previousSHA, 1)
		})
	}
}

func TestLocalDirectSourcePushTagFilterBinding(t *testing.T) {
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
	tagRef := "refs/tags/v1"
	initialTrigger := "on:\n  push:\n    tags: [v1]"
	initialContent := localEvidenceWorkflowYAMLWithTrigger(scenario, initialTrigger)
	initialSHA := localEvidenceGitBlobSHA(initialContent)
	const resolverToken = "tag-filter-resolver-token"
	const checksToken = "tag-filter-checks-token"
	const webhookSecret = "tag-filter-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: initialSHA, content: initialContent})
	githubState.setRefCommit(tagRef, headSHA, treeSHA, nil)
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, initialSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	tagPayload := localEvidencePushPayloadWithRef(t, scenario, repo, headSHA, treeSHA, tagRef)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "tag-filter-tag-source", tagPayload)
	if status != http.StatusBadRequest {
		t.Fatalf("tag push source status=%d body=%s, want 400 because direct-source accepts only exact branch pushes", status, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("tag push source created %d jobs, want 0", count)
	}

	branchPayload := localEvidencePushPayloadWithRef(t, scenario, repo, headSHA, treeSHA, "refs/heads/"+scenario.branch)
	status, body = postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "tag-filter-branch-ref", branchPayload)
	if status != http.StatusAccepted {
		t.Fatalf("tags-only branch push status=%d body=%s", status, body)
	}
	var branchResponse struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
	}
	if err := json.Unmarshal(body, &branchResponse); err != nil {
		t.Fatalf("decode branch response: %v\n%s", err, body)
	}
	if branchResponse.Result != "skipped" || branchResponse.AdmissionReason != "workflow_filter_binding_invalid" {
		t.Fatalf("tags-only branch response=%+v body=%s", branchResponse, body)
	}

	cases := []struct {
		name    string
		trigger string
	}{
		{name: "tag mismatch", trigger: "on:\n  push:\n    tags: [v2]"},
		{name: "tag ignored", trigger: "on:\n  push:\n    tags-ignore: [v1]"},
		{name: "branch mismatch", trigger: "on:\n  push:\n    branches: [other]"},
		{name: "unsupported tag glob", trigger: "on:\n  push:\n    tags: [\"v1.*\"]"},
	}
	previousSHA := initialSHA
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previousSHA = assertLocalEvidenceWorkflowFilterRejected(t, scenario, githubState, classifierPath, webhookURL, webhookSecret, scenario.eventType, "tag-filter-invalid-"+strconv.Itoa(i), tc.trigger, branchPayload, base, controlReader, previousSHA, 0)
		})
	}
}

func TestLocalDirectSourcePullRequestMissingMergeRefFailsClosed(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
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
	content := localEvidenceWorkflowYAML(scenario)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "missing-merge-resolver-token"
	const checksToken = "missing-merge-checks-token"
	const webhookSecret = "missing-merge-webhook-secret"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

	payload := localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)
	status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "missing-merge-ref", payload)
	if status != http.StatusBadGateway {
		t.Fatalf("missing merge ref status=%d body=%s, want 502", status, body)
	}
	var response struct {
		Result          string `json:"result"`
		AdmissionReason string `json:"admission_reason"`
		Results         []struct {
			ControlJobID    string `json:"control_job_id"`
			AdmissionReason string `json:"admission_reason"`
		} `json:"results"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode missing merge response: %v\n%s", err, body)
	}
	if response.Result != "error" || response.AdmissionReason != "merge_ref_missing" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "merge_ref_missing" || response.Results[0].ControlJobID != "" {
		t.Fatalf("missing merge response=%+v body=%s", response, body)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("missing merge ref created %d control-plane jobs", count)
	}
	githubState.mu.Lock()
	resolverCalls := append([]string(nil), githubState.resolverCalls...)
	githubState.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/pull/" + strconv.Itoa(scenario.pullNumber) + "/merge"
	if len(resolverCalls) != 1 || resolverCalls[0] != wantRefCall {
		t.Fatalf("missing merge resolver calls=%v want only %q", resolverCalls, wantRefCall)
	}
}

func TestLocalDiscoveryPullRequestWorkflowFilterUsesCurrentFileEvidence(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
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
	trigger := "on:\n  pull_request:\n    branches: [main]\n    paths:\n      - checked.txt"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-pr-filter-resolver-token"
	const checksToken = "discovery-pr-filter-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	githubState.setCompareFiles(fakePullBaseSHA, headSHA, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("paths-filtered pull_request discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if !admission.Posted || admission.ControlJobID == "" || admission.AdmissionReason != "admission_posted" {
		t.Fatalf("paths-filtered pull_request discovery admission=%+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("paths-filtered pull_request discovery created %d control-plane jobs", count)
	}
}

func TestLocalDiscoveryPullRequestDeterministicJobIfBindsEndToEnd(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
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
	content := bytes.Replace(localEvidenceWorkflowYAML(scenario), []byte("jobs:\n  test:\n"), []byte("jobs:\n  test:\n    if: github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository\n"), 1)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	workflowFile := fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content}
	const resolverToken = "discovery-pr-job-if-resolver-token"
	const checksToken = "discovery-pr-job-if-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, workflowFile)
	configureFakePullMerge(githubState, scenario, headSHA, workflowFile)
	githubState.setPullFiles(scenario.pullNumber, []string{"checked.txt"})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err != nil {
		t.Fatalf("deterministic job-if pull_request discovery failed: %v\nstdout=%s\nstderr=%s", err, stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if !admission.Posted || admission.ControlJobID == "" || admission.AdmissionReason != "admission_posted" {
		t.Fatalf("deterministic job-if pull_request discovery admission=%+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 1 {
		t.Fatalf("deterministic job-if pull_request discovery created %d control-plane jobs", count)
	}
}

func TestLocalDiscoveryPullRequestTypesFilterNeedsExactActivityEvidence(t *testing.T) {
	scenario := localEvidencePullRequestScenario()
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
	trigger := "on:\n  pull_request:\n    types: [synchronize]"
	content := localEvidenceWorkflowYAMLWithTrigger(scenario, trigger)
	workflowBlobSHA := localEvidenceGitBlobSHA(content)
	const resolverToken = "discovery-pr-types-resolver-token"
	const checksToken = "discovery-pr-types-checks-token"
	github, githubState := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	configureFakePullMerge(githubState, scenario, headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: workflowBlobSHA, content: content})
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, workflowBlobSHA)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	discoveryPath := writeLocalEvidenceDiscoveryReport(t, scenario, repo, headSHA, treeSHA, fakePullBaseSHA)

	stdout, stderr, err := runLocalEvidenceDiscoveryCommand(t, scenario, bridgeBin, base, policyPath, discoveryPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)
	if err == nil {
		t.Fatalf("types-filtered discovery unexpectedly succeeded stdout=%s stderr=%s", stdout, stderr)
	}
	report := decodeLocalEvidenceDiscoveryReport(t, stdout)
	if len(report.Items) != 1 || len(report.Items[0].Admissions) != 1 {
		t.Fatalf("discovery report shape=%+v stdout=%s", report, stdout)
	}
	admission := report.Items[0].Admissions[0]
	if admission.AdmissionReason != "workflow_filter_binding_unverified" || admission.ControlJobID != "" {
		t.Fatalf("types-filtered discovery was not fail-closed: %+v", admission)
	}
	if count := listLocalEvidenceJobCount(t, base, controlReader); count != 0 {
		t.Fatalf("types-filtered discovery created %d control-plane jobs", count)
	}
}
