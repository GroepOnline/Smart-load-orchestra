//go:build integration

package node

import (
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func runLocalEvidenceScenario(t *testing.T, scenario localEvidenceScenario) {
	t.Helper()
	runLocalEvidenceScenarioWithIngress(t, scenario, localEvidenceWebhookIngress)
}

func runLocalEvidenceScenarioWithIngress(t *testing.T, scenario localEvidenceScenario, ingressMode localEvidenceIngressMode) {
	runnerBin := harness.BuildRunner(t)
	bridgeBin := harness.BuildBridge(t)
	valkeyAddr := startValkey(t)
	harness.ActivateDrainedJobConcurrencyIdentityCutover(t, valkeyAddr)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithTiming(t, valkeyAddr, 15000, 15000)
	const gitToken = "private-git-token"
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
	controlEvidence := harness.ControlToken(t, key, jwks.URL, "control:read control:lease:worker")
	controlWriter := harness.ControlToken(t, key, jwks.URL, "control:write")
	fixture := createLocalEvidenceGitRemote(t, scenario, gitToken)
	remoteBase, repo, headSHA, treeSHA, gitCAFile := fixture.remoteBase, fixture.repo, fixture.headSHA, fixture.treeSHA, fixture.caFile
	executionHeadSHA := fixture.executionHeadSHA(scenario)
	executionTreeSHA := fixture.executionTreeSHA(scenario)
	executionWorkflowBlobSHA := fixture.executionWorkflowBlobSHA(scenario)
	candidateWorkflow := append([]byte(nil), fixture.workflow...)
	executionWorkflow := fixture.executionWorkflow(scenario, candidateWorkflow)
	owner, repoName, ok := strings.Cut(repo, "/")
	if !ok {
		t.Fatalf("repo %q is not owner/repo", repo)
	}

	const resolverToken = "resolver-token"
	const checksToken = "checks-token"
	const webhookSecret = "webhook-secret"
	apiFiles := []fakeGitHubFile{{path: scenario.workflowPath(), sha: fixture.workflowBlobSHA, content: candidateWorkflow}}
	if scenario.toolchainGoMod {
		goMod := localEvidenceGoMod()
		apiFiles = append(apiFiles, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
	}
	github, checks := startFakeGitHubAPI(t, owner, repoName, scenario.branch, headSHA, treeSHA, resolverToken, checksToken, apiFiles...)
	if scenario.secondaryCheckout {
		checks.setSecondaryRepository(fixture.secondarySHA, fixture.secondaryTreeSHA)
	}
	if scenario.eventType == "pull_request" {
		checks.setPullMerge(scenario.pullNumber, fixture.mergeSHA, fixture.mergeTreeSHA, fixture.baseSHA, fixture.headSHA)
		checks.setFileAtCommit(fixture.mergeSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: fixture.mergeWorkflowBlobSHA, content: executionWorkflow})
		if scenario.toolchainGoMod {
			goMod := localEvidenceGoMod()
			checks.setFileAtCommit(fixture.mergeSHA, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
		}
	}
	if scenario.eventType == "merge_group" {
		checks.setRefCommit("refs/heads/"+scenario.branch, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
		checks.setFileAtCommit(fixture.headSHA, fakeGitHubFile{path: scenario.workflowPath(), sha: fixture.workflowBlobSHA, content: executionWorkflow})
		if scenario.toolchainGoMod {
			goMod := localEvidenceGoMod()
			checks.setFileAtCommit(fixture.headSHA, fakeGitHubFile{path: "go.mod", sha: localEvidenceGitBlobSHA(goMod), content: goMod})
		}
	}
	policyPath := writeLocalEvidencePolicy(t, scenario, repo, poolID, sourceID, profileID)
	routeInventoryPath := writeLocalEvidenceRouteInventory(t, repo)
	classifierPath := writeLocalEvidenceClassifier(t, scenario, executionWorkflowBlobSHA)
	secretPath := writeLocalEvidenceSecret(t, "webhook-secret", webhookSecret)
	resolverTokenFile := writeLocalEvidenceSecret(t, "resolver-token", resolverToken)
	var createdJobID string
	if ingressMode == localEvidenceWebhookIngress {
		webhookURL := startLocalEvidenceWebhook(t, bridgeBin, base, policyPath, secretPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, controlWriter)

		staleHeadSHA := mutatedLocalEvidenceSHA(headSHA)
		staleStatus, staleBody := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-42184a6d-96f1-df60-b572-c4038ad765a5"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, staleHeadSHA, treeSHA, fixture.baseSHA))
		if staleStatus != http.StatusBadGateway {
			t.Fatalf("stale direct source webhook status=%d body=%s", staleStatus, staleBody)
		}
		var staleIngress struct {
			Result          string `json:"result"`
			AdmissionReason string `json:"admission_reason"`
			Results         []struct {
				ControlJobID    string `json:"control_job_id"`
				AdmissionReason string `json:"admission_reason"`
			} `json:"results"`
		}
		if err := json.Unmarshal(staleBody, &staleIngress); err != nil {
			t.Fatalf("decode stale ingress response %q: %v", staleBody, err)
		}
		if staleIngress.Result != "error" || staleIngress.AdmissionReason != "stale_source_head" || len(staleIngress.Results) != 1 || staleIngress.Results[0].AdmissionReason != "stale_source_head" || staleIngress.Results[0].ControlJobID != "" {
			t.Fatalf("stale provenance was not fail-closed: response=%+v body=%s", staleIngress, staleBody)
		}

		if scenario.eventType == "merge_group" {
			queueRef := "refs/heads/" + scenario.branch
			for _, probe := range []struct {
				name       string
				mutate     func()
				wantReason string
			}{
				{
					name: "wrong-parent",
					mutate: func() {
						checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.candidateSHA, fixture.baseSHA})
					},
					wantReason: "stale_source_head",
				},
				{
					name: "missing-queue-ref",
					mutate: func() {
						checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
						checks.deleteRef(queueRef)
					},
					wantReason: "merge_group_ref_missing",
				},
			} {
				probe.mutate()
				probeStatus, probeBody := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-delivery-"+probe.name, localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fixture.baseSHA))
				var probeIngress struct {
					AdmissionReason string `json:"admission_reason"`
				}
				if err := json.Unmarshal(probeBody, &probeIngress); err != nil {
					t.Fatalf("decode merge_group %s ingress response %q: %v", probe.name, probeBody, err)
				}
				if probeStatus != http.StatusBadGateway || probeIngress.AdmissionReason != probe.wantReason {
					t.Fatalf("merge_group %s status=%d body=%s, want fail-closed %s", probe.name, probeStatus, probeBody, probe.wantReason)
				}
			}
			checks.setRefCommit(queueRef, fixture.headSHA, fixture.treeSHA, []string{fixture.baseSHA, fixture.candidateSHA})
		}

		status, body := postLocalEvidenceSignedEvent(t, webhookURL, webhookSecret, scenario.eventType, "local-direct-9ec43d5e-ba9d-65b3-4d07-cb6b589d56e0"+scenario.eventType, localEvidenceScenarioPayload(t, scenario, repo, headSHA, treeSHA, fixture.baseSHA))
		if status != http.StatusOK {
			t.Fatalf("direct source webhook admission status=%d body=%s", status, body)
		}
		var ingress struct {
			Result          string `json:"result"`
			AdmissionReason string `json:"admission_reason"`
			Results         []struct {
				Posted          bool   `json:"posted"`
				HTTPStatus      int    `json:"http_status"`
				ControlJobID    string `json:"control_job_id"`
				IdempotencyKey  string `json:"idempotency_key"`
				AdmissionReason string `json:"admission_reason"`
				Decision        struct {
					Selected bool `json:"selected"`
				} `json:"decision"`
			} `json:"results"`
		}
		if err := json.Unmarshal(body, &ingress); err != nil {
			t.Fatalf("decode ingress response %q: %v", body, err)
		}
		if ingress.Result != "admitted" || ingress.AdmissionReason != "admission_posted" || len(ingress.Results) != 1 {
			t.Fatalf("ingress response=%+v body=%s", ingress, body)
		}
		admissionResult := ingress.Results[0]
		if !admissionResult.Posted || admissionResult.HTTPStatus != http.StatusCreated || !admissionResult.Decision.Selected || admissionResult.AdmissionReason != "admission_posted" {
			t.Fatalf("direct admission result=%+v", admissionResult)
		}
		createdJobID = admissionResult.ControlJobID
		if err := domain.ValidateEntityID(domain.KindJob, createdJobID); err != nil {
			t.Fatalf("admitted job id %q invalid: %v", createdJobID, err)
		}
		wantKey := localEvidenceIdempotencyKey(repo, scenario, executionHeadSHA)
		if admissionResult.IdempotencyKey != wantKey {
			t.Fatalf("idempotency key=%q want %q", admissionResult.IdempotencyKey, wantKey)
		}
	} else {
		createdJobID = runLocalEvidenceDiscoveryAdmission(t, scenario, bridgeBin, base, controlReader, controlWriter, policyPath, github.URL, resolverTokenFile, routeInventoryPath, classifierPath, repo, headSHA, treeSHA, executionHeadSHA, fixture.baseSHA)
	}

	checks.mu.Lock()
	resolverCalls := append([]string(nil), checks.resolverCalls...)
	checks.mu.Unlock()
	wantRefCall := "/repos/" + repo + "/git/ref/heads/" + scenario.branch
	if scenario.eventType == "pull_request" {
		wantRefCall = "/repos/" + repo + "/git/ref/pull/" + strconv.Itoa(scenario.pullNumber) + "/merge"
	}
	wantCommitCall := "/repos/" + repo + "/commits/" + executionHeadSHA
	wantContentsCall := "/repos/" + repo + "/contents/" + scenario.workflowPath()
	staleResolverCalls := []string{wantRefCall}
	validResolverCalls := []string{wantRefCall, wantCommitCall, wantContentsCall}
	if scenario.eventType == "pull_request" {
		staleResolverCalls = []string{wantRefCall, wantCommitCall}
		validResolverCalls = []string{wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall}
	}
	if scenario.eventType == "merge_group" {
		validResolverCalls = []string{wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall}
	}
	if scenario.toolchainGoMod {
		validResolverCalls = append(validResolverCalls, "/repos/"+repo+"/contents/go.mod")
	}
	if scenario.secondaryCheckout {
		validResolverCalls = append(validResolverCalls, "/repos/GroepOnline/design-system", "/repos/GroepOnline/design-system/commits/"+fixture.secondarySHA)
	}
	wantResolverCalls := append(append([]string(nil), staleResolverCalls...), validResolverCalls...)
	if scenario.eventType == "merge_group" && ingressMode == localEvidenceWebhookIngress {
		wantResolverCalls = []string{
			wantRefCall,
			wantRefCall, wantCommitCall,
			wantRefCall,
			wantRefCall, wantCommitCall, wantCommitCall, wantContentsCall,
		}
	}
	if ingressMode == localEvidenceDiscoveryIngress {
		wantResolverCalls = append(wantResolverCalls, validResolverCalls...)
	}
	if !slices.Equal(resolverCalls, wantResolverCalls) {
		t.Fatalf("resolver calls=%v want %v", resolverCalls, wantResolverCalls)
	}

	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	proveLocalEvidenceExecution(t, localEvidenceExecutionInput{
		scenario:         scenario,
		runnerBin:        runnerBin,
		bridgeBin:        bridgeBin,
		base:             base,
		controlReader:    controlReader,
		controlEvidence:  controlEvidence,
		controlWriter:    controlWriter,
		createdJobID:     createdJobID,
		systemID:         systemID,
		poolID:           poolID,
		profileID:        profileID,
		repo:             repo,
		headSHA:          executionHeadSHA,
		treeSHA:          executionTreeSHA,
		workflowBlobSHA:  executionWorkflowBlobSHA,
		remoteBase:       remoteBase,
		gitCAFile:        gitCAFile,
		gitToken:         gitToken,
		caRequired:       true,
		acceptLeaseMS:    15000,
		runningLeaseMS:   15000,
		materializeMS:    10000,
		logMarker:        scenario.expectedLogMarker(),
		expectedExitCode: scenario.expectedExitCode,
		probeFile:        "checked.txt",
		probeContent:     "exact-content\n",
		githubURL:        github.URL,
		checksToken:      checksToken,
		checks:           checks,
		nodeToken:        nodeToken,
	})
}
