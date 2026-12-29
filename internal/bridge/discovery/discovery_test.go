package discovery

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testDiscoveryPRHeadSHA      = "3333333333333333333333333333333333333333"
	testDiscoveryPRTreeSHA      = "4444444444444444444444444444444444444444"
	testDiscoveryForkSHA        = "5555555555555555555555555555555555555555"
	testDiscoveryPRMergeSHA     = "7878787878787878787878787878787878787878"
	testDiscoveryPRMergeTreeSHA = "8989898989898989898989898989898989898989"
	testDiscoveryObservedAt     = "2026-12-10T22:00:00Z"
)

func discoveryReportJSON() string {
	return fmt.Sprintf(`{
		"schema_version":1,
		"mode":"READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION",
		"observed_at":%q,
		"repositories_total":1,
		"repositories_by_status":{"OBSERVED":1},
		"source_candidates":3,
		"workflow_routing_observed_at":"2026-12-10",
		"required_controls":[
			"treat every item as a current-state observation, not proof that a new event occurred",
			"dedupe by repository, source type, ref or pull number and exact head SHA in the consumer ledger",
			"compare the candidate head with the current branch/pull-request head immediately before execution",
			"classify workflow jobs for secrets, write authority, deployment environments, artifacts, provenance, sudo and docker before execution",
			"execute only within the admitted trust/capability class of the selected route",
			"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
			"additive upstream metadata is tolerated"
		],
		"repositories":[{
			"repository":"org/repo",
			"repository_id":1001,
			"status":"OBSERVED",
			"visibility":"private",
			"private":true,
			"archived":false,
			"default_branch":"main",
			"errors":[],
			"candidates":[
				{
					"source_type":"default_branch",
					"ref":"refs/heads/main",
					"head_sha":%q,
					"tree_sha":%q,
					"tree_resolution":"RESOLVED_AUTHENTICATED_READ",
					"admission_ready":false,
					"freshness_check":"REQUIRED_BEFORE_EXECUTION",
					"event_dedupe":"REQUIRED_BY_CONSUMER",
					"workload_classification":"REQUIRED_BEFORE_EXECUTION"
				},
				{
					"source_type":"pull_request",
					"ref":"feature",
					"head_sha":%q,
					"tree_sha":%q,
					"tree_resolution":"RESOLVED_AUTHENTICATED_READ",
					"admission_ready":false,
					"freshness_check":"REQUIRED_BEFORE_EXECUTION",
					"event_dedupe":"REQUIRED_BY_CONSUMER",
					"workload_classification":"REQUIRED_BEFORE_EXECUTION",
					"pull_number":7,
					"draft":false,
					"same_repository":true,
					"repository_id":1001,
					"head_repo":"org/repo",
					"head_repo_id":1001,
					"base_repo":"org/repo",
					"base_repo_id":1001,
					"base_repository_exact":true,
					"base_ref":"main",
					"base_sha":%q,
					"updated_at":"2026-12-10T21:00:00Z",
					"url":"https://example.test/pr/7"
				},
				{
					"source_type":"pull_request",
					"ref":"fork-feature",
					"head_sha":%q,
					"tree_sha":null,
					"tree_resolution":"BLOCKED_FORK_OR_UNKNOWN_HEAD",
					"admission_ready":false,
					"freshness_check":"REQUIRED_BEFORE_EXECUTION",
					"event_dedupe":"REQUIRED_BY_CONSUMER",
					"workload_classification":"REQUIRED_BEFORE_EXECUTION",
					"pull_number":8,
					"draft":true,
					"same_repository":false,
					"repository_id":1001,
					"head_repo":"other/repo",
					"head_repo_id":2002,
					"base_repo":"org/repo",
					"base_repo_id":1001,
					"base_repository_exact":true,
					"base_ref":"main"
				}
			]
		}]
	}`, testDiscoveryObservedAt, testDirectHeadSHA, testDirectTreeSHA, testDiscoveryPRHeadSHA, testDiscoveryPRTreeSHA, testDirectBeforeSHA, testDiscoveryForkSHA)
}

type discoveryWorkflowClassifier struct{}

func (discoveryWorkflowClassifier) ClassifyWorkflow(_ context.Context, repo, headSHA, treeSHA string) (*bridgeworkflow.WorkflowClassificationReport, error) {
	if repo != "org/repo" {
		return nil, fmt.Errorf("unexpected repository %s", repo)
	}
	triggerEvent := "pull_request"
	switch headSHA {
	case testDirectHeadSHA:
		triggerEvent = "push"
	case testDiscoveryPRMergeSHA:
	default:
		return nil, fmt.Errorf("unexpected head %s", headSHA)
	}
	report := directWorkflowClassificationReportForTests(triggerEvent)
	report.HeadSHA = headSHA
	report.TreeSHA = treeSHA
	return report, nil
}

type discoveryTreeResolver map[string]string

func (m discoveryTreeResolver) GetCommitTree(_ context.Context, owner, repo, commitSHA string) (string, error) {
	tree, ok := m[owner+"/"+repo+":"+commitSHA]
	if !ok {
		return "", fmt.Errorf("unknown commit %s", commitSHA)
	}
	return tree, nil
}

func (m discoveryTreeResolver) GetCommitParents(_ context.Context, owner, repo, commitSHA string) ([]string, error) {
	if owner+"/"+repo != "org/repo" || commitSHA != testDiscoveryPRMergeSHA {
		return nil, fmt.Errorf("unknown merge commit %s", commitSHA)
	}
	return []string{testDirectBeforeSHA, testDiscoveryPRHeadSHA}, nil
}

func (m discoveryTreeResolver) GetRefHead(_ context.Context, owner, repo, ref string) (string, error) {
	if owner+"/"+repo != "org/repo" {
		return "", fmt.Errorf("unknown repository %s/%s", owner, repo)
	}
	switch ref {
	case "refs/heads/main":
		return testDirectHeadSHA, nil
	case "refs/heads/feature":
		return testDiscoveryPRHeadSHA, nil
	case "refs/pull/7/merge":
		return testDiscoveryPRMergeSHA, nil
	default:
		return "", fmt.Errorf("unknown ref %s", ref)
	}
}

func (m discoveryTreeResolver) GetFileContent(_ context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	if owner+"/"+repo != "org/repo" {
		return nil, "", fmt.Errorf("unknown repository %s/%s", owner, repo)
	}
	if filePath != ".github/workflows/ci.yml" {
		return nil, "", fmt.Errorf("unknown workflow file %s", filePath)
	}
	if commitSHA != testDirectHeadSHA && commitSHA != testDiscoveryPRMergeSHA {
		return nil, "", fmt.Errorf("unknown file commit %s", commitSHA)
	}
	content := directWorkflowBlobForTests()
	return append([]byte(nil), content...), gitBlobSHA1(content), nil
}

func TestLoadSourceDiscoveryReportAcceptsAdditiveCIRunnersShape(t *testing.T) {
	report, err := loadSourceDiscoveryReport("-", strings.NewReader(discoveryReportJSON()))
	if err != nil {
		t.Fatal(err)
	}
	if report.Mode != ciRunnersDiscoveryMode || len(report.Repositories) != 1 || len(report.Repositories[0].Candidates) != 3 {
		t.Fatalf("report=%+v", report)
	}
}

func TestLoadSourceDiscoveryReportRejectsIncompleteCoverage(t *testing.T) {
	raw := strings.Replace(discoveryReportJSON(), `"status":"OBSERVED"`, `"status":"PARTIAL"`, 1)
	if _, err := loadSourceDiscoveryReport("-", strings.NewReader(raw)); err == nil {
		t.Fatal("partial discovery coverage accepted")
	}
}

func TestValidateSourceDiscoveryReportRejectsDuplicatePullRequestIdentity(t *testing.T) {
	report, err := loadSourceDiscoveryReport("-", strings.NewReader(discoveryReportJSON()))
	if err != nil {
		t.Fatal(err)
	}
	duplicate := report.Repositories[0].Candidates[1]
	duplicate.HeadSHA = testDirectBeforeSHA
	duplicate.Draft = reconciliationBool(true)
	report.Repositories[0].Candidates = append(report.Repositories[0].Candidates, duplicate)
	*report.SourceCandidates++
	if err := validateSourceDiscoveryReport(report); err == nil {
		t.Fatal("duplicate pull request identity accepted")
	}
}

func TestValidateSourceDiscoveryReportRejectsDuplicateRepositoryID(t *testing.T) {
	report, err := loadSourceDiscoveryReport("-", strings.NewReader(discoveryReportJSON()))
	if err != nil {
		t.Fatal(err)
	}
	duplicate := report.Repositories[0]
	duplicate.Repository = "org/other"
	duplicate.Candidates = append([]sourceDiscoveryCandidate(nil), report.Repositories[0].Candidates...)
	for i := range duplicate.Candidates {
		if duplicate.Candidates[i].SameRepository != nil && *duplicate.Candidates[i].SameRepository {
			duplicate.Candidates[i].HeadRepo = "org/other"
		}
		duplicate.Candidates[i].BaseRepo = "org/other"
	}
	report.Repositories = append(report.Repositories, duplicate)
	*report.RepositoriesTotal = 2
	report.RepositoriesByStatus["OBSERVED"] = 2
	*report.SourceCandidates *= 2
	if err := validateSourceDiscoveryReport(report); err == nil {
		t.Fatal("duplicate repository id accepted")
	}
}

func TestLoadSourceDiscoveryReportRejectsInconsistentSummaryOrReportControls(t *testing.T) {
	for name, mutate := range map[string]func(string) string{
		"repository total mismatch": func(raw string) string {
			return strings.Replace(raw, `"repositories_total":1`, `"repositories_total":2`, 1)
		},
		"status summary mismatch": func(raw string) string {
			return strings.Replace(raw, `"OBSERVED":1`, `"OBSERVED":2`, 1)
		},
		"source candidate total mismatch": func(raw string) string {
			return strings.Replace(raw, `"source_candidates":3`, `"source_candidates":4`, 1)
		},
		"missing repository total": func(raw string) string {
			return strings.Replace(raw, `"repositories_total":1,`, ``, 1)
		},
		"missing source candidate total": func(raw string) string {
			return strings.Replace(raw, `"source_candidates":3,`, ``, 1)
		},
		"missing report control": func(raw string) string {
			return strings.Replace(raw, `"treat every item as a current-state observation, not proof that a new event occurred",`, ``, 1)
		},
		"invalid pull request base sha": func(raw string) string {
			return strings.Replace(raw, `"base_sha":"`+testDirectBeforeSHA+`"`, `"base_sha":"bad"`, 1)
		},
		"missing repository id": func(raw string) string {
			return strings.Replace(raw, `"repository_id":1001,`, ``, 1)
		},
		"missing repository private provenance": func(raw string) string {
			return strings.Replace(raw, `"private":true,`, ``, 1)
		},
		"repository visibility private mismatch": func(raw string) string {
			return strings.Replace(raw, `"visibility":"private"`, `"visibility":"public"`, 1)
		},
		"repository private visibility mismatch": func(raw string) string {
			return strings.Replace(raw, `"private":true`, `"private":false`, 1)
		},
		"missing draft provenance": func(raw string) string {
			return strings.Replace(raw, `"draft":false,`, ``, 1)
		},
		"missing head repository id": func(raw string) string {
			return strings.Replace(raw, `"head_repo_id":1001,`, ``, 1)
		},
		"same-name contradictory head id": func(raw string) string {
			return strings.Replace(raw, `"head_repo_id":1001,`, `"head_repo_id":2002,`, 1)
		},
		"missing base exactness evidence": func(raw string) string {
			return strings.Replace(raw, `"base_repository_exact":true,`, ``, 1)
		},
		"base repository id mismatch": func(raw string) string {
			return strings.Replace(raw, `"base_repo_id":1001,`, `"base_repo_id":2002,`, 1)
		},
		"same repository evidence mismatch": func(raw string) string {
			return strings.Replace(raw, `"same_repository":true,`, `"same_repository":false,`, 1)
		},
		"missing head ref": func(raw string) string {
			return strings.Replace(raw, `"ref":"feature",`, `"ref":"",`, 1)
		},
	} {
		base := discoveryReportJSON()
		mutated := mutate(base)
		if mutated == base {
			t.Fatalf("%s mutation did not change fixture", name)
		}
		if _, err := loadSourceDiscoveryReport("-", strings.NewReader(mutated)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestLoadSourceDiscoveryReportRejectsAdmissionReadyOrMissingControls(t *testing.T) {
	for name, mutate := range map[string]func(string) string{
		"admission ready": func(raw string) string {
			return strings.Replace(raw, `"admission_ready":false`, `"admission_ready":true`, 1)
		},
		"missing freshness control": func(raw string) string {
			return strings.Replace(raw, `"freshness_check":"REQUIRED_BEFORE_EXECUTION"`, `"freshness_check":"NOT_REQUIRED"`, 1)
		},
		"missing dedupe control": func(raw string) string {
			return strings.Replace(raw, `"event_dedupe":"REQUIRED_BY_CONSUMER"`, `"event_dedupe":"NOT_REQUIRED"`, 1)
		},
		"missing classification control": func(raw string) string {
			return strings.Replace(raw, `"workload_classification":"REQUIRED_BEFORE_EXECUTION"`, `"workload_classification":"NOT_REQUIRED"`, 1)
		},
	} {
		if _, err := loadSourceDiscoveryReport("-", strings.NewReader(mutate(discoveryReportJSON()))); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestExecuteDiscoveryAdmissionsConsumesExactCandidatesAndBlocksForks(t *testing.T) {
	report, err := loadSourceDiscoveryReport("-", strings.NewReader(discoveryReportJSON()))
	if err != nil {
		t.Fatal(err)
	}
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := discoveryTreeResolver{
		"org/repo:" + testDirectHeadSHA:       testDirectTreeSHA,
		"org/repo:" + testDiscoveryPRHeadSHA:  testDiscoveryPRTreeSHA,
		"org/repo:" + testDiscoveryPRMergeSHA: testDiscoveryPRMergeTreeSHA,
		"org/repo:" + testDiscoveryForkSHA:    "",
	}
	out, code := executeDiscoveryAdmissions(context.Background(), directPolicy(t), report, resolver, discoveryWorkflowClassifier{}, directRouteInventoryForTests(t), control.URL+"/v1/control/jobs", testControlClient(t, time.Second), io.Discard)
	if code != 0 {
		t.Fatalf("code=%d out=%+v", code, out)
	}
	if out.CandidatesSeen != 3 || out.CandidatesEligible != 2 || len(out.Items) != 3 {
		t.Fatalf("summary=%+v", out)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("requests=%d", len(rec.requests))
	}
	seenFreshness := map[string]bool{}
	for _, request := range rec.requests {
		var body bridgecontrol.ControlJobBody
		if err := json.Unmarshal(request.Body, &body); err != nil {
			t.Fatal(err)
		}
		if body.Impact == nil {
			t.Fatal("discovery admission omitted canonical impact")
		}
		if body.Impact.RepositoryID != 1001 {
			t.Fatalf("discovery admission repository_id=%d, want exact discovery repository id", body.Impact.RepositoryID)
		}
		manifest := body.Impact.SourceEvent
		if manifest == nil || manifest.Capabilities == nil || len(manifest.Capabilities.WritePermissions) != 0 || len(manifest.Capabilities.SecretReferences) != 0 {
			t.Fatalf("discovery admission omitted canonical source-event capabilities: %+v", manifest)
		}
		seenFreshness[body.Impact.FreshnessRef] = true
	}
	if !seenFreshness["refs/heads/main"] || !seenFreshness["refs/pull/7/merge"] {
		t.Fatalf("freshness refs=%v", seenFreshness)
	}
	fork := out.Items[2]
	if fork.BlockedReason == "" || len(fork.Admissions) != 0 {
		t.Fatalf("fork item=%+v", fork)
	}
}

func TestExecuteDiscoveryAdmissionsDeduplicatesRepeatedCandidateIdentity(t *testing.T) {
	report, err := loadSourceDiscoveryReport("-", strings.NewReader(discoveryReportJSON()))
	if err != nil {
		t.Fatal(err)
	}
	report.Repositories[0].Candidates = append(report.Repositories[0].Candidates, report.Repositories[0].Candidates[0])
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := discoveryTreeResolver{
		"org/repo:" + testDirectHeadSHA:       testDirectTreeSHA,
		"org/repo:" + testDiscoveryPRHeadSHA:  testDiscoveryPRTreeSHA,
		"org/repo:" + testDiscoveryPRMergeSHA: testDiscoveryPRMergeTreeSHA,
	}
	out, code := executeDiscoveryAdmissions(context.Background(), directPolicy(t), report, resolver, discoveryWorkflowClassifier{}, directRouteInventoryForTests(t), control.URL+"/v1/control/jobs", testControlClient(t, time.Second), io.Discard)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if out.CandidatesSeen != 4 || out.CandidatesEligible != 2 || len(rec.requests) != 2 {
		t.Fatalf("out=%+v requests=%d", out, len(rec.requests))
	}
	last := out.Items[len(out.Items)-1]
	if last.BlockedReason != "duplicate_candidate" || len(last.Admissions) != 0 {
		t.Fatalf("last=%+v", last)
	}
}

type classificationCommandResponse struct {
	headSHA string
	body    []byte
}

func writeClassificationCommandFixture(t *testing.T, responses ...classificationCommandResponse) string {
	t.Helper()
	quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'" }
	// The fixture only emits static JSON. Keep a real subprocess without
	// charging interpreter startup against the CLI's end-to-end deadline.
	script := "#!/bin/sh\ncase \"$4\" in\n"
	for _, response := range responses {
		script += fmt.Sprintf("%s) printf '%%s\\n' %s ;;\n", quote(response.headSHA), quote(string(response.body)))
	}
	return writeDiscoveryCommandFixture(t, script+"*) exit 9 ;;\nesac\n")
}

func TestDispatchDiscoveryCLIEndToEnd(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	githubAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/org/repo/git/ref/heads/main":
			_, _ = fmt.Fprintf(w, `{"ref":"refs/heads/main","object":{"sha":"%s","type":"commit"}}`, testDirectHeadSHA)
			return
		case "/repos/org/repo/git/ref/heads/feature":
			_, _ = fmt.Fprintf(w, `{"ref":"refs/heads/feature","object":{"sha":"%s","type":"commit"}}`, testDiscoveryPRHeadSHA)
			return
		case "/repos/org/repo/git/ref/pull/7/merge":
			_, _ = fmt.Fprintf(w, `{"ref":"refs/pull/7/merge","object":{"sha":"%s","type":"commit"}}`, testDiscoveryPRMergeSHA)
			return
		}
		if r.URL.Path == "/repos/org/repo/contents/.github/workflows/ci.yml" {
			content := directWorkflowBlobForTests()
			reference := r.URL.Query().Get("ref")
			if reference != testDirectHeadSHA && reference != testDiscoveryPRMergeSHA {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "file", "path": ".github/workflows/ci.yml", "sha": gitBlobSHA1(content),
				"size": len(content), "encoding": "base64", "content": base64.StdEncoding.EncodeToString(content),
			})
			return
		}
		var tree string
		switch {
		case strings.HasSuffix(r.URL.Path, "/commits/"+testDirectHeadSHA):
			tree = testDirectTreeSHA
		case strings.HasSuffix(r.URL.Path, "/commits/"+testDiscoveryPRHeadSHA):
			tree = testDiscoveryPRTreeSHA
		case strings.HasSuffix(r.URL.Path, "/commits/"+testDiscoveryPRMergeSHA):
			tree = testDiscoveryPRMergeTreeSHA
		default:
			http.NotFound(w, r)
			return
		}
		sha := strings.TrimPrefix(r.URL.Path, "/repos/org/repo/commits/")
		parents := "[]"
		if sha == testDiscoveryPRMergeSHA {
			parents = fmt.Sprintf(`[{"sha":"%s"},{"sha":"%s"}]`, testDirectBeforeSHA, testDiscoveryPRHeadSHA)
		}
		_, _ = fmt.Fprintf(w, `{"sha":"%s","commit":{"tree":{"sha":"%s"}},"parents":%s}`, sha, tree, parents)
	}))
	defer githubAPI.Close()
	inventoryRaw, err := json.Marshal(directRouteInventoryForTests(t))
	if err != nil {
		t.Fatal(err)
	}
	inventoryPath := writeFile(t, "workflow-routing.json", string(inventoryRaw))
	discoveryPath := writeFile(t, "discovery.json", discoveryReportJSON())
	tokenPath := writeFile(t, "github-token", "test-token")
	pushReport := directWorkflowClassificationReportForTests("push")
	pushJSON, err := json.Marshal(pushReport)
	if err != nil {
		t.Fatal(err)
	}
	pullReport := directWorkflowClassificationReportForTests("pull_request")
	pullReport.HeadSHA = testDiscoveryPRMergeSHA
	pullReport.TreeSHA = testDiscoveryPRMergeTreeSHA
	pullJSON, err := json.Marshal(pullReport)
	if err != nil {
		t.Fatal(err)
	}
	classifierPath := writeClassificationCommandFixture(t,
		classificationCommandResponse{headSHA: testDirectHeadSHA, body: pushJSON},
		classificationCommandResponse{headSHA: testDiscoveryPRMergeSHA, body: pullJSON},
	)
	code, outText, errText := invoke(t, []string{
		"dispatch-discovery",
		"--policy", directPolicyPath(t),
		"--discovery", discoveryPath,
		"--github-api-url", githubAPI.URL,
		"--github-token-file", tokenPath,
		"--route-inventory", inventoryPath,
		"--classifier-command", classifierPath,
		"--endpoint", control.URL,
		"--control-timeout", "2s",
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, outText, errText)
	}
	var out dispatchDiscoveryReport
	if err := json.Unmarshal([]byte(outText), &out); err != nil {
		t.Fatal(err)
	}
	if out.CandidatesSeen != 3 || out.CandidatesEligible != 2 || len(rec.requests) != 2 {
		t.Fatalf("out=%+v requests=%d", out, len(rec.requests))
	}
}

func TestDispatchSourceQueueCLIConsumesEnvelopeEndToEnd(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	githubAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/org/repo/git/ref/heads/main":
			_, _ = fmt.Fprintf(w, `{"ref":"refs/heads/main","object":{"sha":"%s","type":"commit"}}`, testDirectHeadSHA)
			return
		case "/repos/org/repo/contents/.github/workflows/ci.yml":
			content := directWorkflowBlobForTests()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "file", "path": ".github/workflows/ci.yml", "sha": gitBlobSHA1(content),
				"size": len(content), "encoding": "base64", "content": base64.StdEncoding.EncodeToString(content),
			})
			return
		case "/repos/org/repo/commits/" + testDirectHeadSHA:
			_, _ = fmt.Fprintf(w, `{"sha":"%s","commit":{"tree":{"sha":"%s"}},"parents":[]}`, testDirectHeadSHA, testDirectTreeSHA)
			return
		default:
			http.NotFound(w, r)
		}
	}))
	defer githubAPI.Close()
	inventoryRaw, err := json.Marshal(directRouteInventoryForTests(t))
	if err != nil {
		t.Fatal(err)
	}
	inventoryPath := writeFile(t, "workflow-routing.json", string(inventoryRaw))
	data := directSourceQueuePayloadData(directPushPayload(), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	queuePath := writeFile(t, "queue-envelope.json", directSourceQueueEnvelopeJSON(data))
	tokenPath := writeFile(t, "github-token", "test-token")
	pushReport := directWorkflowClassificationReportForTests("push")
	pushJSON, err := json.Marshal(pushReport)
	if err != nil {
		t.Fatal(err)
	}
	classifierPath := writeClassificationCommandFixture(t, classificationCommandResponse{headSHA: testDirectHeadSHA, body: pushJSON})
	code, outText, errText := invoke(t, []string{
		"dispatch-source-queue",
		"--policy", directPolicyPath(t),
		"--queue", queuePath,
		"--github-api-url", githubAPI.URL,
		"--github-token-file", tokenPath,
		"--route-inventory", inventoryPath,
		"--classifier-command", classifierPath,
		"--endpoint", control.URL,
		"--control-timeout", "2s",
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q", code, outText, errText)
	}
	var out dispatchSourceQueueReport
	if err := json.Unmarshal([]byte(outText), &out); err != nil {
		t.Fatal(err)
	}
	if out.Kind != "chef.bridge.source_queue_admission" || out.Event != "push" || out.DeliveryID != "71f30b63-e1bd-d33c-e6b2-622d289b9f6d" || len(out.Admissions) != 1 || len(rec.requests) != 1 {
		t.Fatalf("out=%+v requests=%d", out, len(rec.requests))
	}
}

func TestDispatchDiscoveryRequiresFlags(t *testing.T) {
	code, _, errText := invoke(t, []string{"dispatch-discovery"}, nil)
	if code == 0 || !strings.Contains(errText, "--policy") || !strings.Contains(errText, "--route-inventory") {
		t.Fatalf("code=%d err=%q", code, errText)
	}
}

func TestDiscoveryCommandValidationErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.json")
	validPolicy := writeFile(t, "canary.json", `{"schema_version":"1.1","dispatch_mode":"shadow","canary_percent":100,"selectors":[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all"}]}`)
	tokenPath := writeFile(t, "gh.token", "ghp_test_token\n")
	for _, tc := range []struct {
		name     string
		args     []string
		wantCode int
	}{
		{"audit missing flags", []string{"audit-discovery-cohort"}, 1},
		{"audit extra arg", []string{"audit-discovery-cohort", "extra"}, 1},
		{"audit nonpositive timeout", []string{"audit-discovery-cohort", "--discovery", missing, "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--classifier-command", "/bin/true", "--http-timeout", "0s"}, 1},
		{"audit missing discovery file", []string{"audit-discovery-cohort", "--discovery", missing, "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--classifier-command", "/bin/true"}, 1},
		{"dispatch missing discovery file", []string{"dispatch-discovery", "--policy", validPolicy, "--discovery", missing, "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--route-inventory", missing, "--classifier-command", "/bin/true", "--endpoint", "http://127.0.0.1:18080/v1/control/jobs"}, 1},
		{"source-queue missing file", []string{"dispatch-source-queue", "--policy", validPolicy, "--queue", missing, "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--route-inventory", missing, "--classifier-command", "/bin/true", "--endpoint", "http://127.0.0.1:18080/v1/control/jobs"}, 1},
		{"poll missing discovery command", []string{"poll-discovery", "--policy", validPolicy, "--discovery-command", missing, "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--route-inventory", missing, "--classifier-command", "/bin/true", "--interval", "1s", "--discovery-timeout", "1s", "--max-consecutive-failures", "1", "--endpoint", "http://127.0.0.1:18080/v1/control/jobs"}, 1},
		{"poll bad policy", []string{"poll-discovery", "--policy", missing, "--discovery-command", "/bin/true", "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--route-inventory", missing, "--classifier-command", "/bin/true", "--interval", "1s", "--discovery-timeout", "1s", "--max-consecutive-failures", "1", "--endpoint", "http://127.0.0.1:18080/v1/control/jobs"}, 1},
		{"poll bad inventory", []string{"poll-discovery", "--policy", validPolicy, "--discovery-command", "/bin/true", "--github-api-url", "https://api.github.com", "--github-token-file", tokenPath, "--route-inventory", missing, "--classifier-command", "/bin/true", "--interval", "1s", "--discovery-timeout", "1s", "--max-consecutive-failures", "1", "--endpoint", "http://127.0.0.1:18080/v1/control/jobs"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, _, _ := invoke(t, tc.args, nil)
			if code != tc.wantCode {
				t.Fatalf("code=%d want=%d", code, tc.wantCode)
			}
		})
	}
}
