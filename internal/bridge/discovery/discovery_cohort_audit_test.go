package discovery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	discoveryCohortHeadSHA       = "1111111111111111111111111111111111111111"
	discoveryCohortTreeSHA       = "2222222222222222222222222222222222222222"
	discoveryCohortPRHeadSHA     = "3333333333333333333333333333333333333333"
	discoveryCohortPRTreeSHA     = "4444444444444444444444444444444444444444"
	discoveryCohortBaseSHA       = "5555555555555555555555555555555555555555"
	discoveryCohortMergeSHA      = "6666666666666666666666666666666666666666"
	discoveryCohortMergeTreeSHA  = "7777777777777777777777777777777777777777"
	discoveryCohortOtherHeadSHA  = "8888888888888888888888888888888888888888"
	discoveryCohortOtherTreeSHA  = "9999999999999999999999999999999999999999"
	discoveryCohortObservedAt    = "2026-12-12T12:00:00Z"
	discoveryCohortWorkflowPath  = ".github/workflows/ci.yml"
	discoveryCohortPortableJobID = "validate"
)

func discoveryCohortWorkflow(event string, extra string) []byte {
	return []byte(fmt.Sprintf(`name: Portable validation
on:
  %s:%s
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@%s
        with:
          persist-credentials: false
      - uses: actions/setup-python@%s
        with:
          python-version: "3.12"
      - run: python3 --version
      - run: python3 -m unittest discover -v
`, event, extra, cohortAuditCheckoutSHA, cohortAuditSetupPythonSHA))
}

type discoveryCohortResolver struct {
	refs       map[string]string
	trees      map[string]string
	parents    map[string][]string
	files      map[string][]byte
	prFiles    []string
	prErr      error
	compare    []string
	compareErr error
}

func discoveryCohortKey(parts ...string) string { return strings.Join(parts, "|") }

func (f *discoveryCohortResolver) GetCommitTree(_ context.Context, owner, repo, commitSHA string) (string, error) {
	tree, ok := f.trees[discoveryCohortKey(owner, repo, commitSHA)]
	if !ok {
		return "", errors.New("missing tree fixture")
	}
	return tree, nil
}

func (f *discoveryCohortResolver) GetCommitParents(_ context.Context, owner, repo, commitSHA string) ([]string, error) {
	parents, ok := f.parents[discoveryCohortKey(owner, repo, commitSHA)]
	if !ok {
		return nil, errors.New("missing parents fixture")
	}
	return append([]string(nil), parents...), nil
}

func (f *discoveryCohortResolver) GetRefHead(_ context.Context, owner, repo, ref string) (string, error) {
	head, ok := f.refs[discoveryCohortKey(owner, repo, ref)]
	if !ok {
		return "", errors.New("missing ref fixture")
	}
	return head, nil
}

func (f *discoveryCohortResolver) GetRepositoryIdentity(_ context.Context, owner, repo string) (int64, string, error) {
	if owner == "GroepOnline" && repo == "design-system" {
		return 1322419725, "public", nil
	}
	return 0, "", errors.New("missing repository identity fixture")
}

func (f *discoveryCohortResolver) GetFileContent(_ context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	content, ok := f.files[discoveryCohortKey(owner, repo, filePath, commitSHA)]
	if !ok {
		return nil, "", errors.New("missing file fixture")
	}
	return content, gitBlobSHA1(content), nil
}

func (f *discoveryCohortResolver) ListPullRequestFiles(context.Context, string, string, int) ([]string, error) {
	if f.prErr != nil {
		return nil, f.prErr
	}
	return append([]string(nil), f.prFiles...), nil
}

func (f *discoveryCohortResolver) CompareCommitFiles(context.Context, string, string, string, string) ([]string, string, error) {
	if f.compareErr != nil {
		return nil, "", f.compareErr
	}
	return append([]string(nil), f.compare...), "ahead", nil
}

type discoveryCohortClassifier struct {
	reports map[string]*bridgeworkflow.WorkflowClassificationReport
	err     error
}

func (f discoveryCohortClassifier) ClassifyWorkflow(_ context.Context, _, headSHA, _ string) (*bridgeworkflow.WorkflowClassificationReport, error) {
	if f.err != nil {
		return nil, f.err
	}
	report, ok := f.reports[headSHA]
	if !ok {
		return nil, fmt.Errorf("missing classification fixture for %s", headSHA)
	}
	return report, nil
}

func discoveryCohortClassification(repo, headSHA, treeSHA, event string, content []byte, capabilities *bridgeworkflow.WorkflowClassificationCapabilities, findings []string) *bridgeworkflow.WorkflowClassificationReport {
	return &bridgeworkflow.WorkflowClassificationReport{
		SchemaVersion:    bridgeworkflow.CIRunnersClassificationSchemaVersion,
		Mode:             bridgeworkflow.CIRunnersClassificationMode,
		ObservedAt:       discoveryCohortObservedAt,
		Repository:       repo,
		HeadSHA:          headSHA,
		TreeSHA:          treeSHA,
		Status:           "OBSERVED",
		AdmissionReady:   false,
		FreshnessCheck:   "REQUIRED_BEFORE_EXECUTION",
		RequiredControls: append([]string{}, bridgeworkflow.RequiredClassificationControls...),
		Workflows: []bridgeworkflow.WorkflowClassificationWorkflow{{
			Workflow:           discoveryCohortWorkflowPath,
			TriggerEvents:      []string{event},
			ExecutionSemantics: bridgeworkflow.ClassificationExecutionSemantics([]string{event}),
			EventSemantics:     map[string]string{event: bridgeworkflow.ClassificationEventSemantics(event)},
			BlobSHA:            gitBlobSHA1(content),
		}},
		Jobs: []bridgeworkflow.WorkflowClassificationJob{{
			Workflow:                 discoveryCohortWorkflowPath,
			Job:                      discoveryCohortPortableJobID,
			Shape:                    "JOB",
			SelectorState:            "STATIC",
			Selectors:                cleanWorkflowSelectorsForTests(),
			TargetUntrustedEphemeral: true,
			Capabilities:             capabilities,
			FindingCodes:             findings,
		}},
	}
}

func discoveryCohortReportJSON(includeFork bool) string {
	candidateCount := 2
	fork := ""
	if includeFork {
		candidateCount = 3
		fork = fmt.Sprintf(`,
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
					"draft":false,
					"same_repository":false,
					"repository_id":1001,
					"head_repo":"other/repo",
					"head_repo_id":2002,
					"base_repo":"org/repo",
					"base_repo_id":1001,
					"base_repository_exact":true,
					"base_ref":"main"
				}`, discoveryCohortOtherHeadSHA)
	}
	return fmt.Sprintf(`{
		"schema_version":1,
		"mode":"READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION",
		"observed_at":%q,
		"repositories_total":1,
		"repositories_by_status":{"OBSERVED":1},
		"source_candidates":%d,
		"required_controls":[
			"treat every item as a current-state observation, not proof that a new event occurred",
			"dedupe by repository, source type, ref or pull number and exact head SHA in the consumer ledger",
			"compare the candidate head with the current branch/pull-request head immediately before execution",
			"classify workflow jobs for secrets, write authority, deployment environments, artifacts, provenance, sudo and docker before execution",
			"execute only within the admitted trust/capability class of the selected route",
			"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks"
		],
		"repositories":[{
			"repository":"org/repo",
			"repository_id":1001,
			"status":"OBSERVED",
			"visibility":"private",
			"private":true,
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
					"base_sha":%q
				}%s
			]
		}]
	}`, discoveryCohortObservedAt, candidateCount, discoveryCohortHeadSHA, discoveryCohortTreeSHA, discoveryCohortPRHeadSHA, discoveryCohortPRTreeSHA, discoveryCohortBaseSHA, fork)
}

func discoveryCohortResolverFixture(pushContent, pullContent []byte) *discoveryCohortResolver {
	repo := "repo"
	return &discoveryCohortResolver{
		refs: map[string]string{
			discoveryCohortKey("org", repo, "refs/heads/main"):   discoveryCohortHeadSHA,
			discoveryCohortKey("org", repo, "refs/pull/7/merge"): discoveryCohortMergeSHA,
		},
		trees: map[string]string{
			discoveryCohortKey("org", repo, discoveryCohortHeadSHA):  discoveryCohortTreeSHA,
			discoveryCohortKey("org", repo, discoveryCohortMergeSHA): discoveryCohortMergeTreeSHA,
		},
		parents: map[string][]string{
			discoveryCohortKey("org", repo, discoveryCohortMergeSHA): {discoveryCohortBaseSHA, discoveryCohortPRHeadSHA},
		},
		files: map[string][]byte{
			discoveryCohortKey("org", repo, discoveryCohortWorkflowPath, discoveryCohortHeadSHA):  pushContent,
			discoveryCohortKey("org", repo, discoveryCohortWorkflowPath, discoveryCohortMergeSHA): pullContent,
		},
	}
}

func discoveryCohortClassifierFixture(pushContent, pullContent []byte) discoveryCohortClassifier {
	return discoveryCohortClassifier{reports: map[string]*bridgeworkflow.WorkflowClassificationReport{
		discoveryCohortHeadSHA:  discoveryCohortClassification("org/repo", discoveryCohortHeadSHA, discoveryCohortTreeSHA, "push", pushContent, cleanWorkflowCapabilitiesForTests(), []string{}),
		discoveryCohortMergeSHA: discoveryCohortClassification("org/repo", discoveryCohortMergeSHA, discoveryCohortMergeTreeSHA, "pull_request", pullContent, cleanWorkflowCapabilitiesForTests(), []string{}),
	}}
}

func TestAuditDiscoveryCohortSelectsPushAndPullPortableCandidates(t *testing.T) {
	pushContent := discoveryCohortWorkflow("push", "\n    branches: [main]")
	pullContent := discoveryCohortWorkflow("pull_request", "")
	report, err := parseSourceDiscoveryReportForAudit([]byte(discoveryCohortReportJSON(true)))
	if err != nil {
		t.Fatalf("discovery fixture rejected: %v", err)
	}
	audit, err := auditDiscoveryCohort(context.Background(), report, discoveryCohortResolverFixture(pushContent, pullContent), discoveryCohortClassifierFixture(pushContent, pullContent))
	if err != nil {
		t.Fatalf("discovery cohort audit failed: %v", err)
	}
	if audit.Counts.CandidatesSeen != 3 || audit.Counts.CandidatesAudited != 2 || audit.Counts.CandidatesBlocked != 1 || audit.Counts.CandidatesUnverified != 0 {
		t.Fatalf("unexpected candidate counts: %+v candidates=%+v", audit.Counts, audit.Repositories[0].Candidates)
	}
	if audit.Counts.JobsSeen != 2 || audit.Counts.JobsPortableCandidates != 2 || audit.Counts.JobsBindingBlocked != 0 || audit.Counts.JobsResolutionUnverified != 0 {
		t.Fatalf("unexpected job counts: %+v", audit.Counts)
	}
	repo := audit.Repositories[0]
	if repo.Candidates[0].ExecutionHeadSHA != discoveryCohortHeadSHA || repo.Candidates[1].ExecutionHeadSHA != discoveryCohortMergeSHA || repo.Candidates[1].ExecutionTreeSHA != discoveryCohortMergeTreeSHA {
		t.Fatalf("execution provenance mismatch: %+v", repo.Candidates)
	}
	if repo.Candidates[2].Status != "candidate_blocked" || repo.Candidates[2].Blocker != "tree_resolution_blocked" {
		t.Fatalf("fork candidate was not blocked exactly: %+v", repo.Candidates[2])
	}
	for _, candidate := range repo.Candidates[:2] {
		if len(candidate.Jobs) != 1 || candidate.Jobs[0].Status != "portable_candidate" || candidate.Jobs[0].SelectorCommand != "python3 --version" {
			t.Fatalf("portable candidate evidence mismatch: %+v", candidate.Jobs)
		}
	}
}

func TestAuditDiscoveryCohortEvaluatesDeterministicJobIfBeforeUnsupportedShape(t *testing.T) {
	pushContent := []byte(strings.Replace(string(discoveryCohortWorkflow("push", "\n    branches: [main]")), "  validate:\n", "  validate:\n    if: github.event_name == 'pull_request'\n    needs: [upstream]\n", 1))
	pullContent := []byte(strings.Replace(string(discoveryCohortWorkflow("pull_request", "")), "  validate:\n", "  validate:\n    if: github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository\n", 1))
	report, err := parseSourceDiscoveryReportForAudit([]byte(discoveryCohortReportJSON(false)))
	if err != nil {
		t.Fatalf("discovery fixture rejected: %v", err)
	}
	audit, err := auditDiscoveryCohort(context.Background(), report, discoveryCohortResolverFixture(pushContent, pullContent), discoveryCohortClassifierFixture(pushContent, pullContent))
	if err != nil {
		t.Fatalf("discovery cohort audit failed: %v", err)
	}
	pushJob := audit.Repositories[0].Candidates[0].Jobs[0]
	pullJob := audit.Repositories[0].Candidates[1].Jobs[0]
	if pushJob.Status != "event_not_triggered" || pushJob.Blocker != "workflow_job_if_excluded" {
		t.Fatalf("false deterministic job if did not skip before unsupported job shape: %+v", pushJob)
	}
	if pullJob.Status != "portable_candidate" || pullJob.SelectorCommand != "python3 --version" {
		t.Fatalf("true deterministic same-repository guard was not portable: %+v", pullJob)
	}
	if audit.Counts.JobsEventInapplicable != 1 || audit.Counts.JobsPortableCandidates != 1 || audit.Counts.JobsBindingBlocked != 0 {
		t.Fatalf("unexpected deterministic-if counts: %+v", audit.Counts)
	}
}

func TestAuditDiscoveryCohortKeepsPathFilterUnverifiedWithoutPushBefore(t *testing.T) {
	pushContent := discoveryCohortWorkflow("push", "\n    branches: [main]\n    paths: [scripts/**]")
	pullContent := discoveryCohortWorkflow("pull_request", "")
	report, err := parseSourceDiscoveryReportForAudit([]byte(discoveryCohortReportJSON(false)))
	if err != nil {
		t.Fatalf("discovery fixture rejected: %v", err)
	}
	resolver := discoveryCohortResolverFixture(pushContent, pullContent)
	audit, err := auditDiscoveryCohort(context.Background(), report, resolver, discoveryCohortClassifierFixture(pushContent, pullContent))
	if err != nil {
		t.Fatalf("discovery cohort audit failed: %v", err)
	}
	pushJob := audit.Repositories[0].Candidates[0].Jobs[0]
	if pushJob.Status != "resolution_unverified" || pushJob.Blocker != "workflow_filter_binding_unverified" {
		t.Fatalf("missing push before was not fail-closed unverified: %+v", pushJob)
	}
	if audit.Counts.JobsResolutionUnverified != 1 || audit.Counts.JobsPortableCandidates != 1 {
		t.Fatalf("unexpected filtered counts: %+v", audit.Counts)
	}
}

func TestAuditDiscoveryCohortBlocksCapabilityAndPullPathMismatch(t *testing.T) {
	pushContent := discoveryCohortWorkflow("push", "\n    branches: [main]")
	pullContent := discoveryCohortWorkflow("pull_request", "\n    paths: [scripts/**]")
	report, err := parseSourceDiscoveryReportForAudit([]byte(discoveryCohortReportJSON(false)))
	if err != nil {
		t.Fatalf("discovery fixture rejected: %v", err)
	}
	capabilities := cleanWorkflowCapabilitiesForTests()
	capabilities.SecretReferences = []string{"TOKEN"}
	classifier := discoveryCohortClassifier{reports: map[string]*bridgeworkflow.WorkflowClassificationReport{
		discoveryCohortHeadSHA:  discoveryCohortClassification("org/repo", discoveryCohortHeadSHA, discoveryCohortTreeSHA, "push", pushContent, capabilities, []string{"SECRET_REFERENCE"}),
		discoveryCohortMergeSHA: discoveryCohortClassification("org/repo", discoveryCohortMergeSHA, discoveryCohortMergeTreeSHA, "pull_request", pullContent, cleanWorkflowCapabilitiesForTests(), []string{}),
	}}
	resolver := discoveryCohortResolverFixture(pushContent, pullContent)
	resolver.prFiles = []string{"README.md"}
	audit, err := auditDiscoveryCohort(context.Background(), report, resolver, classifier)
	if err != nil {
		t.Fatalf("discovery cohort audit failed: %v", err)
	}
	pushJob := audit.Repositories[0].Candidates[0].Jobs[0]
	pullJob := audit.Repositories[0].Candidates[1].Jobs[0]
	if pushJob.Status != "capability_blocked" || pushJob.Blocker != "workflow_capability_blocked" {
		t.Fatalf("secret capability was not blocked: %+v", pushJob)
	}
	if pullJob.Status != "binding_blocked" || pullJob.Blocker != "workflow_filter_binding_invalid" {
		t.Fatalf("pull path mismatch was not blocked exactly: %+v", pullJob)
	}
}

func TestParseDiscoveryCohortAuditRejectsMissingSameRepositoryBaseSHA(t *testing.T) {
	body := strings.Replace(discoveryCohortReportJSON(false), `"base_sha":"`+discoveryCohortBaseSHA+`"`, `"base_sha":""`, 1)
	if _, err := parseSourceDiscoveryReportForAudit([]byte(body)); err == nil || !strings.Contains(err.Error(), "base_sha exact provenance is required") {
		t.Fatalf("missing same-repository base provenance was accepted: %v", err)
	}
}

func TestParseDiscoveryCohortAuditRejectsZeroSameRepositoryBaseSHA(t *testing.T) {
	body := strings.Replace(discoveryCohortReportJSON(false), `"base_sha":"`+discoveryCohortBaseSHA+`"`, `"base_sha":"`+strings.Repeat("0", 40)+`"`, 1)
	if _, err := parseSourceDiscoveryReportForAudit([]byte(body)); err == nil || !strings.Contains(err.Error(), "base_sha must be exact non-zero lowercase provenance") {
		t.Fatalf("zero same-repository base provenance was accepted: %v", err)
	}
}

func TestParseDiscoveryCohortAuditAcceptsPartialCoverageAsMeasurementEvidence(t *testing.T) {
	body := strings.Replace(discoveryCohortReportJSON(false), `"status":"OBSERVED"`, `"status":"PARTIAL"`, 1)
	body = strings.Replace(body, `"repositories_by_status":{"OBSERVED":1}`, `"repositories_by_status":{"PARTIAL":1}`, 1)
	report, err := parseSourceDiscoveryReportForAudit([]byte(body))
	if err != nil {
		t.Fatalf("partial discovery measurement evidence was rejected: %v", err)
	}
	if report.Repositories[0].Status != "PARTIAL" {
		t.Fatalf("partial status mismatch: %+v", report.Repositories[0])
	}
}

func TestWriteDiscoveryCohortAuditReportRestrictsExistingOutputMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	report := discoveryCohortAuditReport{Kind: "chef.bridge.discovery_cohort_audit", SchemaVersion: discoveryCohortAuditSchemaVersion, Scope: "test"}
	if err := writeDiscoveryCohortAuditReport(path, report, &bytes.Buffer{}); err != nil {
		t.Fatalf("write output report: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("report output mode is %o", info.Mode().Perm())
	}
}

func TestCmdAuditDiscoveryCohortRejectsInvalidFlags(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	classifierPath := filepath.Join(dir, "classifier")
	if err := os.WriteFile(classifierPath, []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"unexpected argument": {"--discovery", "-", "--github-api-url", "http://127.0.0.1", "--github-token-file", tokenPath, "--classifier-command", classifierPath, "extra"},
		"missing required":    {"--discovery", "-"},
		"invalid timeout":     {"--discovery", "-", "--github-api-url", "http://127.0.0.1", "--github-token-file", tokenPath, "--classifier-command", classifierPath, "--http-timeout", "0s"},
		"missing discovery":   {"--discovery", filepath.Join(dir, "missing.json"), "--github-api-url", "http://127.0.0.1", "--github-token-file", tokenPath, "--classifier-command", classifierPath},
		"missing token":       {"--discovery", "-", "--github-api-url", "http://127.0.0.1", "--github-token-file", filepath.Join(dir, "missing-token"), "--classifier-command", classifierPath},
		"invalid github url":  {"--discovery", "-", "--github-api-url", "not-a-url", "--github-token-file", tokenPath, "--classifier-command", classifierPath},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if rc := CmdAuditDiscoveryCohort(args, strings.NewReader(""), &stdout, &stderr); rc == 0 {
				t.Fatalf("invalid command input accepted stdout=%s stderr=%s", stdout.String(), stderr.String())
			}
		})
	}
}

func TestDiscoveryCohortCachingResolverDelegatesRepositoryIdentity(t *testing.T) {
	resolver := discoveryCohortResolverFixture(discoveryCohortWorkflow("push", ""), discoveryCohortWorkflow("pull_request", ""))
	wrapped := newDiscoveryCohortCachingResolver(resolver)
	id, visibility, err := wrapped.GetRepositoryIdentity(context.Background(), "GroepOnline", "design-system")
	if err != nil {
		t.Fatalf("repository identity delegation failed: %v", err)
	}
	if id != 1322419725 || visibility != "public" {
		t.Fatalf("repository identity=%d/%s", id, visibility)
	}
}

func TestAuditDiscoveryCohortReportsMeasuredSecondaryCheckoutEvidence(t *testing.T) {
	secondarySHA := strings.Repeat("b", 39) + "7"
	secondaryTreeSHA := strings.Repeat("c", 40)
	secondaryStep := "      - uses: actions/checkout@" + cohortAuditCheckoutSHA + "\n        with:\n          repository: GroepOnline/design-system\n          ref: " + secondarySHA + "\n          path: .design-system-validator\n          persist-credentials: false\n"
	pushContent := []byte(strings.Replace(string(discoveryCohortWorkflow("push", "\n    branches: [main]")), "          persist-credentials: false\n      - uses: actions/setup-python", "          persist-credentials: false\n"+secondaryStep+"      - uses: actions/setup-python", 1))
	pullContent := discoveryCohortWorkflow("pull_request", "")
	resolver := discoveryCohortResolverFixture(pushContent, pullContent)
	resolver.trees[discoveryCohortKey("GroepOnline", "design-system", secondarySHA)] = secondaryTreeSHA
	report, err := parseSourceDiscoveryReportForAudit([]byte(discoveryCohortReportJSON(false)))
	if err != nil {
		t.Fatalf("discovery fixture rejected: %v", err)
	}
	audit, err := auditDiscoveryCohort(context.Background(), report, resolver, discoveryCohortClassifierFixture(pushContent, pullContent))
	if err != nil {
		t.Fatalf("discovery cohort audit failed: %v", err)
	}
	job := audit.Repositories[0].Candidates[0].Jobs[0]
	if job.Status != "portable_candidate" || len(job.SecondaryCheckouts) != 1 {
		t.Fatalf("secondary checkout candidate evidence mismatch: %+v", job)
	}
	checkout := job.SecondaryCheckouts[0]
	if checkout.Repository != "GroepOnline/design-system" || checkout.RepositoryID != 1322419725 || checkout.HeadSHA != secondarySHA || checkout.TreeSHA != secondaryTreeSHA || checkout.Path != ".design-system-validator" || checkout.FetchDepth != 1 {
		t.Fatalf("unexpected discovery secondary checkout evidence: %+v", checkout)
	}
}
