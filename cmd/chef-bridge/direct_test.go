package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	testDirectBeforeSHA    = "4444444444444444444444444444444444444444"
	testDirectHeadSHA      = "1111111111111111111111111111111111111111"
	testDirectTreeSHA      = "2222222222222222222222222222222222222222"
	testDirectBaseSHA      = "3333333333333333333333333333333333333333"
	testDirectMergeSHA     = "5555555555555555555555555555555555555555"
	testDirectMergeTreeSHA = "6666666666666666666666666666666666666666"
	testLockDigest         = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
)

func directWorkflowBlobForTests() []byte {
	return []byte(`name: CI
on: [push, pull_request]
concurrency:
  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
jobs:
  test:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
  lint:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
}

func directWorkflowBlobSHAForTests() string {
	return gitBlobSHA1(directWorkflowBlobForTests())
}

type fakeTreeResolver struct {
	tree            string
	mergeTree       string
	head            string
	err             error
	headErr         error
	mergeRefErr     error
	mergeParents    []string
	mergeParentsErr error
	fileContent     []byte
	fileSHA         string
	fileErr         error
	pullFiles       []string
	pullErr         error
	compareFiles    []string
	compareErr      error
	compareRelation string
	calls           []string
	refCalls        []string
	fileCalls       []string
	pullCalls       []int
	compareCalls    []string
}

func (f *fakeTreeResolver) GetCommitTree(_ context.Context, owner, repo, commitSHA string) (string, error) {
	f.calls = append(f.calls, owner+"/"+repo+":"+commitSHA)
	if f.err != nil {
		return "", f.err
	}
	if commitSHA == testDirectMergeSHA {
		if f.mergeTree != "" {
			return f.mergeTree, nil
		}
		return testDirectMergeTreeSHA, nil
	}
	return f.tree, nil
}

func (f *fakeTreeResolver) GetCommitParents(_ context.Context, _, _, commitSHA string) ([]string, error) {
	if f.mergeParentsErr != nil {
		return nil, f.mergeParentsErr
	}
	if commitSHA != testDirectMergeSHA {
		return nil, fmt.Errorf("unknown merge commit %s", commitSHA)
	}
	if f.mergeParents != nil {
		return append([]string(nil), f.mergeParents...), nil
	}
	return []string{testDirectBaseSHA, testDirectHeadSHA}, nil
}

func (f *fakeTreeResolver) GetRefHead(_ context.Context, owner, repo, ref string) (string, error) {
	f.refCalls = append(f.refCalls, owner+"/"+repo+":"+ref)
	if f.headErr != nil {
		return "", f.headErr
	}
	if ref == "refs/pull/7/merge" && f.mergeRefErr != nil {
		return "", f.mergeRefErr
	}
	if f.head != "" {
		return f.head, nil
	}
	if ref == "refs/pull/7/merge" {
		return testDirectMergeSHA, nil
	}
	return testDirectHeadSHA, nil
}

func (f *fakeTreeResolver) GetFileContent(_ context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	f.fileCalls = append(f.fileCalls, owner+"/"+repo+":"+filePath+":"+commitSHA)
	if f.fileErr != nil {
		return nil, "", f.fileErr
	}
	content := f.fileContent
	if content == nil {
		content = directWorkflowBlobForTests()
	}
	sha := f.fileSHA
	if sha == "" {
		sha = gitBlobSHA1(content)
	}
	return append([]byte(nil), content...), sha, nil
}

func (f *fakeTreeResolver) ListPullRequestFiles(_ context.Context, _, _ string, pullNumber int) ([]string, error) {
	f.pullCalls = append(f.pullCalls, pullNumber)
	if f.pullErr != nil {
		return nil, f.pullErr
	}
	return append([]string(nil), f.pullFiles...), nil
}

func (f *fakeTreeResolver) CompareCommitFiles(_ context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error) {
	f.compareCalls = append(f.compareCalls, owner+"/"+repo+":"+beforeSHA+"..."+afterSHA)
	if f.compareErr != nil {
		return nil, "", f.compareErr
	}
	relation := f.compareRelation
	if relation == "" {
		relation = "ahead"
	}
	return append([]string(nil), f.compareFiles...), relation, nil
}

type fakeWorkflowClassifier struct {
	report *workflowClassificationReport
	err    error
	calls  []string
}

func (f *fakeWorkflowClassifier) ClassifyWorkflow(_ context.Context, repo, headSHA, treeSHA string) (*workflowClassificationReport, error) {
	f.calls = append(f.calls, repo+":"+headSHA+":"+treeSHA)
	if f.err != nil {
		return nil, f.err
	}
	if f.report == nil {
		return nil, nil
	}
	report := *f.report
	report.HeadSHA = headSHA
	report.TreeSHA = treeSHA
	return &report, nil
}

func cleanWorkflowSelectorsForTests() []workflowClassificationSelector {
	return []workflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}}
}

func cleanWorkflowCapabilitiesForTests() *workflowClassificationCapabilities {
	return &workflowClassificationCapabilities{
		WritePermissions:     []string{},
		PermissionResolution: "JOB_EXPLICIT",
		SecretReferences:     []string{},
	}
}

func directWorkflowClassificationReportForTests(events ...string) *workflowClassificationReport {
	triggerEvent := "pull_request"
	if len(events) != 0 {
		triggerEvent = events[0]
	}
	return &workflowClassificationReport{
		SchemaVersion:    ciRunnersClassificationSchemaVersion,
		Mode:             ciRunnersClassificationMode,
		ObservedAt:       "2026-12-10T22:00:00Z",
		Repository:       "org/repo",
		HeadSHA:          testDirectHeadSHA,
		TreeSHA:          testDirectTreeSHA,
		Status:           "OBSERVED",
		AdmissionReady:   false,
		FreshnessCheck:   "REQUIRED_BEFORE_EXECUTION",
		RequiredControls: append([]string{}, requiredClassificationControls...),
		Workflows: []workflowClassificationWorkflow{{
			Workflow:           ".github/workflows/ci.yml",
			TriggerEvents:      []string{triggerEvent},
			ExecutionSemantics: classificationExecutionSemantics([]string{triggerEvent}),
			EventSemantics:     map[string]string{triggerEvent: classificationEventSemantics(triggerEvent)},
			BlobSHA:            directWorkflowBlobSHAForTests(),
		}},
		Jobs: []workflowClassificationJob{
			{
				Workflow:                 ".github/workflows/ci.yml",
				Job:                      "test",
				Shape:                    "JOB",
				SelectorState:            "STATIC",
				Selectors:                cleanWorkflowSelectorsForTests(),
				TargetUntrustedEphemeral: true,
				Capabilities:             cleanWorkflowCapabilitiesForTests(),
				FindingCodes:             []string{},
			},
			{
				Workflow:                 ".github/workflows/ci.yml",
				Job:                      "lint",
				Shape:                    "JOB",
				SelectorState:            "STATIC",
				Selectors:                cleanWorkflowSelectorsForTests(),
				TargetUntrustedEphemeral: true,
				Capabilities:             cleanWorkflowCapabilitiesForTests(),
				FindingCodes:             []string{},
			},
		},
	}
}

func directWorkflowClassifierForTests(_ ...*testing.T) *fakeWorkflowClassifier {
	return &fakeWorkflowClassifier{report: directWorkflowClassificationReportForTests()}
}

func directTriggerJSON() string {
	return fmt.Sprintf(`{
		"events":["push","pull_request"],
		"workflow_path":".github/workflows/ci.yml",
		"job_id":"test",
		"evidence_scope":%q,
		"workload_id":"groep.online/test-verify",
		"workload_version":"v1",
		"command":"go test ./...",
		"platform":"linux/amd64",
		"lockfile_digest":%q,
		"scan_freshness_sec":0,
		"dependency_closure":[]
	}`, directEvidenceScopeArtifactCacheFreeLocal, testLockDigest)
}

func directSelectorsJSON() string {
	selector := admissionSelectors("jit_ephemeral")
	selector = strings.TrimSuffix(selector, "}]")
	return selector + fmt.Sprintf(`,"workflows":["CI"],"jobs":["test-build"],"direct_trigger":%s}]`, directTriggerJSON())
}

func directRouteInventoryForTests(t *testing.T) *directRouteInventory {
	t.Helper()
	inventory := &directRouteInventory{
		SchemaVersion: ciRunnersRoutingSchemaVersion,
		ObservedAt:    "2026-12-10",
		Routes: []directRouteEntry{{
			ID:           "generic-private-ci",
			Status:       routeStatusActiveProven,
			PlaneID:      "oci-ci-arc",
			TrustClass:   "untrusted_ephemeral_ci",
			Repositories: []string{"org/repo"},
			RunnerGroup:  "chefgroep-ci-ephemeral",
			Labels:       []string{"chefgroep-ci-oci"},
		}},
	}
	if err := inventory.validate(); err != nil {
		t.Fatal(err)
	}
	return inventory
}

func directTwoSelectorPolicyPath(t *testing.T) string {
	t.Helper()
	array := directSelectorsJSON()
	first := strings.TrimSuffix(strings.TrimPrefix(array, "["), "]")
	second := strings.Replace(first, `"name":"ci"`, `"name":"ci-second"`, 1)
	second = strings.Replace(second, `"job_id":"test"`, `"job_id":"lint"`, 1)
	second = strings.Replace(second, `"workload_id":"groep.online/test-verify"`, `"workload_id":"groep.online/lint-verify"`, 1)
	return writeFile(t, "canary-direct-two.json", policyWithVersion("1.3", "shadow", 100, "["+first+","+second+"]"))
}

func directTwoSelectorPolicy(t *testing.T) *canaryPolicy {
	t.Helper()
	policy, err := loadCanaryPolicy(directTwoSelectorPolicyPath(t))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func directPolicyPath(t *testing.T) string {
	t.Helper()
	return writeFile(t, "canary-direct.json", policyWithVersion("1.3", "shadow", 100, directSelectorsJSON()))
}

func directPolicy(t *testing.T) *canaryPolicy {
	t.Helper()
	policy, err := loadCanaryPolicy(directPolicyPath(t))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func directRepositoryJSON() string {
	return `{"full_name":"org/repo","id":1001,"private":true,"visibility":"private"}`
}

func directPushPayload() string {
	return fmt.Sprintf(`{"ref":"refs/heads/main","before":%q,"after":%q,"forced":false,"deleted":false,"repository":%s,"head_commit":{"id":%q,"tree_id":%q}}`, testDirectBeforeSHA, testDirectHeadSHA, directRepositoryJSON(), testDirectHeadSHA, testDirectTreeSHA)
}

func directPullRequestPayload(action string) string {
	state := "open"
	draft := "false"
	if action == "closed" {
		state = "closed"
	}
	if action == "converted_to_draft" {
		draft = "true"
	}
	return fmt.Sprintf(`{"action":%q,"number":7,"repository":%s,"pull_request":{"number":7,"state":%q,"draft":%s,"merged":false,"head":{"sha":%q,"ref":"feature","repo":%s},"base":{"sha":"3333333333333333333333333333333333333333","ref":"main","repo":%s}}}`, action, directRepositoryJSON(), state, draft, testDirectHeadSHA, directRepositoryJSON(), directRepositoryJSON())
}

const testDirectMergeGroupRef = "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333"

func directMergeGroupPayload(action string) string {
	return fmt.Sprintf(`{"action":%q,"repository":%s,"merge_group":{"head_sha":%q,"head_ref":%q,"base_sha":%q,"base_ref":"refs/heads/main","head_commit":{"id":%q,"tree_id":%q}}}`, action, directRepositoryJSON(), testDirectMergeSHA, testDirectMergeGroupRef, testDirectBaseSHA, testDirectMergeSHA, testDirectMergeTreeSHA)
}

func directMergeGroupWorkflowBlobForTests() []byte {
	return []byte(`name: CI
on:
  merge_group:
    types: [checks_requested]
    branches: [main]
concurrency:
  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
jobs:
  test:
    if: github.event.pull_request.draft != true
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
}

func directMergeGroupPolicy(t *testing.T) *canaryPolicy {
	t.Helper()
	selectors := strings.Replace(directSelectorsJSON(), `"events":["push","pull_request"]`, `"events":["merge_group"]`, 1)
	policy, err := loadCanaryPolicy(writeFile(t, "canary-direct-merge-group.json", policyWithVersion("1.3", "shadow", 100, selectors)))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func directMergeGroupClassifierForTests() *fakeWorkflowClassifier {
	report := directWorkflowClassificationReportForTests("merge_group")
	report.Workflows[0].BlobSHA = gitBlobSHA1(directMergeGroupWorkflowBlobForTests())
	return &fakeWorkflowClassifier{report: report}
}

func TestDecodeDirectTriggerEventPushRequiresExactTree(t *testing.T) {
	event, err := decodeDirectTriggerEvent("push", []byte(directPushPayload()), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	if err != nil {
		t.Fatal(err)
	}
	if event.Repo != "org/repo" || event.HeadSHA != testDirectHeadSHA || event.TreeSHA != testDirectTreeSHA || event.FreshnessRef != "refs/heads/main" || event.DeliveryID != "71f30b63-e1bd-d33c-e6b2-622d289b9f6d" || event.RepositoryID != 1001 || event.RepositoryVisibility != "private" || !event.RepositoryPrivate {
		t.Fatalf("event=%+v", event)
	}
	if _, err := decodeDirectTriggerEvent("push", []byte(strings.Replace(directPushPayload(), `"private":true,`, ``, 1)), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d"); err == nil {
		t.Fatal("push without repository privacy provenance accepted")
	}
	missingTree := strings.Replace(directPushPayload(), `"head_commit":{"id":"`+testDirectHeadSHA+`","tree_id":"`+testDirectTreeSHA+`"}`, `"head_commit":null`, 1)
	if _, err := decodeDirectTriggerEvent("push", []byte(missingTree), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d"); err == nil {
		t.Fatal("push without head_commit.tree_id accepted")
	}
}

func TestDecodeDirectTriggerEventRejectsInconsistentOrMissingExactBooleans(t *testing.T) {
	pushCases := map[string]string{
		"missing push forced":     strings.Replace(directPushPayload(), `"forced":false,`, ``, 1),
		"missing push deleted":    strings.Replace(directPushPayload(), `"deleted":false,`, ``, 1),
		"raw visibility mismatch": strings.Replace(directPushPayload(), `"visibility":"private"`, `"visibility":"public"`, 1),
		"raw private mismatch":    strings.Replace(directPushPayload(), `"private":true`, `"private":false`, 1),
	}
	for name, payload := range pushCases {
		if _, err := decodeDirectTriggerEvent("push", []byte(payload), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d"); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	missingMerged := strings.Replace(directPullRequestPayload("synchronize"), `"merged":false,`, ``, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(missingMerged), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without exact merged provenance accepted")
	}
	headVisibilityMismatch := strings.Replace(directPullRequestPayload("synchronize"), `"ref":"feature","repo":{"full_name":"org/repo","id":1001,"private":true,"visibility":"private"}`, `"ref":"feature","repo":{"full_name":"org/repo","id":1001,"private":true,"visibility":"public"}`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(headVisibilityMismatch), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request with inconsistent head repository visibility/privacy accepted")
	}
	basePrivateMismatch := strings.Replace(directPullRequestPayload("synchronize"), `"ref":"main","repo":{"full_name":"org/repo","id":1001,"private":true,"visibility":"private"}`, `"ref":"main","repo":{"full_name":"org/repo","id":1001,"private":false,"visibility":"private"}`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(basePrivateMismatch), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request with inconsistent base repository visibility/privacy accepted")
	}
}

func TestDecodeDirectTriggerEventRejectsNonExactDeliveryUUID(t *testing.T) {
	for _, delivery := range []string{"delivery-push", "01234567-89AB-4DEF-8123-456789ABCDEF", "01234567-89ab-4def-8123-456789abcde"} {
		if _, err := decodeDirectTriggerEvent("push", []byte(directPushPayload()), delivery); err == nil {
			t.Fatalf("push with non-exact delivery id %q accepted", delivery)
		}
	}
}

func TestDecodeDirectTriggerEventRejectsPullRequestLifecycleContradictions(t *testing.T) {
	mergedSynchronize := strings.Replace(directPullRequestPayload("synchronize"), `"merged":false`, `"merged":true`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(mergedSynchronize), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request synchronize with merged evidence accepted")
	}
	draftReady := strings.Replace(directPullRequestPayload("ready_for_review"), `"draft":false`, `"draft":true`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(draftReady), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request ready_for_review with draft evidence accepted")
	}
	nonDraftConverted := strings.Replace(directPullRequestPayload("converted_to_draft"), `"draft":true`, `"draft":false`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(nonDraftConverted), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request converted_to_draft without draft evidence accepted")
	}
	closedMerged := strings.Replace(directPullRequestPayload("closed"), `"merged":false`, `"merged":true`, 1)
	event, err := decodeDirectTriggerEvent("pull_request", []byte(closedMerged), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9")
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "closed" || !event.Merged || directPullRequestLifecycleKind(event) != "cancellation" {
		t.Fatalf("closed merged event=%+v lifecycle=%q", event, directPullRequestLifecycleKind(event))
	}
}

func TestDecodeDirectTriggerEventDeletedPushIsExactNonExecutableLifecycle(t *testing.T) {
	payload := strings.Replace(directPushPayload(), `"after":"`+testDirectHeadSHA+`"`, `"after":"`+strings.Repeat("0", 40)+`"`, 1)
	payload = strings.Replace(payload, `"deleted":false`, `"deleted":true`, 1)
	event, err := decodeDirectTriggerEvent("push", []byte(payload), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	if err != nil {
		t.Fatal(err)
	}
	if !event.Deleted || event.Forced || event.HeadSHA != strings.Repeat("0", 40) {
		t.Fatalf("event=%+v", event)
	}
}

func TestDecodeDirectTriggerEventPushRequiresRefAndBefore(t *testing.T) {
	for name, payload := range map[string]string{
		"missing ref":     strings.Replace(directPushPayload(), `"ref":"refs/heads/main",`, "", 1),
		"non refs ref":    strings.Replace(directPushPayload(), `"ref":"refs/heads/main"`, `"ref":"main"`, 1),
		"pull pseudo ref": strings.Replace(directPushPayload(), `"ref":"refs/heads/main"`, `"ref":"refs/pull/1/head"`, 1),
		"tag ref":         strings.Replace(directPushPayload(), `"ref":"refs/heads/main"`, `"ref":"refs/tags/v1"`, 1),
		"missing before":  strings.Replace(directPushPayload(), `"before":"`+testDirectBeforeSHA+`",`, "", 1),
	} {
		if _, err := decodeDirectTriggerEvent("push", []byte(payload), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d"); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	created := strings.Replace(directPushPayload(), testDirectBeforeSHA, strings.Repeat("0", 40), 1)
	event, err := decodeDirectTriggerEvent("push", []byte(created), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	if err != nil {
		t.Fatal(err)
	}
	if event.Ref != "refs/heads/main" || event.Before != strings.Repeat("0", 40) {
		t.Fatalf("event=%+v", event)
	}
}

func TestDecodeDirectTriggerEventPushRejectsTreeFromDifferentHead(t *testing.T) {
	otherHead := "3333333333333333333333333333333333333333"
	payload := fmt.Sprintf(`{"ref":"refs/heads/main","before":%q,"after":%q,"forced":false,"deleted":false,"repository":%s,"head_commit":{"id":%q,"tree_id":%q}}`, testDirectBeforeSHA, testDirectHeadSHA, directRepositoryJSON(), otherHead, testDirectTreeSHA)
	if _, err := decodeDirectTriggerEvent("push", []byte(payload), "71f30b63-e1bd-d33c-e6b2-622d289b9f6d"); err == nil {
		t.Fatal("push accepted tree provenance from a different head commit")
	}
}

func TestDecodeDirectTriggerEventPullRequestRequiresActionProvenance(t *testing.T) {
	payload := strings.Replace(directPullRequestPayload("opened"), `"action":"opened",`, "", 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(payload), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without action accepted")
	}
}

func TestDecodeDirectTriggerEventPullRequestIdentity(t *testing.T) {
	event, err := decodeDirectTriggerEvent("pull_request", []byte(directPullRequestPayload("synchronize")), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9")
	if err != nil {
		t.Fatal(err)
	}
	if event.HeadSHA != testDirectHeadSHA || event.BaseSHA != "3333333333333333333333333333333333333333" || event.TreeSHA != "" || event.FreshnessRef != "refs/heads/feature" || event.Action != "synchronize" || event.RepositoryID != 1001 || event.RepositoryVisibility != "private" || !event.RepositoryPrivate {
		t.Fatalf("event=%+v", event)
	}
	missingBaseSHA := strings.Replace(directPullRequestPayload("synchronize"), `"sha":"3333333333333333333333333333333333333333",`, ``, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(missingBaseSHA), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without exact base SHA accepted")
	}
	missingDraft := strings.Replace(directPullRequestPayload("synchronize"), `"draft":false,`, ``, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(missingDraft), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without exact draft provenance accepted")
	}
	forked := strings.Replace(directPullRequestPayload("synchronize"), `"repo":`+directRepositoryJSON(), `"repo":{"full_name":"other/repo","id":2002,"private":true,"visibility":"private"}`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(forked), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("forked pull_request head accepted in direct trigger scope")
	}
	sameNameDifferentHeadID := strings.Replace(directPullRequestPayload("synchronize"), `"repo":`+directRepositoryJSON(), `"repo":{"full_name":"org/repo","id":2002,"private":true,"visibility":"private"}`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(sameNameDifferentHeadID), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("same-name pull_request head repository with conflicting id accepted")
	}
	sameNameDifferentBaseID := strings.Replace(directPullRequestPayload("synchronize"), `"base":{"sha":"3333333333333333333333333333333333333333","ref":"main","repo":`+directRepositoryJSON()+`}`, `"base":{"sha":"3333333333333333333333333333333333333333","ref":"main","repo":{"full_name":"org/repo","id":2002,"private":true,"visibility":"private"}}`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(sameNameDifferentBaseID), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("same-name pull_request base repository with conflicting id accepted")
	}
	missingRepositoryID := strings.Replace(directPullRequestPayload("synchronize"), `"id":1001,`, ``, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(missingRepositoryID), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without positive repository id accepted")
	}
	for name, repo := range map[string]string{"whitespace": "org /repo", "unicode": "org/répo", "empty owner": "/repo"} {
		payload := strings.Replace(directPullRequestPayload("synchronize"), `"full_name":"org/repo"`, `"full_name":"`+repo+`"`, 1)
		if _, err := decodeDirectTriggerEvent("pull_request", []byte(payload), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
			t.Fatalf("pull_request with %s repository identity accepted", name)
		}
	}
}

func TestDecodeDirectTriggerEventPullRequestRequiresExactNumber(t *testing.T) {
	withoutNumber := strings.Replace(directPullRequestPayload("opened"), `"number":7,`, "", 1)
	withoutNumber = strings.Replace(withoutNumber, `"pull_request":{"number":7,`, `"pull_request":{`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(withoutNumber), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without exact number accepted")
	}
	conflicting := strings.Replace(directPullRequestPayload("opened"), `"pull_request":{"number":7,`, `"pull_request":{"number":8,`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(conflicting), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request with conflicting root/object numbers accepted")
	}
	objectOnly := strings.Replace(directPullRequestPayload("opened"), `"number":7,`, "", 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(objectOnly), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request with missing outer number accepted")
	}
	nestedOnly := strings.Replace(directPullRequestPayload("opened"), `"pull_request":{"number":7,`, `"pull_request":{`, 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(nestedOnly), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request with missing nested number accepted")
	}
}

func TestExecuteDirectAdmissionsSkipsDeletedPushBeforeResolution(t *testing.T) {
	event := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", FreshnessRef: "refs/heads/main", HeadSHA: strings.Repeat("0", 40), Deleted: true}
	reports, code := executeDirectAdmissions(context.Background(), "test", directPolicy(t), event, nil, nil, nil, "", nil, io.Discard)
	if code != 0 || len(reports) != 1 || reports[0].AdmissionReason != "lifecycle_not_triggered" || reports[0].Posted {
		t.Fatalf("code=%d reports=%+v", code, reports)
	}
}

func TestDirectAdmissionIdempotencySeparatesSourceIdentity(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	push := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	pull := directTriggerEvent{Event: "pull_request", Repo: "org/repo", Ref: "feature", PullNumber: 7, HeadSHA: testDirectHeadSHA}
	if directAdmissionIdempotencyKey(push, trigger) == directAdmissionIdempotencyKey(pull, trigger) {
		t.Fatal("push and pull_request source identities collapsed into one idempotency key")
	}
	movedBranch := push
	movedBranch.Ref = "refs/heads/other"
	if directAdmissionIdempotencyKey(push, trigger) == directAdmissionIdempotencyKey(movedBranch, trigger) {
		t.Fatal("push branch identity is absent from idempotency key")
	}
}

func TestDirectAdmissionIdempotencyKeyIncludesExactRepositoryID(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	event := directTriggerEvent{Event: "push", Repo: "org/repo", RepositoryID: 1001, Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	first := directAdmissionIdempotencyKey(event, trigger)
	event.RepositoryID = 2002
	second := directAdmissionIdempotencyKey(event, trigger)
	if first == second {
		t.Fatalf("repository recreate identities share idempotency key %q", first)
	}
}

func TestDirectJobImpactUsesDeterministicNoScanSentinel(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &portableWorkflowExecutionBinding{Command: trigger.Command}
	first := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	second := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if !first.ScannedAt.Equal(time.Unix(0, 0).UTC()) {
		t.Fatalf("direct impact scanned_at=%s, want deterministic no-scan epoch", first.ScannedAt)
	}
	firstJSON, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	secondJSON, err := json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	if string(firstJSON) != string(secondJSON) {
		t.Fatal("direct impact payload is nondeterministic for one immutable exact-head source event")
	}
}

func TestDecodeDirectTriggerEventPullRequestRequiresHeadRef(t *testing.T) {
	payload := strings.Replace(directPullRequestPayload("opened"), `"ref":"feature",`, "", 1)
	if _, err := decodeDirectTriggerEvent("pull_request", []byte(payload), "50d5cb38-7b21-ed3e-beb3-6e6f717a68e9"); err == nil {
		t.Fatal("pull_request without exact head ref accepted")
	}
}

func TestDirectPolicyValidation(t *testing.T) {
	if _, err := loadCanaryPolicy(directPolicyPath(t)); err != nil {
		t.Fatalf("valid direct policy rejected: %v", err)
	}
	oldSchema := writeFile(t, "direct-old-schema.json", policyWithVersion("1.2", "shadow", 100, directSelectorsJSON()))
	if _, err := loadCanaryPolicy(oldSchema); err == nil {
		t.Fatal("direct trigger accepted without schema 1.3")
	}
	unscoped := strings.Replace(directSelectorsJSON(), `,"workflows":["CI"],"jobs":["test-build"]`, "", 1)
	unscopedPath := writeFile(t, "direct-unscoped.json", policyWithVersion("1.3", "shadow", 100, unscoped))
	if _, err := loadCanaryPolicy(unscopedPath); err == nil {
		t.Fatal("direct trigger without workflow/job compatibility constraints accepted")
	}
	upperDigest := strings.Replace(directSelectorsJSON(), testLockDigest, strings.ToUpper(testLockDigest), 1)
	upperPath := writeFile(t, "direct-upper-digest.json", policyWithVersion("1.3", "shadow", 100, upperDigest))
	if _, err := loadCanaryPolicy(upperPath); err == nil {
		t.Fatal("uppercase sha256 lockfile digest accepted")
	}
	badWorkflowPath := strings.Replace(directSelectorsJSON(), `".github/workflows/ci.yml"`, `"deploy/ci.yml"`, 1)
	badWorkflowPathPath := writeFile(t, "direct-bad-workflow-path.json", policyWithVersion("1.3", "shadow", 100, badWorkflowPath))
	if _, err := loadCanaryPolicy(badWorkflowPathPath); err == nil {
		t.Fatal("non-canonical direct workflow path accepted")
	}
	badPlatform := strings.Replace(directSelectorsJSON(), `"platform":"linux/amd64"`, `"platform":"Linux amd64"`, 1)
	badPlatformPath := writeFile(t, "direct-bad-platform.json", policyWithVersion("1.3", "shadow", 100, badPlatform))
	if _, err := loadCanaryPolicy(badPlatformPath); err == nil {
		t.Fatal("non GOOS/GOARCH direct platform accepted")
	}
	badScope := strings.Replace(directSelectorsJSON(), directEvidenceScopeArtifactCacheFreeLocal, "full-artifact-cache", 1)
	badPath := writeFile(t, "direct-bad-scope.json", policyWithVersion("1.3", "shadow", 100, badScope))
	if _, err := loadCanaryPolicy(badPath); err == nil {
		t.Fatal("non artifact/cache-free direct evidence scope accepted")
	}
	var selectors []map[string]any
	if err := json.Unmarshal([]byte(directSelectorsJSON()), &selectors); err != nil {
		t.Fatal(err)
	}
	delete(selectors[0], "admission")
	withoutAdmissionRaw, err := json.Marshal(selectors)
	if err != nil {
		t.Fatal(err)
	}
	withoutAdmission := string(withoutAdmissionRaw)
	withoutAdmissionPath := writeFile(t, "direct-no-admission.json", policyWithVersion("1.3", "shadow", 100, withoutAdmission))
	if _, err := loadCanaryPolicy(withoutAdmissionPath); err == nil {
		t.Fatal("direct trigger without admission mapping accepted")
	}
	externalAdmission := strings.Replace(directSelectorsJSON(), `"handoff_mode":"jit_ephemeral"`, `"handoff_mode":"external-ci"`, 1)
	externalAdmissionPath := writeFile(t, "direct-external-admission.json", policyWithVersion("1.3", "shadow", 100, externalAdmission))
	if _, err := loadCanaryPolicy(externalAdmissionPath); err == nil {
		t.Fatal("direct trigger with non-local handoff accepted")
	}
}

func TestResolvePullRequestMergeTreeFailClosedBoundaries(t *testing.T) {
	baseEvent := func() directTriggerEvent {
		return directTriggerEvent{Repo: "org/repo", Event: "pull_request", PullNumber: 7, BaseSHA: testDirectBaseSHA, HeadSHA: testDirectHeadSHA}
	}
	tests := []struct {
		name      string
		resolver  *fakeTreeResolver
		wantMerge bool
		wantStale bool
	}{
		{name: "missing merge ref", resolver: &fakeTreeResolver{mergeRefErr: errors.New("not found")}, wantMerge: true},
		{name: "parent readback failure", resolver: &fakeTreeResolver{mergeParentsErr: errors.New("parents unavailable")}},
		{name: "wrong parent order", resolver: &fakeTreeResolver{mergeParents: []string{testDirectHeadSHA, testDirectBaseSHA}}, wantStale: true},
		{name: "single parent", resolver: &fakeTreeResolver{mergeParents: []string{testDirectBaseSHA}}, wantStale: true},
		{name: "moved candidate parent", resolver: &fakeTreeResolver{mergeParents: []string{testDirectBaseSHA, strings.Repeat("9", 40)}}, wantStale: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := baseEvent()
			err := resolvePullRequestMergeTree(context.Background(), &event, tt.resolver)
			if err == nil {
				t.Fatal("invalid merge evidence unexpectedly accepted")
			}
			if errors.Is(err, errMergeRefMissing) != tt.wantMerge || errors.Is(err, errStaleSourceHead) != tt.wantStale {
				t.Fatalf("err=%v merge=%v stale=%v", err, errors.Is(err, errMergeRefMissing), errors.Is(err, errStaleSourceHead))
			}
			if event.MergeSHA != "" || event.MergeTreeSHA != "" || event.MergeRef != "" || event.FreshnessRef != "" {
				t.Fatalf("invalid merge evidence mutated event: %+v", event)
			}
		})
	}
}

func TestWebhookIngressDirectPullRequestPostsCanonicalImpactJob(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	payload := directPullRequestPayload("synchronize")

	for _, deliveryID := range []string{"42736220-7a79-c825-26fd-a723a759d57d", "65f52a48-2286-a4e8-ca32-702dc6438914"} {
		req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", deliveryID)
		status, body := serveIngress(handler, req)
		if status != http.StatusOK {
			t.Fatalf("status=%d body=%q", status, body)
		}
		response := decodeIngressResponse(t, body)
		if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
			t.Fatalf("response=%+v", response)
		}
	}
	if len(resolver.calls) != 2 || resolver.calls[0] != "org/repo:"+testDirectMergeSHA {
		t.Fatalf("resolver calls=%v", resolver.calls)
	}
	if len(resolver.refCalls) != 2 || resolver.refCalls[0] != "org/repo:refs/pull/7/merge" || resolver.refCalls[1] != "org/repo:refs/pull/7/merge" {
		t.Fatalf("merge ref calls=%v", resolver.refCalls)
	}
	if len(resolver.fileCalls) != 2 || resolver.fileCalls[0] != "org/repo:.github/workflows/ci.yml:"+testDirectMergeSHA || resolver.fileCalls[1] != "org/repo:.github/workflows/ci.yml:"+testDirectMergeSHA {
		t.Fatalf("workflow file calls=%v", resolver.fileCalls)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("control posts=%d, want 2 idempotent retries", len(rec.requests))
	}
	key := "github-direct:org/repo:1001:pull_request:pull/7:" + testDirectMergeSHA + ":.github/workflows/ci.yml:test"
	if rec.policyRequests != 2 {
		t.Fatalf("policy preflights=%d, want one per redelivery", rec.policyRequests)
	}
	for i, req := range rec.requests {
		if got := req.Header.Get("Idempotency-Key"); got != key {
			t.Fatalf("request[%d] idempotency key=%q want %q", i, got, key)
		}
		if !strings.Contains(req.Query, "expected_dispatch_mode=shadow") {
			t.Fatalf("request[%d] query=%q missing expected dispatch mode evidence", i, req.Query)
		}
	}
	var body controlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.Impact == nil {
		t.Fatal("direct admission did not submit canonical impact evidence")
	}
	impact := body.Impact
	if impact.Repo != "org/repo" || impact.RepositoryID != 1001 || impact.HeadSHA != testDirectMergeSHA || impact.TreeSHA != testDirectMergeTreeSHA {
		t.Fatalf("impact provenance=%+v", impact)
	}
	if impact.CurrentHeadSHA != "" {
		t.Fatalf("direct admission falsely asserted current branch freshness: %+v", impact)
	}
	if impact.FreshnessRef != "refs/pull/7/merge" {
		t.Fatalf("impact freshness ref=%+v", impact)
	}
	if impact.Command != portableWorkflowShellSequence([]portableWorkflowRunScript{{script: "go test ./..."}}) || impact.Platform != "linux/amd64" || impact.LockfileDigest != testLockDigest {
		t.Fatalf("impact workload=%+v", impact)
	}
	if !impact.UnknownChanges || impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("impact conservative closure=%+v", impact)
	}
	if impact.SourceEvent == nil {
		t.Fatal("direct admission omitted canonical source-event workflow manifest")
	}
	manifest := impact.SourceEvent
	if manifest.EventType != "pull_request" || manifest.Ref != "feature" || manifest.PullNumber != 7 {
		t.Fatalf("source manifest event=%+v", manifest)
	}
	if manifest.WorkflowPath != ".github/workflows/ci.yml" || manifest.WorkflowJobID != "test" || manifest.WorkflowBlobSHA != directWorkflowBlobSHAForTests() {
		t.Fatalf("source manifest workflow=%+v", manifest)
	}
	if manifest.ExecutionSemantics != "CANDIDATE_MERGE_EVENT" || manifest.SelectorState != "STATIC" || !manifest.TargetUntrustedEphemeral || len(manifest.FindingCodes) != 0 {
		t.Fatalf("source manifest classification=%+v", manifest)
	}
	if len(manifest.Selectors) != 1 || manifest.Selectors[0].Group != nil || len(manifest.Selectors[0].Labels) != 1 || manifest.Selectors[0].Labels[0] != "chefgroep-ci-oci" {
		t.Fatalf("source manifest selectors=%+v", manifest.Selectors)
	}
	if manifest.Concurrency == nil || manifest.Concurrency.Group != "CI-7" || !manifest.Concurrency.CancelInProgress {
		t.Fatalf("source manifest concurrency=%+v", manifest.Concurrency)
	}
	if manifest.Capabilities == nil || len(manifest.Capabilities.WritePermissions) != 0 || len(manifest.Capabilities.SecretReferences) != 0 || manifest.Capabilities.Environment || manifest.Capabilities.ActionsArtifactDependency || manifest.Capabilities.ProvenanceAttestation {
		t.Fatalf("source manifest capabilities=%+v", manifest.Capabilities)
	}
	if manifest.ClassificationMode != domain.ImpactWorkflowClassificationMode || manifest.ClassificationSchemaVersion != 1 || manifest.ClassificationObservedAt.IsZero() {
		t.Fatalf("source manifest classification provenance=%+v", manifest)
	}
	now := time.Now().UTC()
	canonical := domain.Job{
		Envelope: domain.Envelope{
			ID: "job_01KE5Q8600YP1F1M7WM20HANKA", SchemaVersion: domain.SchemaV1, Revision: 1,
			CreatedAt: now, UpdatedAt: now,
		},
		TenantID: body.TenantID, PoolID: body.PoolID, SourceID: body.SourceID, ProfileID: body.ProfileID,
		Priority: body.Priority, TrustTier: body.TrustTier, HandoffMode: domain.HandoffMode(body.HandoffMode),
		EstimatedUnits: body.EstimatedUnits, IdempotencyKey: body.IdempotencyKey, State: domain.JobQueued,
		Impact: impact,
	}
	if err := canonical.Validate(); err != nil {
		t.Fatalf("direct admission impact is not canonically valid: %v", err)
	}
}

func TestDecodeDirectTriggerEventMergeGroupIdentity(t *testing.T) {
	event, err := decodeDirectTriggerEvent("merge_group", []byte(directMergeGroupPayload("checks_requested")), "85af035e-114c-cec2-8c57-185db7366f97")
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "merge_group" || event.Action != "checks_requested" || event.HeadSHA != testDirectMergeSHA || event.TreeSHA != testDirectMergeTreeSHA || event.BaseSHA != testDirectBaseSHA || event.Ref != testDirectMergeGroupRef || event.FreshnessRef != testDirectMergeGroupRef || event.BaseRef != "main" || event.PullNumber != 0 {
		t.Fatalf("event=%+v", event)
	}
	destroyed, err := decodeDirectTriggerEvent("merge_group", []byte(directMergeGroupPayload("destroyed")), "50544999-1889-6ca4-f488-481ff01999a4")
	if err != nil || destroyed.Action != "destroyed" {
		t.Fatalf("destroyed event=%+v err=%v", destroyed, err)
	}
}

func TestDecodeDirectTriggerEventMergeGroupFailClosed(t *testing.T) {
	valid := directMergeGroupPayload("checks_requested")
	cases := map[string]string{
		"unknown action":       directMergeGroupPayload("queued"),
		"missing group":        strings.Replace(valid, `"merge_group":{`, `"merge_group_old":{`, 1),
		"bad head sha":         strings.Replace(valid, testDirectMergeSHA, strings.Repeat("0", 40), 1),
		"head commit mismatch": strings.Replace(valid, `"head_commit":{"id":"`+testDirectMergeSHA+`"`, `"head_commit":{"id":"`+testDirectHeadSHA+`"`, 1),
		"bad base sha":         strings.Replace(valid, `"base_sha":"`+testDirectBaseSHA+`"`, `"base_sha":"`+strings.Repeat("0", 40)+`"`, 1),
		"branch base ref":      strings.Replace(valid, `"base_ref":"refs/heads/main"`, `"base_ref":"main"`, 1),
		"wrong encoded base":   strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/gh-readonly-queue/release/pr-7-3333333333333333333333333333333333333333", 1),
		"ordinary branch ref":  strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/main", 1),
		"uppercase suffix":     strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/gh-readonly-queue/main/pr-7-ABCDEF1", 1),
	}
	for name, payload := range cases {
		if _, err := decodeDirectTriggerEvent("merge_group", []byte(payload), "85af035e-114c-cec2-8c57-185db7366f97"); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestResolveMergeGroupTreeFailClosedBoundaries(t *testing.T) {
	baseEvent := func() directTriggerEvent {
		return directTriggerEvent{Repo: "org/repo", Event: "merge_group", Ref: testDirectMergeGroupRef, FreshnessRef: testDirectMergeGroupRef, BaseSHA: testDirectBaseSHA, HeadSHA: testDirectMergeSHA, TreeSHA: testDirectMergeTreeSHA}
	}
	tests := []struct {
		name        string
		resolver    *fakeTreeResolver
		wantMissing bool
		wantStale   bool
		wantValid   bool
	}{
		{name: "valid", resolver: &fakeTreeResolver{head: testDirectMergeSHA}, wantValid: true},
		{name: "missing queue ref", resolver: &fakeTreeResolver{headErr: errors.New("not found")}, wantMissing: true},
		{name: "moved queue ref", resolver: &fakeTreeResolver{head: strings.Repeat("9", 40)}, wantStale: true},
		{name: "wrong first parent", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{testDirectHeadSHA, testDirectBaseSHA}}, wantStale: true},
		{name: "root commit", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{}}, wantStale: true},
		{name: "additional queue parents are not interpreted", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{testDirectBaseSHA, testDirectHeadSHA, strings.Repeat("8", 40)}}, wantValid: true},
		{name: "tree mismatch", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeTree: strings.Repeat("9", 40)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := baseEvent()
			err := resolveMergeGroupTree(context.Background(), &event, tt.resolver)
			if tt.wantValid {
				if err != nil {
					t.Fatalf("valid merge group rejected: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("invalid merge group evidence unexpectedly accepted")
			}
			if errors.Is(err, errMergeGroupRefMissing) != tt.wantMissing || errors.Is(err, errStaleSourceHead) != tt.wantStale {
				t.Fatalf("err=%v missing=%v stale=%v", err, errors.Is(err, errMergeGroupRefMissing), errors.Is(err, errStaleSourceHead))
			}
		})
	}
}

func TestWebhookIngressDirectMergeGroupPostsCanonicalImpactJob(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	workflow := directMergeGroupWorkflowBlobForTests()
	resolver := &fakeTreeResolver{head: testDirectMergeSHA, fileContent: workflow, fileSHA: gitBlobSHA1(workflow)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directMergeGroupPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directMergeGroupClassifierForTests(),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("checks_requested"), "merge_group", "6d55f1f8-e1e2-a668-569b-ca5e58caa971")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
	var posted controlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &posted); err != nil {
		t.Fatal(err)
	}
	if posted.Impact == nil || posted.Impact.HeadSHA != testDirectMergeSHA || posted.Impact.TreeSHA != testDirectMergeTreeSHA || posted.Impact.FreshnessRef != testDirectMergeGroupRef {
		t.Fatalf("impact=%+v", posted.Impact)
	}
	manifest := posted.Impact.SourceEvent
	if manifest == nil || manifest.EventType != "merge_group" || manifest.Ref != testDirectMergeGroupRef || manifest.PullNumber != 0 || manifest.ExecutionSemantics != "EXACT_SOURCE_EVENT" {
		t.Fatalf("manifest=%+v", manifest)
	}
	wantGroup := "CI-" + testDirectMergeGroupRef
	if manifest.Concurrency == nil || manifest.Concurrency.Group != wantGroup || manifest.Concurrency.CancelInProgress {
		t.Fatalf("concurrency=%+v want group %q", manifest.Concurrency, wantGroup)
	}
	if err := domain.ValidateJobImpact(posted.Impact); err != nil {
		t.Fatalf("merge_group impact is not canonically valid: %v", err)
	}
	if len(resolver.refCalls) != 1 || resolver.refCalls[0] != "org/repo:"+testDirectMergeGroupRef {
		t.Fatalf("queue ref calls=%v", resolver.refCalls)
	}
}

func TestWebhookIngressDirectMergeGroupProvenanceFailures(t *testing.T) {
	for name, resolver := range map[string]*fakeTreeResolver{
		"missing queue ref":  {headErr: errors.New("not found")},
		"moved queue ref":    {head: strings.Repeat("9", 40)},
		"wrong first parent": {head: testDirectMergeSHA, mergeParents: []string{testDirectHeadSHA, testDirectBaseSHA}},
		"tree mismatch":      {head: testDirectMergeSHA, mergeTree: strings.Repeat("9", 40)},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			handler := &webhookIngressHandler{
				client:             testControlClient(t, 5*time.Second),
				policy:             directMergeGroupPolicy(t),
				secret:             []byte(testWebhookSecret),
				target:             control.URL + "/v1/control/jobs",
				directTrigger:      true,
				treeResolver:       resolver,
				workflowClassifier: directMergeGroupClassifierForTests(),
				routeInventory:     directRouteInventoryForTests(t),
				controlTimeout:     time.Second,
				stderr:             io.Discard,
			}
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("checks_requested"), "merge_group", "9287ef73-7f0f-0505-486e-761870851f20")
			status, body := serveIngress(handler, req)
			if status != http.StatusBadGateway {
				t.Fatalf("status=%d body=%q", status, body)
			}
			if len(rec.requests) != 0 {
				t.Fatal("invalid merge_group provenance reached control plane")
			}
		})
	}
}

func TestWebhookIngressDirectMergeGroupDestroyedSkipsBeforeResolution(t *testing.T) {
	resolver := &fakeTreeResolver{}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directMergeGroupPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             "http://127.0.0.1:1/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directMergeGroupClassifierForTests(),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("destroyed"), "merge_group", "50544999-1889-6ca4-f488-481ff01999a4")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || response.AdmissionReason != "lifecycle_not_triggered" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 0 || len(resolver.calls) != 0 {
		t.Fatalf("destroyed merge_group reached resolver: refs=%v commits=%v", resolver.refCalls, resolver.calls)
	}
}

func TestDirectRepositoryScopeDecisionAllowsInternalVisibility(t *testing.T) {
	event := directTriggerEvent{RepositoryVisibility: "internal", RepositoryPrivate: false}
	if reason, hard := directRepositoryScopeDecision(event); reason != "" || hard {
		t.Fatalf("internal repository blocked reason=%q hard=%v", reason, hard)
	}
}

func TestWebhookIngressDirectRejectsPublicRepositoryScope(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	payload := strings.ReplaceAll(directPullRequestPayload("opened"), `"private":true,"visibility":"private"`, `"private":false,"visibility":"public"`)
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", "0152184f-6bc9-fbe0-f156-dd51451d2d14")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || response.AdmissionReason != "repository_visibility_blocked" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 0 || len(resolver.calls) != 0 || len(rec.requests) != 0 {
		t.Fatalf("public repository reached resolver/control: ref=%v tree=%v posts=%d", resolver.refCalls, resolver.calls, len(rec.requests))
	}
}

func TestWebhookIngressDirectFansOutExplicitWorkflowIntents(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directTwoSelectorPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "cf67f9ad-a012-6308-3c14-3dd5bb70e6e7")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 2 || response.Result != "admitted" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("control posts=%d, want 2", len(rec.requests))
	}
	keys := map[string]bool{}
	for _, request := range rec.requests {
		keys[request.Header.Get("Idempotency-Key")] = true
	}
	if !keys["github-direct:org/repo:1001:pull_request:pull/7:"+testDirectMergeSHA+":.github/workflows/ci.yml:test"] || !keys["github-direct:org/repo:1001:pull_request:pull/7:"+testDirectMergeSHA+":.github/workflows/ci.yml:lint"] {
		t.Fatalf("fanout idempotency keys=%v", keys)
	}
	if len(resolver.calls) != 1 {
		t.Fatalf("tree resolution calls=%v, want one shared exact resolution", resolver.calls)
	}
	if rec.policyRequests != 1 {
		t.Fatalf("policy preflights=%d, want one shared preflight", rec.policyRequests)
	}
}

func TestWebhookIngressDirectControlPolicyMismatchBlocksPostAndTreeResolution(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`, controlMode: "live"}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		treeResolver:   resolver,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "08850ed8-657a-83c9-fe15-b58be6c921a9")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q, want deployment mismatch as 500", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "control_policy_dispatch_mismatch" || response.Results[0].ControlDispatchMode != "live" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 1 || len(resolver.calls) != 0 {
		t.Fatalf("posts=%d policyReads=%d treeResolutions=%d, want no POST/tree resolution and one preflight", len(rec.requests), rec.policyRequests, len(resolver.calls))
	}
}

func TestWebhookIngressDirectPushVerifiesPayloadTreeByAuthenticatedReadback(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: &fakeWorkflowClassifier{report: directWorkflowClassificationReportForTests("push")},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "org/repo:"+testDirectHeadSHA {
		t.Fatalf("push tree readback calls=%v", resolver.calls)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
}

func TestWebhookIngressDirectRejectsStaleSourceHeadBeforeAdmission(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, head: strings.Repeat("9", 40)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "fb8cebfe-b034-c165-1cf7-ab77bcd089fe")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "stale_source_head" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 1 || resolver.refCalls[0] != "org/repo:refs/heads/main" {
		t.Fatalf("head readback calls=%v", resolver.refCalls)
	}
	if len(resolver.calls) != 0 || len(rec.requests) != 0 {
		t.Fatalf("stale head reached tree/control resolution: tree=%v posts=%d", resolver.calls, len(rec.requests))
	}
}

func TestWebhookIngressDirectPushRejectsTreeReadbackMismatch(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: strings.Repeat("9", 40)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "a77ac432-0e32-d821-0a31-4a5d1c544cef")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(rec.requests) != 0 {
		t.Fatal("tree readback mismatch reached control plane")
	}
}

func TestWebhookIngressDirectUnmatchedEventDoesNotResolveTree(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := strings.ReplaceAll(directPushPayload(), "org/repo", "org/other")
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "push", "292f20a9-0027-178a-ff07-4dc9306913ad")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "no_selector_match" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 0 {
		t.Fatal("unmatched direct event reached control plane")
	}
}

func TestWebhookIngressDirectFailClosedWithoutTreeResolver(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "b76e654c-46b3-34a7-6fa8-d01744d2e9fc")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "tree_resolver_missing" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("missing tree resolver reached control plane")
	}
}

func TestWebhookIngressDirectUnsupportedAndDisabledEventsDoNotPost(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		treeResolver:   &fakeTreeResolver{tree: testDirectTreeSHA},
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("labeled"), "pull_request", "74225d6c-bf2c-faaa-e36d-dcb8bafa70c0")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "lifecycle_not_triggered" {
		t.Fatalf("response=%+v", response)
	}

	handler.directTrigger = false
	req = signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "e4a0871e-0f0d-9087-4693-3a0ff587189f")
	status, body = serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("disabled status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "event_ignored" {
		t.Fatalf("disabled response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("unsupported/disabled direct event reached control plane")
	}
}

func TestServeWebhookOptionsDirectRequirements(t *testing.T) {
	control := newDispatchServer(t, &dispatchRecorder{status: http.StatusOK})
	defer control.Close()
	args := serveWebhookOptionArgs(control.URL)
	args = append(args, "--direct-trigger", "--github-api-url", "https://api.github.com", "--github-token-file", "github-token", "--route-inventory", "workflow-routing.json", "--classifier-command", "/opt/ci-runners/classify-wrapper")
	opts, code := parseServeWebhookOptions(args, io.Discard)
	if code != -1 || !opts.directTrigger || opts.githubAPIURL != "https://api.github.com" || opts.routeInventory != "workflow-routing.json" || opts.classifierCommand != "/opt/ci-runners/classify-wrapper" {
		t.Fatalf("opts=%+v code=%d", opts, code)
	}
	for _, missing := range []string{"--github-api-url", "--github-token-file", "--route-inventory", "--classifier-command"} {
		bad := dropServeWebhookArgs(args, missing)
		if _, code := parseServeWebhookOptions(bad, io.Discard); code == -1 {
			t.Fatalf("%s accepted as missing", missing)
		}
	}
	insecure := replaceServeWebhookArg(args, "--github-api-url", "http://api.github.example")
	if _, code := parseServeWebhookOptions(insecure, io.Discard); code == -1 {
		t.Fatal("non-loopback plaintext GitHub API URL accepted for token use")
	}
	loopback := replaceServeWebhookArg(args, "--github-api-url", "http://127.0.0.1:9443")
	if _, code := parseServeWebhookOptions(loopback, io.Discard); code != -1 {
		t.Fatal("loopback test GitHub API URL rejected")
	}
}

func TestGitHubCommitTreeResolverContract(t *testing.T) {
	var gotPath, gotAuth, gotUA string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotUA = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"commit":{"tree":{"sha":"` + testDirectTreeSHA + `"}}}`))
	}))
	defer server.Close()
	resolver, err := githubbridge.NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := resolver.GetCommitTree(context.Background(), "org", "repo", testDirectHeadSHA)
	if err != nil || tree != testDirectTreeSHA {
		t.Fatalf("tree=%q err=%v", tree, err)
	}
	if gotPath != "/repos/org/repo/commits/"+testDirectHeadSHA || gotAuth != "Bearer token" || !strings.HasPrefix(gotUA, "chefgroep-exec-bridge/") {
		t.Fatalf("path=%q auth=%q ua=%q", gotPath, gotAuth, gotUA)
	}
}

func queueDigest(ch string) string {
	return "sha256:" + strings.Repeat(ch, 64)
}

func directSourceQueuePayloadData(payload, eventType, deliveryID string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(payload, "{"), "}")
	return fmt.Sprintf(`{"x_github_event":%q,"delivery_id":%q,%s}`, eventType, deliveryID, inner)
}

func directSourceQueueEnvelopeJSON(data string) string {
	return fmt.Sprintf(`{
		"schema_version":%q,
		"event_id":"71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"idempotency_key":"github:71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"source":"github",
		"timestamp":"2026-12-10T20:00:00Z",
		"edge_verification":{"hmac_sha256":"validated","raw_sha256":%q},
		"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":%q},
		"data":%s
	}`, directSourceQueueSchemaVersion, queueDigest("a"), queueDigest("a"), data)
}

func TestDecodeDirectSourceQueueEventRequiresExactProvenanceContract(t *testing.T) {
	data := directSourceQueuePayloadData(directPushPayload(), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	event, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(data)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "push" || event.Repo != "org/repo" || event.HeadSHA != testDirectHeadSHA || event.TreeSHA != testDirectTreeSHA || event.DeliveryID != "71f30b63-e1bd-d33c-e6b2-622d289b9f6d" {
		t.Fatalf("event=%+v", event)
	}

	valid := directSourceQueueEnvelopeJSON(data)
	cases := map[string]string{
		"schema drift":         strings.Replace(valid, directSourceQueueSchemaVersion, "other/v0", 1),
		"source drift":         strings.Replace(valid, `"source":"github"`, `"source":"linear"`, 1),
		"idempotency drift":    strings.Replace(valid, "github:71f30b63-e1bd-d33c-e6b2-622d289b9f6d", "github:other", 1),
		"non-UTC timestamp":    strings.Replace(valid, "2026-12-10T20:00:00Z", "2026-12-10T21:00:00+01:00", 1),
		"missing archive":      strings.Replace(valid, `"bucket":"evidence"`, `"bucket":""`, 1),
		"bad raw digest":       strings.Replace(valid, `"raw_sha256":"`+queueDigest("a")+`"`, `"raw_sha256":"sha256:nothex"`, 1),
		"bad archive digest":   strings.Replace(valid, `"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":"`+queueDigest("a")+`"}`, `"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":"sha256:nothex"}`, 1),
		"delivery mismatch":    strings.Replace(valid, `"delivery_id":"71f30b63-e1bd-d33c-e6b2-622d289b9f6d"`, `"delivery_id":"other"`, 1),
		"unknown envelope key": strings.Replace(valid, `"data":`, `"unexpected":true,"data":`, 1),
		"trailing document":    valid + `{}`,
	}
	for name, raw := range cases {
		if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}

	missingTreeData := directSourceQueuePayloadData(strings.Replace(directPushPayload(), `"head_commit":{"id":"`+testDirectHeadSHA+`","tree_id":"`+testDirectTreeSHA+`"}`, `"head_commit":null`, 1), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	if _, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(missingTreeData))); err == nil {
		t.Fatal("queue envelope without exact push tree provenance accepted")
	}
}

func TestDecodeDirectSourceQueueEventPullRequestKeepsResolverBoundary(t *testing.T) {
	data := directSourceQueuePayloadData(directPullRequestPayload("synchronize"), "pull_request", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	event, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(data)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "pull_request" || event.Action != "synchronize" || event.HeadSHA != testDirectHeadSHA || event.TreeSHA != "" {
		t.Fatalf("event=%+v", event)
	}
}

func testCloudflareDeliveryID() string {
	return "01234567-89ab-4def-8123-456789abcdef"
}

func cloudflareQueueEventJSON(eventType, githubEvent, correlationID, payload string) string {
	delivery := testCloudflareDeliveryID()
	return fmt.Sprintf(`{
		"event_id":"evt-gh-%s",
		"event_type":%q,
		"occurred_at":"2026-12-10T23:59:00Z",
		"source":"github-webhook",
		"source_id":"org/repo",
		"idempotency_key":"github:%s",
		"correlation_id":%q,
		"payload":%s,
		"tags":{"schema":"github-ingress-v1","github_event":%q}
	}`, delivery, eventType, delivery, correlationID, payload, githubEvent)
}

func cloudflarePushPayloadJSON() string {
	return fmt.Sprintf(`{
		"repository":"org/repo",
		"repository_id":1001,
		"repository_visibility":"private",
		"repository_private":true,
		"ref":"refs/heads/main",
		"after_sha":%q,
		"before_sha":%q,
		"forced":false,
		"url":"https://github.com/org/repo/commit/%s"
	}`, testDirectHeadSHA, testDirectBeforeSHA, testDirectHeadSHA)
}

func cloudflarePullRequestPayloadJSON() string {
	return fmt.Sprintf(`{
		"repository":"org/repo",
		"repository_id":1001,
		"repository_visibility":"private",
		"repository_private":true,
		"number":7,
		"action":"synchronize",
		"head_sha":%q,
		"base_sha":%q,
		"head_ref":"feature",
		"base_ref":"main",
		"head_repo_id":1001,
		"base_repo_id":1001,
		"head_repo_same_as_base":true,
		"draft":false,
		"merged":false,
		"merge_sha":null,
		"url":"https://github.com/org/repo/pull/7"
	}`, testDirectHeadSHA, testDirectBeforeSHA)
}

func TestDecodeCloudflareQueueEventPushAndPullRequest(t *testing.T) {
	pushRaw := cloudflareQueueEventJSON("github.push", "push", testDirectHeadSHA, cloudflarePushPayloadJSON())
	push, err := decodeDirectSourceQueueEvent([]byte(pushRaw))
	if err != nil {
		t.Fatal(err)
	}
	if push.Event != "push" || push.Repo != "org/repo" || push.Ref != "refs/heads/main" || push.FreshnessRef != "refs/heads/main" || push.Before != testDirectBeforeSHA || push.HeadSHA != testDirectHeadSHA || push.TreeSHA != "" || push.DeliveryID != testCloudflareDeliveryID() || push.RepositoryID != 1001 || push.RepositoryVisibility != "private" || !push.RepositoryPrivate {
		t.Fatalf("push=%+v", push)
	}

	pullRaw := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", cloudflarePullRequestPayloadJSON())
	pull, err := decodeDirectSourceQueueEvent([]byte(pullRaw))
	if err != nil {
		t.Fatal(err)
	}
	if pull.Event != "pull_request" || pull.Action != "synchronize" || pull.PullNumber != 7 || pull.Ref != "feature" || pull.FreshnessRef != "refs/heads/feature" || pull.HeadSHA != testDirectHeadSHA || pull.BaseSHA != testDirectBeforeSHA || pull.TreeSHA != "" || pull.RepositoryID != 1001 || pull.RepositoryVisibility != "private" || !pull.RepositoryPrivate {
		t.Fatalf("pull=%+v", pull)
	}
}

func TestDecodeCloudflareQueueEventMarksEditedAsValidatedBaseRetarget(t *testing.T) {
	payload := strings.Replace(cloudflarePullRequestPayloadJSON(), `"action":"synchronize"`, `"action":"edited"`, 1)
	raw := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", payload)
	event, err := decodeDirectSourceQueueEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "edited" || !event.BaseRetarget || directPullRequestLifecycleKind(event) != "admission" {
		t.Fatalf("edited event=%+v lifecycle=%q", event, directPullRequestLifecycleKind(event))
	}
}

func TestDecodeCloudflareQueueEventAcceptsClosedMergedPullRequestEvidence(t *testing.T) {
	payload := strings.Replace(cloudflarePullRequestPayloadJSON(), `"action":"synchronize"`, `"action":"closed"`, 1)
	payload = strings.Replace(payload, `"merged":false`, `"merged":true`, 1)
	event, err := decodeDirectSourceQueueEvent([]byte(cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", payload)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "closed" || !event.Merged || directPullRequestLifecycleKind(event) != "cancellation" {
		t.Fatalf("closed merged event=%+v lifecycle=%q", event, directPullRequestLifecycleKind(event))
	}
}

func TestDecodeCloudflareQueueEventRejectsContractDrift(t *testing.T) {
	validPush := cloudflareQueueEventJSON("github.push", "push", testDirectHeadSHA, cloudflarePushPayloadJSON())
	validPull := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", cloudflarePullRequestPayloadJSON())
	cases := map[string]string{
		"schema drift":                 strings.Replace(validPush, `"schema":"github-ingress-v1"`, `"schema":"other"`, 1),
		"source mismatch":              strings.Replace(validPush, `"source_id":"org/repo"`, `"source_id":"other/repo"`, 1),
		"correlation mismatch":         strings.Replace(validPush, `"correlation_id":"`+testDirectHeadSHA+`"`, `"correlation_id":"other"`, 1),
		"uppercase delivery":           strings.Replace(validPush, "evt-gh-01234567-89ab-4def-8123-456789abcdef", "evt-gh-01234567-89AB-4def-8123-456789abcdef", 1),
		"idempotency mismatch":         strings.Replace(validPush, `"idempotency_key":"github:01234567-89ab-4def-8123-456789abcdef"`, `"idempotency_key":"github:other"`, 1),
		"unknown payload key":          strings.Replace(validPush, `"forced":false,`, `"forced":false,"extra":true,`, 1),
		"push before missing":          strings.Replace(validPush, `"before_sha":"`+testDirectBeforeSHA+`"`, `"before_sha":null`, 1),
		"push tag ref":                 strings.Replace(validPush, `"ref":"refs/heads/main"`, `"ref":"refs/tags/v1"`, 1),
		"push url mismatch":            strings.Replace(validPush, `"url":"https://github.com/org/repo/commit/`+testDirectHeadSHA+`"`, `"url":"https://example.test/commit"`, 1),
		"fork head blocked":            strings.Replace(validPull, `"head_repo_same_as_base":true`, `"head_repo_same_as_base":false`, 1),
		"repo id inconsistency":        strings.Replace(validPull, `"base_repo_id":1001`, `"base_repo_id":2002`, 1),
		"missing head repo id":         strings.Replace(validPull, `"head_repo_id":1001,`, ``, 1),
		"missing base sha":             strings.Replace(validPull, `"base_sha":"`+testDirectBeforeSHA+`",`, ``, 1),
		"zero base sha":                strings.Replace(validPull, `"base_sha":"`+testDirectBeforeSHA+`"`, `"base_sha":"`+strings.Repeat("0", 40)+`"`, 1),
		"missing repository id":        strings.Replace(validPull, `"repository_id":1001,`, ``, 1),
		"visibility invalid":           strings.Replace(validPull, `"repository_visibility":"private"`, `"repository_visibility":"organization"`, 1),
		"private flag missing":         strings.Replace(validPull, `"repository_private":true,`, ``, 1),
		"visibility privacy mismatch":  strings.Replace(validPull, `"repository_visibility":"private"`, `"repository_visibility":"public"`, 1),
		"private visibility mismatch":  strings.Replace(validPull, `"repository_private":true`, `"repository_private":false`, 1),
		"missing pull draft":           strings.Replace(validPull, `"draft":false,`, ``, 1),
		"missing push forced":          strings.Replace(validPush, `"forced":false,`, ``, 1),
		"missing pull merged":          strings.Replace(validPull, `"merged":false,`, ``, 1),
		"synchronize merged":           strings.Replace(validPull, `"merged":false`, `"merged":true`, 1),
		"edited merged":                strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"edited"`, 1), `"merged":false`, `"merged":true`, 1),
		"ready for review still draft": strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"ready_for_review"`, 1), `"draft":false`, `"draft":true`, 1),
		"converted to draft not draft": strings.Replace(strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"converted_to_draft"`, 1), `"draft":false`, `"draft":true`, 1), `"draft":true`, `"draft":false`, 1),
		"repository whitespace":        strings.Replace(validPull, `"repository":"org/repo"`, `"repository":"org /repo"`, 1),
		"repository unicode":           strings.Replace(validPull, `"repository":"org/repo"`, `"repository":"org/répo"`, 1),
		"head id not repository":       strings.Replace(validPull, `"head_repo_id":1001`, `"head_repo_id":2002`, 1),
		"full head ref rejected":       strings.Replace(validPull, `"head_ref":"feature"`, `"head_ref":"refs/heads/feature"`, 1),
		"unknown top-level key":        strings.Replace(validPush, `"payload":`, `"unexpected":true,"payload":`, 1),
	}
	for name, raw := range cases {
		if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestDecodeCloudflareQueueEventRejectsPullRequestTargetAsCandidate(t *testing.T) {
	payload := cloudflarePullRequestPayloadJSON()
	raw := cloudflareQueueEventJSON("github.pull_request_target", "pull_request_target", "org/repo#7", payload)
	if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
		t.Fatal("pull_request_target accepted as direct candidate execution")
	}
	masquerade := cloudflareQueueEventJSON("github.pull_request", "pull_request_target", "org/repo#7", payload)
	if _, err := decodeDirectSourceQueueEvent([]byte(masquerade)); err == nil {
		t.Fatal("pull_request_target tag masquerading as pull_request accepted")
	}
}

func TestWebhookIngressDirectAcceptsCleanHostedMigrationCandidate(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	classification := directWorkflowClassificationReportForTests()
	classification.Jobs[0].TargetUntrustedEphemeral = false
	classification.Jobs[0].FindingCodes = []string{"GITHUB_HOSTED"}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       &fakeTreeResolver{tree: testDirectTreeSHA},
		workflowClassifier: &fakeWorkflowClassifier{report: classification},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "da8419db-5052-1472-9e88-51f53d60e3dd")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
	var posted controlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &posted); err != nil {
		t.Fatal(err)
	}
	manifest := posted.Impact.SourceEvent
	if manifest == nil || manifest.TargetUntrustedEphemeral || len(manifest.FindingCodes) != 1 || manifest.FindingCodes[0] != "GITHUB_HOSTED" {
		t.Fatalf("hosted source manifest=%+v", manifest)
	}
	if manifest.Capabilities == nil || len(manifest.Capabilities.WritePermissions) != 0 || len(manifest.Capabilities.SecretReferences) != 0 {
		t.Fatalf("hosted capability manifest=%+v", manifest.Capabilities)
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingFailClosed(t *testing.T) {
	valid := directWorkflowBlobForTests()
	duplicate := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n")
	unsupported := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./...\n        continue-on-error: true\n")
	missing := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./pkg/...\n")
	for name, tc := range map[string]struct {
		content           []byte
		sha               string
		classificationSHA string
	}{
		"command missing":          {content: missing},
		"duplicate command":        {content: duplicate},
		"unsupported step shape":   {content: unsupported},
		"classifier blob mismatch": {content: valid, classificationSHA: strings.Repeat("d", 40)},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileContent: tc.content, fileSHA: tc.sha}
			report := directWorkflowClassificationReportForTests("pull_request")
			report.Workflows[0].BlobSHA = gitBlobSHA1(tc.content)
			if tc.classificationSHA != "" {
				report.Workflows[0].BlobSHA = tc.classificationSHA
			}
			classifier := &fakeWorkflowClassifier{report: report}
			handler := &webhookIngressHandler{
				client:             testControlClient(t, 5*time.Second),
				policy:             directPolicy(t),
				secret:             []byte(testWebhookSecret),
				target:             control.URL + "/v1/control/jobs",
				directTrigger:      true,
				treeResolver:       resolver,
				workflowClassifier: classifier,
				routeInventory:     directRouteInventoryForTests(t),
				controlTimeout:     time.Second,
				stderr:             io.Discard,
			}
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "16b464ea-24bc-5bfb-bca7-bc80ccbb4efd")
			status, body := serveIngress(handler, req)
			if status != http.StatusAccepted {
				t.Fatalf("status=%d body=%q", status, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Result != "skipped" || response.AdmissionReason != "workflow_command_binding_invalid" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "workflow_command_binding_invalid" {
				t.Fatalf("response=%+v body=%s", response, body)
			}
			if len(rec.requests) != 0 {
				t.Fatalf("control-plane admission occurred despite invalid workflow command binding: %d", len(rec.requests))
			}
		})
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingBlobHashMismatchIsUnverified(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileSHA: strings.Repeat("d", 40)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "47ef96fc-8cfb-3a36-4f6e-7b641f278f96")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "workflow_command_binding_unverified" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("control-plane admission occurred despite inconsistent workflow blob evidence: %d", len(rec.requests))
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingResolverErrorIsUnverified(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileErr: errors.New("contents api unavailable")}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "5d9137fe-3709-bc31-d327-bd08ea0caa8c")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "workflow_command_binding_unverified" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("control-plane admission occurred despite unverified workflow command binding: %d", len(rec.requests))
	}
}

func TestDirectJobImpactCarriesExactCheckoutFetchDepth(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &portableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 0}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if impact.CheckoutFetchDepth == nil || *impact.CheckoutFetchDepth != 0 {
		t.Fatalf("impact checkout fetch depth=%v, want full-history depth 0", impact.CheckoutFetchDepth)
	}
	*binding = portableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 2}
	if *impact.CheckoutFetchDepth != 0 {
		t.Fatalf("impact aliases workflow checkout fetch-depth input: %d", *impact.CheckoutFetchDepth)
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact checkout fetch depth rejected: %v", err)
	}
}

func TestDirectJobImpactCarriesExactExecutionTimeout(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	timeout := int64(600)
	binding := &portableWorkflowExecutionBinding{Command: trigger.Command, ExecutionTimeoutSec: &timeout}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if impact.ExecutionTimeoutSec == nil || *impact.ExecutionTimeoutSec != 600 {
		t.Fatalf("impact execution timeout=%v, want 600", impact.ExecutionTimeoutSec)
	}
	*binding.ExecutionTimeoutSec = 1
	if *impact.ExecutionTimeoutSec != 600 {
		t.Fatalf("impact aliases workflow timeout input: %d", *impact.ExecutionTimeoutSec)
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact timeout rejected: %v", err)
	}
}

func TestDirectJobImpactCarriesExactSecondaryCheckouts(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := directTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &portableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 1, SecondaryCheckouts: []domain.ImpactSecondaryCheckout{{
		Repository:   "GroepOnline/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      "7a489b05d4d6de8e22e934dfa6368a86446dcf03",
		TreeSHA:      "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}}}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if len(impact.SecondaryCheckouts) != 1 || impact.SecondaryCheckouts[0].RepositoryID != 1322419725 {
		t.Fatalf("impact secondary checkouts=%+v", impact.SecondaryCheckouts)
	}
	binding.SecondaryCheckouts[0].RepositoryID = 1
	if impact.SecondaryCheckouts[0].RepositoryID != 1322419725 {
		t.Fatal("impact aliases workflow secondary checkout evidence")
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact secondary checkout rejected: %v", err)
	}
}

func TestVersionFileResolutionUsesRequirementOrder(t *testing.T) {
	requirements := make([]domain.ImpactToolchainRequirement, 3)
	pending := map[int]string{2: "later/go.mod", 1: "first/go.mod"}
	var first string
	err := resolvePortableWorkflowVersionFiles(requirements, pending, func(path string) ([]byte, string, error) {
		first = path
		return nil, "", errors.New("unavailable")
	})
	if err == nil || first != "first/go.mod" {
		t.Fatalf("first file = %q, err = %v", first, err)
	}
}

func TestEditedPullRequestPreservesCancellationOnResolutionFailure(t *testing.T) {
	server, control := newCancellationControlServer(t, cancellationTestJob(t, "KA", domain.JobQueued, 7))
	defer server.Close()
	handler := cancellationIngressHandler(t, server.URL, &fakeTreeResolver{err: errors.New("resolution failed")}, lifecycleWorkflowClassifierForTests())
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestEditedPayload(true), "pull_request", "ff6a8cbc-a396-60f9-ef36-8ac29d6bf868")
	_, body := serveIngress(handler, req)
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].Cancellation == nil || response.Results[0].Cancellation.Cancelled != 1 || len(control.posts) != 0 {
		t.Fatalf("lost cancellation or admitted after failure: %s", body)
	}
}
