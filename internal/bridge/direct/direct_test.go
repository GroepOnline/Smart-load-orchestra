package direct

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"strings"
	"testing"
	"time"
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
	report *bridgeworkflow.WorkflowClassificationReport
	err    error
	calls  []string
}

func (f *fakeWorkflowClassifier) ClassifyWorkflow(_ context.Context, repo, headSHA, treeSHA string) (*bridgeworkflow.WorkflowClassificationReport, error) {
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

func cleanWorkflowSelectorsForTests() []bridgeworkflow.WorkflowClassificationSelector {
	return []bridgeworkflow.WorkflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}}
}

func cleanWorkflowCapabilitiesForTests() *bridgeworkflow.WorkflowClassificationCapabilities {
	return &bridgeworkflow.WorkflowClassificationCapabilities{
		WritePermissions:     []string{},
		PermissionResolution: "JOB_EXPLICIT",
		SecretReferences:     []string{},
	}
}

func directWorkflowClassificationReportForTests(events ...string) *bridgeworkflow.WorkflowClassificationReport {
	triggerEvent := "pull_request"
	if len(events) != 0 {
		triggerEvent = events[0]
	}
	return &bridgeworkflow.WorkflowClassificationReport{
		SchemaVersion:    bridgeworkflow.CIRunnersClassificationSchemaVersion,
		Mode:             bridgeworkflow.CIRunnersClassificationMode,
		ObservedAt:       "2026-12-10T22:00:00Z",
		Repository:       "org/repo",
		HeadSHA:          testDirectHeadSHA,
		TreeSHA:          testDirectTreeSHA,
		Status:           "OBSERVED",
		AdmissionReady:   false,
		FreshnessCheck:   "REQUIRED_BEFORE_EXECUTION",
		RequiredControls: append([]string{}, bridgeworkflow.RequiredClassificationControls...),
		Workflows: []bridgeworkflow.WorkflowClassificationWorkflow{{
			Workflow:           ".github/workflows/ci.yml",
			TriggerEvents:      []string{triggerEvent},
			ExecutionSemantics: bridgeworkflow.ClassificationExecutionSemantics([]string{triggerEvent}),
			EventSemantics:     map[string]string{triggerEvent: bridgeworkflow.ClassificationEventSemantics(triggerEvent)},
			BlobSHA:            directWorkflowBlobSHAForTests(),
		}},
		Jobs: []bridgeworkflow.WorkflowClassificationJob{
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
	}`, bridgepolicy.DirectEvidenceScopeArtifactCacheFreeLocal, testLockDigest)
}

func directSelectorsJSON() string {
	selector := admissionSelectors("jit_ephemeral")
	selector = strings.TrimSuffix(selector, "}]")
	return selector + fmt.Sprintf(`,"workflows":["CI"],"jobs":["test-build"],"direct_trigger":%s}]`, directTriggerJSON())
}

func directRouteInventoryForTests(t *testing.T) *bridgepolicy.DirectRouteInventory {
	t.Helper()
	inventory := &bridgepolicy.DirectRouteInventory{
		SchemaVersion: bridgepolicy.CIRunnersRoutingSchemaVersion,
		ObservedAt:    "2026-12-10",
		Routes: []bridgepolicy.DirectRouteEntry{{
			ID:           "generic-private-ci",
			Status:       bridgepolicy.RouteStatusActiveProven,
			PlaneID:      "oci-ci-arc",
			TrustClass:   "untrusted_ephemeral_ci",
			Repositories: []string{"org/repo"},
			RunnerGroup:  "chefgroep-ci-ephemeral",
			Labels:       []string{"chefgroep-ci-oci"},
		}},
	}
	if err := inventory.Validate(); err != nil {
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

func directTwoSelectorPolicy(t *testing.T) *bridgepolicy.CanaryPolicy {
	t.Helper()
	policy, err := bridgepolicy.LoadCanaryPolicy(directTwoSelectorPolicyPath(t))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func directPolicyPath(t *testing.T) string {
	t.Helper()
	return writeFile(t, "canary-direct.json", policyWithVersion("1.3", "shadow", 100, directSelectorsJSON()))
}

func directPolicy(t *testing.T) *bridgepolicy.CanaryPolicy {
	t.Helper()
	policy, err := bridgepolicy.LoadCanaryPolicy(directPolicyPath(t))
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

func directMergeGroupPolicy(t *testing.T) *bridgepolicy.CanaryPolicy {
	t.Helper()
	selectors := strings.Replace(directSelectorsJSON(), `"events":["push","pull_request"]`, `"events":["merge_group"]`, 1)
	policy, err := bridgepolicy.LoadCanaryPolicy(writeFile(t, "canary-direct-merge-group.json", policyWithVersion("1.3", "shadow", 100, selectors)))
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
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", FreshnessRef: "refs/heads/main", HeadSHA: strings.Repeat("0", 40), Deleted: true}
	reports, code := ExecuteDirectAdmissions(context.Background(), "test", directPolicy(t), event, nil, nil, nil, "", nil, io.Discard)
	if code != 0 || len(reports) != 1 || reports[0].AdmissionReason != "lifecycle_not_triggered" || reports[0].Posted {
		t.Fatalf("code=%d reports=%+v", code, reports)
	}
}

func TestDirectAdmissionIdempotencySeparatesSourceIdentity(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	push := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
	pull := bridgepolicy.DirectTriggerEvent{Event: "pull_request", Repo: "org/repo", Ref: "feature", PullNumber: 7, HeadSHA: testDirectHeadSHA}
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
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", RepositoryID: 1001, Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA}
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
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &bridgeworkflow.PortableWorkflowExecutionBinding{Command: trigger.Command}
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
	if _, err := bridgepolicy.LoadCanaryPolicy(directPolicyPath(t)); err != nil {
		t.Fatalf("valid direct policy rejected: %v", err)
	}
	oldSchema := writeFile(t, "direct-old-schema.json", policyWithVersion("1.2", "shadow", 100, directSelectorsJSON()))
	if _, err := bridgepolicy.LoadCanaryPolicy(oldSchema); err == nil {
		t.Fatal("direct trigger accepted without schema 1.3")
	}
	unscoped := strings.Replace(directSelectorsJSON(), `,"workflows":["CI"],"jobs":["test-build"]`, "", 1)
	unscopedPath := writeFile(t, "direct-unscoped.json", policyWithVersion("1.3", "shadow", 100, unscoped))
	if _, err := bridgepolicy.LoadCanaryPolicy(unscopedPath); err == nil {
		t.Fatal("direct trigger without workflow/job compatibility constraints accepted")
	}
	upperDigest := strings.Replace(directSelectorsJSON(), testLockDigest, strings.ToUpper(testLockDigest), 1)
	upperPath := writeFile(t, "direct-upper-digest.json", policyWithVersion("1.3", "shadow", 100, upperDigest))
	if _, err := bridgepolicy.LoadCanaryPolicy(upperPath); err == nil {
		t.Fatal("uppercase sha256 lockfile digest accepted")
	}
	badWorkflowPath := strings.Replace(directSelectorsJSON(), `".github/workflows/ci.yml"`, `"deploy/ci.yml"`, 1)
	badWorkflowPathPath := writeFile(t, "direct-bad-workflow-path.json", policyWithVersion("1.3", "shadow", 100, badWorkflowPath))
	if _, err := bridgepolicy.LoadCanaryPolicy(badWorkflowPathPath); err == nil {
		t.Fatal("non-canonical direct workflow path accepted")
	}
	badPlatform := strings.Replace(directSelectorsJSON(), `"platform":"linux/amd64"`, `"platform":"Linux amd64"`, 1)
	badPlatformPath := writeFile(t, "direct-bad-platform.json", policyWithVersion("1.3", "shadow", 100, badPlatform))
	if _, err := bridgepolicy.LoadCanaryPolicy(badPlatformPath); err == nil {
		t.Fatal("non GOOS/GOARCH direct platform accepted")
	}
	badScope := strings.Replace(directSelectorsJSON(), bridgepolicy.DirectEvidenceScopeArtifactCacheFreeLocal, "full-artifact-cache", 1)
	badPath := writeFile(t, "direct-bad-scope.json", policyWithVersion("1.3", "shadow", 100, badScope))
	if _, err := bridgepolicy.LoadCanaryPolicy(badPath); err == nil {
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
	if _, err := bridgepolicy.LoadCanaryPolicy(withoutAdmissionPath); err == nil {
		t.Fatal("direct trigger without admission mapping accepted")
	}
	externalAdmission := strings.Replace(directSelectorsJSON(), `"handoff_mode":"jit_ephemeral"`, `"handoff_mode":"external-ci"`, 1)
	externalAdmissionPath := writeFile(t, "direct-external-admission.json", policyWithVersion("1.3", "shadow", 100, externalAdmission))
	if _, err := bridgepolicy.LoadCanaryPolicy(externalAdmissionPath); err == nil {
		t.Fatal("direct trigger with non-local handoff accepted")
	}
}

func TestResolvePullRequestMergeTreeFailClosedBoundaries(t *testing.T) {
	baseEvent := func() bridgepolicy.DirectTriggerEvent {
		return bridgepolicy.DirectTriggerEvent{Repo: "org/repo", Event: "pull_request", PullNumber: 7, BaseSHA: testDirectBaseSHA, HeadSHA: testDirectHeadSHA}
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
