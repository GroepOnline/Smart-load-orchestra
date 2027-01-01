package workflow

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

const (
	testDirectBeforeSHA     = "4444444444444444444444444444444444444444"
	testDirectHeadSHA       = "1111111111111111111111111111111111111111"
	testDirectTreeSHA       = "2222222222222222222222222222222222222222"
	testDirectBaseSHA       = "3333333333333333333333333333333333333333"
	testDirectMergeSHA      = "5555555555555555555555555555555555555555"
	testDirectMergeTreeSHA  = "6666666666666666666666666666666666666666"
	testDirectMergeGroupRef = "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333"
	testLockDigest          = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
)

func derivePortableWorkflowExecutionBindingWithSecondaryResolver(content []byte, blobSHA, jobID, command string, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver) (*PortableWorkflowExecutionBinding, error) {
	return derivePortableWorkflowExecutionBindingWithServices(content, blobSHA, jobID, command, fileResolver, secondaryResolver, nil)
}

func directWorkflowBlobSHAForTests() string {
	return gitBlobSHA1(directWorkflowBlobForTests())
}

func cleanWorkflowSelectorsForTests() []WorkflowClassificationSelector {
	return []WorkflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}}
}

func cleanWorkflowCapabilitiesForTests() *WorkflowClassificationCapabilities {
	return &WorkflowClassificationCapabilities{
		WritePermissions:     []string{},
		PermissionResolution: "JOB_EXPLICIT",
		SecretReferences:     []string{},
	}
}

func directWorkflowClassificationReportForTests(events ...string) *WorkflowClassificationReport {
	triggerEvent := "pull_request"
	if len(events) != 0 {
		triggerEvent = events[0]
	}
	return &WorkflowClassificationReport{
		SchemaVersion:    CIRunnersClassificationSchemaVersion,
		Mode:             CIRunnersClassificationMode,
		ObservedAt:       "2026-12-10T22:00:00Z",
		Repository:       "org/repo",
		HeadSHA:          testDirectHeadSHA,
		TreeSHA:          testDirectTreeSHA,
		Status:           "OBSERVED",
		AdmissionReady:   false,
		FreshnessCheck:   "REQUIRED_BEFORE_EXECUTION",
		RequiredControls: append([]string{}, RequiredClassificationControls...),
		Workflows: []WorkflowClassificationWorkflow{{
			Workflow:           ".github/workflows/ci.yml",
			TriggerEvents:      []string{triggerEvent},
			ExecutionSemantics: ClassificationExecutionSemantics([]string{triggerEvent}),
			EventSemantics:     map[string]string{triggerEvent: ClassificationEventSemantics(triggerEvent)},
			BlobSHA:            directWorkflowBlobSHAForTests(),
		}},
		Jobs: []WorkflowClassificationJob{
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

func directPolicy(t *testing.T) *policy.CanaryPolicy {
	t.Helper()
	raw := fmt.Sprintf(`{"schema_version":"1.3","dispatch_mode":"shadow","canary_percent":100,"selectors":[{
		"name":"alpha-canary",
		"repos":["org/repo"],
		"labels":["ci-runner"],
		"label_mode":"all",
		"workflows":["CI"],
		"jobs":["test-build"],
		"admission":{
			"tenant_id":"chefgroep",
			"pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S",
			"source_id":"src_01KE5Q8600YP1F1M7WM20HANKA",
			"profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA",
			"priority":10,
			"trust_tier":"untrusted_ephemeral_ci",
			"handoff_mode":"jit_ephemeral",
			"estimated_units":900,
			"budget_id":"bud_01KE5Q8600YP1F1M7WM20HANKA"
		},
		"direct_trigger":{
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
		}
	}]}`, policy.DirectEvidenceScopeArtifactCacheFreeLocal, testLockDigest)
	path := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	pol, err := policy.LoadCanaryPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	return pol
}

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
