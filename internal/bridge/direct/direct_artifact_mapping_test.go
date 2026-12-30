package direct

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
)

type staticWorkflowSourceResolver struct {
	files map[string]struct {
		content []byte
		blobSHA string
	}
	fileErr error
}

func (r staticWorkflowSourceResolver) GetCommitTree(_ context.Context, _, _, _ string) (string, error) {
	return "", nil
}

func (r staticWorkflowSourceResolver) GetCommitParents(_ context.Context, _, _, _ string) ([]string, error) {
	return nil, nil
}

func (r staticWorkflowSourceResolver) GetRefHead(_ context.Context, _, _, _ string) (string, error) {
	return "", nil
}

func (r staticWorkflowSourceResolver) GetFileContent(_ context.Context, _, _, filePath, _ string) ([]byte, string, error) {
	if r.fileErr != nil {
		return nil, "", r.fileErr
	}
	f := r.files[filePath]
	return f.content, f.blobSHA, nil
}

func testGitBlobSHA1(content []byte) string {
	header := []byte(fmt.Sprintf("blob %d\x00", len(content)))
	sum := sha1.Sum(append(header, content...))
	return hex.EncodeToString(sum[:])
}

func TestGitBlobSHA1MatchesGitHashObject(t *testing.T) {
	if got, want := testGitBlobSHA1(nil), "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"; got != want {
		t.Fatalf("empty blob sha1 = %q, want %q", got, want)
	}
	if got, want := testGitBlobSHA1([]byte("abc\x00def\n")), "ca8572586351d926dbaef46bc46179e95981c28f"; got != want {
		t.Fatalf("binary blob sha1 = %q, want %q", got, want)
	}
}

func TestResolveDirectWorkflowBindingRejectsArtifactDownloads(t *testing.T) {
	sha := strings.Repeat("a", 40)
	downloadWorkflow := []byte(`name: ci
on:
  push:
jobs:
  consume:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@` + sha + `
        with:
          persist-credentials: false
      - uses: actions/download-artifact@` + sha + `
        with:
          name: app-bin
          path: in/app
      - run: ./in/app/run.sh
`)
	uploadOnlyWorkflow := []byte(`name: ci
on:
  push:
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@` + sha + `
        with:
          persist-credentials: false
      - run: go build -o dist/app ./...
      - uses: actions/upload-artifact@` + sha + `
        with:
          name: app-bin
          path: dist/app
`)
	downloadBlob := testGitBlobSHA1(downloadWorkflow)
	uploadBlob := testGitBlobSHA1(uploadOnlyWorkflow)
	classification := &bridgeworkflow.WorkflowClassificationReport{
		Workflows: []bridgeworkflow.WorkflowClassificationWorkflow{
			{
				Workflow:           ".github/workflows/download.yml",
				BlobSHA:            downloadBlob,
				TriggerEvents:      []string{"push"},
				ExecutionSemantics: "HEAD_COMMIT",
				EventSemantics:     map[string]string{"push": "EXACT_SOURCE_EVENT"},
			},
			{
				Workflow:           ".github/workflows/upload.yml",
				BlobSHA:            uploadBlob,
				TriggerEvents:      []string{"push"},
				ExecutionSemantics: "HEAD_COMMIT",
				EventSemantics:     map[string]string{"push": "EXACT_SOURCE_EVENT"},
			},
		},
		Jobs: []bridgeworkflow.WorkflowClassificationJob{
			{
				Workflow:      ".github/workflows/download.yml",
				Job:           "consume",
				Shape:         "JOB",
				SelectorState: "STATIC",
				FindingCodes:  []string{"GITHUB_HOSTED", "ACTIONS_ARTIFACT_DEPENDENCY"},
				Capabilities: &bridgeworkflow.WorkflowClassificationCapabilities{
					PermissionResolution:      "JOB_EXPLICIT",
					WritePermissions:          []string{},
					SecretReferences:          []string{},
					ActionsArtifactDependency: true,
					ActionsArtifactStepCount:  1,
				},
			},
			{
				Workflow:      ".github/workflows/upload.yml",
				Job:           "build",
				Shape:         "JOB",
				SelectorState: "STATIC",
				FindingCodes:  []string{"GITHUB_HOSTED", "ACTIONS_ARTIFACT_DEPENDENCY"},
				Capabilities: &bridgeworkflow.WorkflowClassificationCapabilities{
					PermissionResolution:      "JOB_EXPLICIT",
					WritePermissions:          []string{},
					SecretReferences:          []string{},
					ActionsArtifactDependency: true,
					ActionsArtifactStepCount:  1,
				},
			},
		},
	}
	resolver := staticWorkflowSourceResolver{
		files: map[string]struct {
			content []byte
			blobSHA string
		}{
			".github/workflows/download.yml": {content: downloadWorkflow, blobSHA: downloadBlob},
			".github/workflows/upload.yml":   {content: uploadOnlyWorkflow, blobSHA: uploadBlob},
		},
	}
	execution := directAdmissionExecution{
		ctx:            context.Background(),
		component:      "test",
		event:          bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", HeadSHA: sha},
		classification: classification,
		resolver:       resolver,
		stderr:         io.Discard,
	}
	_, _, _, reason, unverified := resolveDirectWorkflowBinding(execution, &bridgepolicy.DirectTrigger{
		WorkflowPath: ".github/workflows/download.yml",
		JobID:        "consume",
		Command:      "./in/app/run.sh",
	})
	if reason != "workflow_capability_blocked" || unverified {
		t.Fatalf("direct admission with download-artifact = (%q, %v), want (workflow_capability_blocked, false)", reason, unverified)
	}
	_, _, binding, reason, unverified := resolveDirectWorkflowBinding(execution, &bridgepolicy.DirectTrigger{
		WorkflowPath: ".github/workflows/upload.yml",
		JobID:        "build",
		Command:      "go build -o dist/app ./...",
	})
	if reason != "" || unverified || binding == nil || len(binding.ArtifactPaths) != 1 || binding.ArtifactPaths[0] != "dist/app" {
		t.Fatalf("direct admission with upload-only = (binding=%+v, reason=%q, unverified=%v), want admitted with dist/app", binding, reason, unverified)
	}
	// Transient resolver failure on an artifact candidate must preserve unverified=true for retry.
	transientExec := execution
	transientExec.resolver = staticWorkflowSourceResolver{fileErr: errors.New("github 503")}
	_, _, _, reason, unverified = resolveDirectWorkflowBinding(transientExec, &bridgepolicy.DirectTrigger{
		WorkflowPath: ".github/workflows/upload.yml",
		JobID:        "build",
		Command:      "go build -o dist/app ./...",
	})
	if reason != "workflow_command_binding_unverified" || !unverified {
		t.Fatalf("transient failure on artifact candidate = (%q, %v), want (workflow_command_binding_unverified, true)", reason, unverified)
	}
}
