package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestWorkflowArtifactActionBindingAndCapabilityAdmission(t *testing.T) {
	sha := strings.Repeat("a", 40)
	workflowYAML := []byte(`name: ci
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
      - uses: actions/download-artifact@` + sha + `
        with:
          name: prev-bin
          path: in/prev
          pattern: "*.bin"
`)
	blobSHA := gitBlobSHA1(workflowYAML)
	binding, err := derivePortableWorkflowExecutionBinding(workflowYAML, blobSHA, "build", "go build -o dist/app ./...")
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBinding: %v", err)
	}
	if binding.MappedArtifactStepCount != 2 {
		t.Fatalf("MappedArtifactStepCount=%d, want 2", binding.MappedArtifactStepCount)
	}
	if len(binding.ArtifactPaths) != 1 || binding.ArtifactPaths[0] != "dist/app" {
		t.Fatalf("ArtifactPaths=%v, want [dist/app]", binding.ArtifactPaths)
	}
	if len(binding.ArtifactUploads) != 1 || binding.ArtifactUploads[0].Name != "app-bin" {
		t.Fatalf("ArtifactUploads=%+v, want [{Name:app-bin Paths:[dist/app]}]", binding.ArtifactUploads)
	}
	if len(binding.ArtifactDownloads) != 1 || binding.ArtifactDownloads[0].Name != "prev-bin" {
		t.Fatalf("ArtifactDownloads=%+v, want 1 download named prev-bin", binding.ArtifactDownloads)
	}
	if len(binding.ArtifactInputs) != 1 || binding.ArtifactInputs[0].Path != "*.bin" || binding.ArtifactInputs[0].Dest != "in/prev" {
		t.Fatalf("ArtifactInputs=%+v, want [{*.bin in/prev true}]", binding.ArtifactInputs)
	}

	// Named download without pattern must NOT widen to "**"; it must preserve
	// name and resolve strictly to the matching upstream upload's paths.
	namedOnlyYAML := []byte(`name: ci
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
      - run: ./in/app/test.sh
`)
	namedBinding, err := derivePortableWorkflowExecutionBinding(namedOnlyYAML, gitBlobSHA1(namedOnlyYAML), "consume", "./in/app/test.sh")
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBinding(namedOnly): %v", err)
	}
	if len(namedBinding.ArtifactDownloads) != 1 || namedBinding.ArtifactDownloads[0].Name != "app-bin" || namedBinding.ArtifactDownloads[0].Input.Path != "" {
		t.Fatalf("named-only download should preserve name without widening to **: %+v", namedBinding.ArtifactDownloads)
	}
	resolved, err := resolveNamedWorkflowArtifactInputs(namedBinding.ArtifactDownloads, []portableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app"}},
		{Name: "other-bundle", Paths: []string{"dist/other"}},
	})
	if err != nil || len(resolved) != 1 || resolved[0].Path != "dist/app" || resolved[0].Dest != "in/app" {
		t.Fatalf("resolveNamedWorkflowArtifactInputs = (%+v, %v), want [dist/app -> in/app]", resolved, err)
	}
	if _, err := resolveNamedWorkflowArtifactInputs(namedBinding.ArtifactDownloads, []portableWorkflowArtifactUpload{
		{Name: "other-bundle", Paths: []string{"dist/other"}},
	}); err == nil {
		t.Fatal("expected resolveNamedWorkflowArtifactInputs to fail closed when named upload is missing")
	}

	// Named download with pattern must filter the named upload's paths rather than
	// pulling in every path of the named upload.
	namedPatternYAML := []byte(`name: ci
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
          pattern: "dist/*.bin"
      - run: ./in/app/test.sh
`)
	namedPatternBinding, err := derivePortableWorkflowExecutionBinding(namedPatternYAML, gitBlobSHA1(namedPatternYAML), "consume", "./in/app/test.sh")
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBinding(namedPattern): %v", err)
	}
	filtered, err := resolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []portableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/debug.sym", "docs/readme.md"}},
		{Name: "other-bundle", Paths: []string{"dist/other.bin"}},
	})
	if err != nil || len(filtered) != 1 || filtered[0].Path != "dist/app.bin" || filtered[0].Dest != "in/app" {
		t.Fatalf("resolveNamedWorkflowArtifactInputs(named+pattern) = (%+v, %v), want [dist/app.bin -> in/app]", filtered, err)
	}
	narrowed, err := resolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []portableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/**"}},
	})
	if err != nil || len(narrowed) != 1 || narrowed[0].Path != "dist/*.bin" || narrowed[0].Dest != "in/app" {
		t.Fatalf("resolveNamedWorkflowArtifactInputs(named+narrow glob) = (%+v, %v), want [dist/*.bin -> in/app]", narrowed, err)
	}
	if _, err := resolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []portableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"docs/readme.md"}},
	}); err == nil {
		t.Fatal("expected resolveNamedWorkflowArtifactInputs to fail closed when pattern matches no path in named upload")
	}

	// Named download without pattern must deduplicate repeated paths across
	// multiple upstream uploads sharing the same artifact name.
	deduped, err := resolveNamedWorkflowArtifactInputs([]portableWorkflowArtifactDownload{{
		Name:  "app-bin",
		Input: domain.ArtifactInput{Dest: "in/app", Required: true},
	}}, []portableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/manifest.json"}},
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/extra.txt"}},
	})
	if err != nil || len(deduped) != 3 || deduped[0].Path != "dist/app.bin" || deduped[1].Path != "dist/manifest.json" || deduped[2].Path != "dist/extra.txt" {
		t.Fatalf("resolveNamedWorkflowArtifactInputs(named no-pattern dedup) = (%+v, %v), want 3 unique paths", deduped, err)
	}

	// Classification capability check admits when mappedArtifactSteps >= ActionsArtifactStepCount.
	caps := &workflowClassificationCapabilities{
		PermissionResolution:      "JOB_EXPLICIT",
		WritePermissions:          []string{},
		SecretReferences:          []string{},
		ActionsArtifactDependency: true,
		ActionsArtifactStepCount:  2,
	}
	job := &workflowClassificationJob{
		Workflow:      ".github/workflows/ci.yml",
		Job:           "build",
		Shape:         "JOB",
		SelectorState: "STATIC",
		FindingCodes:  []string{"GITHUB_HOSTED", "ACTIONS_ARTIFACT_DEPENDENCY"},
		Capabilities:  caps,
	}
	if _, reason := classifiedJobCapabilityDecision(job, 0); reason != "workflow_capability_blocked" {
		t.Fatalf("unmapped artifact steps should be blocked, got %q", reason)
	}
	if _, reason := classifiedJobCapabilityDecision(job, 1); reason != "workflow_capability_blocked" {
		t.Fatalf("partially mapped artifact steps should be blocked, got %q", reason)
	}
	if _, reason := classifiedJobCapabilityDecision(job, binding.MappedArtifactStepCount); reason != "" {
		t.Fatalf("fully mapped artifact steps should be admitted, got %q", reason)
	}

	// External download-artifact (run-id / repository / github-token) must fail closed.
	externalYAML := []byte(`name: ci
on:
  push:
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@` + sha + `
        with:
          persist-credentials: false
      - uses: actions/download-artifact@` + sha + `
        with:
          name: ext
          run-id: "12345"
      - run: go test ./...
`)
	if _, err := derivePortableWorkflowExecutionBinding(externalYAML, gitBlobSHA1(externalYAML), "build", "go test ./..."); err == nil {
		t.Fatal("expected external download-artifact with run-id to fail closed")
	}

	// Unpinned upload-artifact must fail closed.
	unpinnedYAML := []byte(`name: ci
on:
  push:
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@` + sha + `
        with:
          persist-credentials: false
      - run: go test ./...
      - uses: actions/upload-artifact@v4
        with:
          name: out
          path: dist/app
`)
	if _, err := derivePortableWorkflowExecutionBinding(unpinnedYAML, gitBlobSHA1(unpinnedYAML), "build", "go test ./..."); err == nil {
		t.Fatal("expected unpinned upload-artifact@v4 to fail closed")
	}
}

type staticWorkflowSourceResolver struct {
	files map[string]struct {
		content []byte
		blobSHA string
	}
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
	f := r.files[filePath]
	return f.content, f.blobSHA, nil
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
	downloadBlob := gitBlobSHA1(downloadWorkflow)
	uploadBlob := gitBlobSHA1(uploadOnlyWorkflow)
	classification := &workflowClassificationReport{
		Workflows: []workflowClassificationWorkflow{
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
		Jobs: []workflowClassificationJob{
			{
				Workflow:      ".github/workflows/download.yml",
				Job:           "consume",
				Shape:         "JOB",
				SelectorState: "STATIC",
				FindingCodes:  []string{"GITHUB_HOSTED", "ACTIONS_ARTIFACT_DEPENDENCY"},
				Capabilities: &workflowClassificationCapabilities{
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
				Capabilities: &workflowClassificationCapabilities{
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
		event:          directTriggerEvent{Event: "push", Repo: "org/repo", HeadSHA: sha},
		classification: classification,
		resolver:       resolver,
		stderr:         io.Discard,
	}
	_, _, _, reason, unverified := resolveDirectWorkflowBinding(execution, &directTrigger{
		WorkflowPath: ".github/workflows/download.yml",
		JobID:        "consume",
		Command:      "./in/app/run.sh",
	})
	if reason != "workflow_capability_blocked" || unverified {
		t.Fatalf("direct admission with download-artifact = (%q, %v), want (workflow_capability_blocked, false)", reason, unverified)
	}
	_, _, binding, reason, unverified := resolveDirectWorkflowBinding(execution, &directTrigger{
		WorkflowPath: ".github/workflows/upload.yml",
		JobID:        "build",
		Command:      "go build -o dist/app ./...",
	})
	if reason != "" || unverified || binding == nil || len(binding.ArtifactPaths) != 1 || binding.ArtifactPaths[0] != "dist/app" {
		t.Fatalf("direct admission with upload-only = (binding=%+v, reason=%q, unverified=%v), want admitted with dist/app", binding, reason, unverified)
	}
}
