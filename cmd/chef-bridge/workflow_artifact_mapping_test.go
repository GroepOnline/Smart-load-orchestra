package main

import (
	"strings"
	"testing"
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
	if len(binding.ArtifactInputs) != 1 || binding.ArtifactInputs[0].Path != "*.bin" || binding.ArtifactInputs[0].Dest != "in/prev" {
		t.Fatalf("ArtifactInputs=%+v, want [{*.bin in/prev true}]", binding.ArtifactInputs)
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
