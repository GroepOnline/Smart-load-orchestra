package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func filteredWorkflowBlobForTests(onBlock string) []byte {
	return []byte(`name: Filtered
` + onBlock + `
jobs:
  test:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
}

func pullRequestFilterEventForTests() directTriggerEvent {
	return directTriggerEvent{
		Event:      "pull_request",
		Action:     discoveryObservedAction,
		Repo:       "org/repo",
		Ref:        "feature",
		BaseRef:    "dev",
		HeadSHA:    testDirectHeadSHA,
		PullNumber: 7,
	}
}

func validateWorkflowFilterBindingForTests(content []byte, event directTriggerEvent, resolver *fakeTreeResolver) error {
	trigger := &directTrigger{WorkflowPath: ".github/workflows/ci.yml", JobID: "test", Command: "go test ./..."}
	workflow := &workflowClassificationWorkflow{BlobSHA: gitBlobSHA1(content)}
	resolver.fileContent = content
	resolver.fileSHA = workflow.BlobSHA
	_, err := validateDirectWorkflowCommandBinding(context.Background(), resolver, event, trigger, workflow)
	return err
}

func TestWorkflowFilterBindingPullRequestPaths(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    branches: [dev, main]
    paths:
      - "web/components/ui/**"
      - "scripts/check-ui-slop.py"
`)
	for _, tc := range []struct {
		name       string
		files      []string
		baseRef    string
		wantErr    bool
		unverified bool
	}{
		{name: "recursive path match", files: []string{"web/components/ui/tabs.tsx"}, baseRef: "dev"},
		{name: "exact path match", files: []string{"scripts/check-ui-slop.py"}, baseRef: "main"},
		{name: "path mismatch", files: []string{"README.md"}, baseRef: "dev", wantErr: true},
		{name: "branch mismatch", files: []string{"scripts/check-ui-slop.py"}, baseRef: "release", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolver := &fakeTreeResolver{pullFiles: tc.files}
			event := pullRequestFilterEventForTests()
			event.BaseRef = tc.baseRef
			err := validateWorkflowFilterBindingForTests(content, event, resolver)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
			if tc.wantErr && !errors.Is(err, errWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v is not invalid filter evidence", err)
			}
			wantPullCalls := 1
			if tc.baseRef != "dev" && tc.baseRef != "main" {
				wantPullCalls = 0
			}
			if len(resolver.pullCalls) != wantPullCalls || (wantPullCalls == 1 && resolver.pullCalls[0] != 7) {
				t.Fatalf("pull calls=%v", resolver.pullCalls)
			}
		})
	}
}

func TestWorkflowFilterBindingPullRequestUsesExactBaseCompareWhenPresent(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    branches: [dev]
    paths: ["scripts/check-ui-slop.py"]
`)
	resolver := &fakeTreeResolver{compareFiles: []string{"scripts/check-ui-slop.py"}}
	event := pullRequestFilterEventForTests()
	event.BaseSHA = testDirectBeforeSHA
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); err != nil {
		t.Fatal(err)
	}
	if len(resolver.compareCalls) != 1 || !strings.Contains(resolver.compareCalls[0], testDirectBeforeSHA+"..."+testDirectHeadSHA) {
		t.Fatalf("compare calls=%v", resolver.compareCalls)
	}
	if len(resolver.pullCalls) != 0 {
		t.Fatalf("pull file fallback was used despite exact base provenance: %v", resolver.pullCalls)
	}
}

func TestWorkflowFilterBindingUnverifiedEvidence(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    branches: [dev]
    paths: ["scripts/check-ui-slop.py"]
`)
	resolver := &fakeTreeResolver{pullFiles: []string{"scripts/check-ui-slop.py"}}
	event := pullRequestFilterEventForTests()
	event.BaseRef = ""
	err := validateWorkflowFilterBindingForTests(content, event, resolver)
	if !errors.Is(err, errWorkflowFilterBindingUnverified) {
		t.Fatalf("missing base err=%v", err)
	}
	if len(resolver.pullCalls) != 0 {
		t.Fatal("file evidence was read before branch provenance was complete")
	}

	event = pullRequestFilterEventForTests()
	resolver = &fakeTreeResolver{pullErr: errors.New("api unavailable")}
	err = validateWorkflowFilterBindingForTests(content, event, resolver)
	if !errors.Is(err, errWorkflowFilterBindingUnverified) {
		t.Fatalf("resolver err=%v", err)
	}

	event = pullRequestFilterEventForTests()
	event.Action = "synchronize"
	resolver = &fakeTreeResolver{pullFiles: []string{"scripts/check-ui-slop.py"}}
	err = validateWorkflowFilterBindingForTests(content, event, resolver)
	if !errors.Is(err, errWorkflowFilterBindingUnverified) {
		t.Fatalf("missing signed-event base SHA err=%v", err)
	}
	if len(resolver.pullCalls) != 0 {
		t.Fatal("current-state file fallback was used for a signed event without base provenance")
	}
}

func TestWorkflowFilterBindingPushCompareEvidence(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  push:
    branches: [main]
    paths: ["internal/**"]
`)
	event := directTriggerEvent{
		Event:   "push",
		Repo:    "org/repo",
		Ref:     "refs/heads/main",
		Before:  testDirectBeforeSHA,
		HeadSHA: testDirectHeadSHA,
	}
	resolver := &fakeTreeResolver{compareFiles: []string{"internal/domain/job.go"}}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); err != nil {
		t.Fatal(err)
	}
	if len(resolver.compareCalls) != 1 || !strings.Contains(resolver.compareCalls[0], testDirectBeforeSHA+"..."+testDirectHeadSHA) {
		t.Fatalf("compare calls=%v", resolver.compareCalls)
	}

	resolver = &fakeTreeResolver{compareFiles: []string{"docs/readme.md"}}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, errWorkflowEventFilterInvalid) {
		t.Fatalf("mismatch err=%v", err)
	}

	event.Before = strings.Repeat("0", 40)
	resolver = &fakeTreeResolver{compareFiles: []string{"internal/domain/job.go"}}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, errWorkflowFilterBindingUnverified) {
		t.Fatalf("zero before err=%v", err)
	}
	if len(resolver.compareCalls) != 0 {
		t.Fatal("compare evidence was read for a zero before SHA")
	}
}

func TestWorkflowFilterBindingPushDivergedCompareIsUnverified(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  push:
    paths: ["internal/**"]
`)
	event := directTriggerEvent{
		Event:   "push",
		Repo:    "org/repo",
		Ref:     "refs/heads/main",
		Before:  testDirectBeforeSHA,
		HeadSHA: testDirectHeadSHA,
	}
	resolver := &fakeTreeResolver{compareFiles: []string{"internal/domain/job.go"}, compareRelation: "diverged"}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, errWorkflowFilterBindingUnverified) {
		t.Fatalf("diverged push compare err=%v", err)
	}
}

func TestWorkflowFilterBindingTagPushDoesNotEvaluatePaths(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  push:
    paths: ["internal/**"]
`)
	event := directTriggerEvent{
		Event:   "push",
		Repo:    "org/repo",
		Ref:     "refs/tags/v1",
		Before:  strings.Repeat("0", 40),
		HeadSHA: testDirectHeadSHA,
	}
	resolver := &fakeTreeResolver{compareErr: errors.New("compare must not be read")}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); err != nil {
		t.Fatal(err)
	}
	if len(resolver.compareCalls) != 0 {
		t.Fatal("compare evidence was read for a tag push")
	}

	content = filteredWorkflowBlobForTests(`on:
  push:
    branches: [main]
    paths: ["internal/**"]
`)
	err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{})
	if !errors.Is(err, errWorkflowEventFilterInvalid) {
		t.Fatalf("branch-filtered tag push err=%v", err)
	}
}

func TestWorkflowFilterBindingRejectsUnsupportedShapes(t *testing.T) {
	for name, onBlock := range map[string]string{
		"activity types": `on:
  pull_request:
    types: [opened]
    paths: ["x"]
`,
		"glob branch": `on:
  pull_request:
    branches: ["release/*"]
`,
		"negative branch": `on:
  pull_request:
    branches: ["!main"]
`,
		"glob path": `on:
  pull_request:
    paths: ["**.go"]
`,
		"negative path": `on:
  pull_request:
    paths: ["!README.md"]
`,
		"brace path": `on:
  pull_request:
    paths: ["src/{a,b}.go"]
`,
		"combined paths": `on:
  pull_request:
    paths: ["x"]
    paths-ignore: ["y"]
`,
	} {
		t.Run(name, func(t *testing.T) {
			content := filteredWorkflowBlobForTests(onBlock)
			resolver := &fakeTreeResolver{pullFiles: []string{"x"}}
			err := validateWorkflowFilterBindingForTests(content, pullRequestFilterEventForTests(), resolver)
			if !errors.Is(err, errWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestWorkflowFilterBindingPathsIgnoreSemantics(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    paths-ignore: ["docs/**"]
`)
	for _, tc := range []struct {
		name    string
		files   []string
		wantErr bool
	}{
		{name: "one unignored file runs", files: []string{"docs/a.md", "internal/x.go"}},
		{name: "all files ignored", files: []string{"docs/a.md", "docs/nested/b.md"}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolver := &fakeTreeResolver{pullFiles: tc.files}
			err := validateWorkflowFilterBindingForTests(content, pullRequestFilterEventForTests(), resolver)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestWorkflowFilterBindingDoesNotReadFilesWithoutPathsFilter(t *testing.T) {
	resolver := &fakeTreeResolver{}
	event := pullRequestFilterEventForTests()
	event.BaseRef = ""
	if err := validateWorkflowFilterBindingForTests(directWorkflowBlobForTests(), event, resolver); err != nil {
		t.Fatal(err)
	}
	if len(resolver.pullCalls) != 0 || len(resolver.compareCalls) != 0 {
		t.Fatalf("unexpected file evidence reads pull=%v compare=%v", resolver.pullCalls, resolver.compareCalls)
	}
}

func TestWorkflowTerminalSegmentStarPathFilterMatchesExactly(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    paths: ["scripts/check-live-bindings*"]
`)
	resolver := &fakeTreeResolver{pullFiles: []string{"scripts/check-live-bindings.test.mjs"}}
	if err := validateWorkflowFilterBindingForTests(content, pullRequestFilterEventForTests(), resolver); err != nil {
		t.Fatalf("terminal segment star exact positive rejected: %v", err)
	}
	resolver.pullFiles = []string{"scripts/check-live-bindings-deep/nested.mjs"}
	if err := validateWorkflowFilterBindingForTests(content, pullRequestFilterEventForTests(), resolver); err == nil {
		t.Fatal("terminal segment star crossed a path segment boundary")
	}
}

func TestWorkflowFilterBindingMergeGroupBranchesAndTypes(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  merge_group:
    types: [checks_requested]
    branches: [main]
`)
	event := directTriggerEvent{
		Event:   "merge_group",
		Repo:    "org/repo",
		Ref:     testDirectMergeGroupRef,
		BaseRef: "main",
		HeadSHA: testDirectMergeSHA,
	}
	resolver := &fakeTreeResolver{}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); err != nil {
		t.Fatalf("exact merge_group branch/types binding rejected: %v", err)
	}
	event.BaseRef = "release"
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, errWorkflowEventFilterInvalid) {
		t.Fatalf("target branch mismatch err=%v", err)
	}
}

func TestWorkflowFilterBindingMergeGroupRejectsUnsupportedFilters(t *testing.T) {
	event := directTriggerEvent{Event: "merge_group", Repo: "org/repo", Ref: testDirectMergeGroupRef, BaseRef: "main", HeadSHA: testDirectMergeSHA}
	for name, onBlock := range map[string]string{
		"paths": `on:
  merge_group:
    types: [checks_requested]
    paths: ["internal/**"]
`,
		"paths ignore": `on:
  merge_group:
    types: [checks_requested]
    paths-ignore: ["docs/**"]
`,
		"wrong type": `on:
  merge_group:
    types: [destroyed]
`,
		"extra type": `on:
  merge_group:
    types: [checks_requested, destroyed]
`,
	} {
		t.Run(name, func(t *testing.T) {
			content := filteredWorkflowBlobForTests(onBlock)
			if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, errWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v is not invalid filter evidence", err)
			}
		})
	}
}
