package workflow

import (
	"context"
	"errors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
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

func pullRequestFilterEventForTests() policy.DirectTriggerEvent {
	return policy.DirectTriggerEvent{
		Event:      "pull_request",
		Action:     policy.DiscoveryObservedAction,
		Repo:       "org/repo",
		Ref:        "feature",
		BaseRef:    "dev",
		HeadSHA:    testDirectHeadSHA,
		PullNumber: 7,
	}
}

func validateWorkflowFilterBindingForTests(content []byte, event policy.DirectTriggerEvent, resolver *fakeTreeResolver, workflows ...*WorkflowClassificationWorkflow) error {
	trigger := &policy.DirectTrigger{WorkflowPath: ".github/workflows/ci.yml", JobID: "test", Command: "go test ./..."}
	workflow := &WorkflowClassificationWorkflow{BlobSHA: gitBlobSHA1(content)}
	if len(workflows) != 0 {
		workflow = workflows[0]
		workflow.BlobSHA = gitBlobSHA1(content)
	}
	resolver.fileContent = content
	resolver.fileSHA = workflow.BlobSHA
	_, err := ValidateDirectWorkflowCommandBinding(context.Background(), resolver, event, trigger, workflow)
	return err
}

func classificationTriggerFilterDetailForTests(configured bool, values ...string) workflowClassificationTriggerFilterDetail {
	return workflowClassificationTriggerFilterDetail{Configured: configured, Valid: true, Values: append([]string{}, values...)}
}

func emptyClassificationTriggerFilterForTests() workflowClassificationTriggerFilter {
	empty := classificationTriggerFilterDetailForTests(false)
	return workflowClassificationTriggerFilter{
		Types:          empty,
		Branches:       empty,
		BranchesIgnore: empty,
		Tags:           empty,
		TagsIgnore:     empty,
		Paths:          empty,
		PathsIgnore:    empty,
	}
}

func TestWorkflowFilterBindingCrossChecksClassifierTriggerFilterEvidence(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    branches: [dev, main]
    paths:
      - "web/components/ui/**"
      - "scripts/check-ui-slop.py"
`)
	resolver := &fakeTreeResolver{pullFiles: []string{"web/components/ui/tabs.tsx"}}
	event := pullRequestFilterEventForTests()
	evidence := emptyClassificationTriggerFilterForTests()
	evidence.Branches = classificationTriggerFilterDetailForTests(true, "dev", "main")
	evidence.Paths = classificationTriggerFilterDetailForTests(true, "web/components/ui/**", "scripts/check-ui-slop.py")
	workflow := &WorkflowClassificationWorkflow{TriggerFilters: map[string]workflowClassificationTriggerFilter{"pull_request": evidence}}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver, workflow); err != nil {
		t.Fatalf("matching classifier trigger-filter evidence rejected: %v", err)
	}

	for name, mutate := range map[string]func(*workflowClassificationTriggerFilter){
		"value mismatch": func(filter *workflowClassificationTriggerFilter) {
			filter.Paths.Values[0] = "web/other/**"
		},
		"configured mismatch": func(filter *workflowClassificationTriggerFilter) {
			filter.Types = classificationTriggerFilterDetailForTests(true, "synchronize")
		},
		"malformed evidence": func(filter *workflowClassificationTriggerFilter) {
			filter.Malformed = true
		},
		"unsupported other key": func(filter *workflowClassificationTriggerFilter) {
			filter.OtherKeys = []string{"unexpected"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			mutated := evidence
			mutate(&mutated)
			badWorkflow := &WorkflowClassificationWorkflow{TriggerFilters: map[string]workflowClassificationTriggerFilter{"pull_request": mutated}}
			resolver := &fakeTreeResolver{pullFiles: []string{"web/components/ui/tabs.tsx"}}
			if err := validateWorkflowFilterBindingForTests(content, event, resolver, badWorkflow); err == nil {
				t.Fatal("inconsistent classifier trigger-filter evidence accepted")
			}
		})
	}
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
			if tc.wantErr && !errors.Is(err, ErrWorkflowEventFilterInvalid) {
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
	if !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
		t.Fatalf("missing base err=%v", err)
	}
	if len(resolver.pullCalls) != 0 {
		t.Fatal("file evidence was read before branch provenance was complete")
	}

	event = pullRequestFilterEventForTests()
	resolver = &fakeTreeResolver{pullErr: errors.New("api unavailable")}
	err = validateWorkflowFilterBindingForTests(content, event, resolver)
	if !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
		t.Fatalf("resolver err=%v", err)
	}

	event = pullRequestFilterEventForTests()
	event.Action = "synchronize"
	resolver = &fakeTreeResolver{pullFiles: []string{"scripts/check-ui-slop.py"}}
	err = validateWorkflowFilterBindingForTests(content, event, resolver)
	if !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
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
	event := policy.DirectTriggerEvent{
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
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("mismatch err=%v", err)
	}

	event.Before = strings.Repeat("0", 40)
	resolver = &fakeTreeResolver{compareFiles: []string{"internal/domain/job.go"}}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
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
	event := policy.DirectTriggerEvent{
		Event:   "push",
		Repo:    "org/repo",
		Ref:     "refs/heads/main",
		Before:  testDirectBeforeSHA,
		HeadSHA: testDirectHeadSHA,
	}
	resolver := &fakeTreeResolver{compareFiles: []string{"internal/domain/job.go"}, compareRelation: "diverged"}
	if err := validateWorkflowFilterBindingForTests(content, event, resolver); !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
		t.Fatalf("diverged push compare err=%v", err)
	}
}

func TestWorkflowFilterBindingTagPushDoesNotEvaluatePaths(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  push:
    paths: ["internal/**"]
`)
	event := policy.DirectTriggerEvent{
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
	if !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("branch-filtered tag push err=%v", err)
	}
}

func TestWorkflowFilterBindingRejectsUnsupportedShapes(t *testing.T) {
	for name, onBlock := range map[string]string{
		"unknown activity type": `on:
  pull_request:
    types: [not_a_documented_type]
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
			if !errors.Is(err, ErrWorkflowEventFilterInvalid) {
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

func TestWorkflowFilterBindingPullRequestTypes(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  pull_request:
    types: [opened, synchronize]
`)
	for _, tc := range []struct {
		name       string
		action     string
		wantErr    bool
		unverified bool
	}{
		{name: "listed synchronize action", action: "synchronize"},
		{name: "listed opened action", action: "opened"},
		{name: "unlisted reopened action", action: "reopened", wantErr: true},
		{name: "polling observation lacks activity", action: policy.DiscoveryObservedAction, wantErr: true, unverified: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := pullRequestFilterEventForTests()
			event.Action = tc.action
			err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
			if tc.unverified && !errors.Is(err, ErrWorkflowFilterBindingUnverified) {
				t.Fatalf("err=%v is not unverified filter evidence", err)
			}
			if tc.wantErr && !tc.unverified && !errors.Is(err, ErrWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v is not invalid filter evidence", err)
			}
		})
	}
}

func TestWorkflowFilterBindingPushTags(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  push:
    tags: [v1, v2]
`)
	event := policy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/tags/v1", Before: strings.Repeat("0", 40), HeadSHA: testDirectHeadSHA}
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); err != nil {
		t.Fatalf("exact matching tag rejected: %v", err)
	}
	event.Ref = "refs/tags/v3"
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("tag mismatch err=%v", err)
	}

	content = filteredWorkflowBlobForTests(`on:
  push:
    tags-ignore: [v2]
`)
	event.Ref = "refs/tags/v1"
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); err != nil {
		t.Fatalf("unignored tag rejected: %v", err)
	}
	event.Ref = "refs/tags/v2"
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("ignored tag err=%v", err)
	}
}

func TestWorkflowFilterBindingPushRefFilterFamilies(t *testing.T) {
	tagEvent := policy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/tags/v1", Before: strings.Repeat("0", 40), HeadSHA: testDirectHeadSHA}
	branchEvent := policy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", Before: strings.Repeat("0", 40), HeadSHA: testDirectHeadSHA}

	tagsOnly := filteredWorkflowBlobForTests(`on:
  push:
    tags: [v1]
`)
	if err := validateWorkflowFilterBindingForTests(tagsOnly, branchEvent, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("tags-only branch push err=%v", err)
	}

	branchesOnly := filteredWorkflowBlobForTests(`on:
  push:
    branches: [main]
`)
	if err := validateWorkflowFilterBindingForTests(branchesOnly, tagEvent, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("branches-only tag push err=%v", err)
	}

	bothFamilies := filteredWorkflowBlobForTests(`on:
  push:
    branches: [main]
    tags: [v1]
`)
	if err := validateWorkflowFilterBindingForTests(bothFamilies, branchEvent, &fakeTreeResolver{}); err != nil {
		t.Fatalf("matching branch with both families rejected: %v", err)
	}
	if err := validateWorkflowFilterBindingForTests(bothFamilies, tagEvent, &fakeTreeResolver{}); err != nil {
		t.Fatalf("matching tag with both families rejected: %v", err)
	}

	noFamilies := filteredWorkflowBlobForTests(`on: push`)
	if err := validateWorkflowFilterBindingForTests(noFamilies, tagEvent, &fakeTreeResolver{}); err != nil {
		t.Fatalf("unfiltered tag push rejected: %v", err)
	}
}

func TestWorkflowFilterBindingPushRejectsUnsupportedTagShapes(t *testing.T) {
	event := policy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/tags/v1", Before: strings.Repeat("0", 40), HeadSHA: testDirectHeadSHA}
	for name, onBlock := range map[string]string{
		"combined tags": `on:
  push:
    tags: [v1]
    tags-ignore: [v2]
`,
		"glob tag": `on:
  push:
    tags: ["v1.*"]
`,
		"negative tag": `on:
  push:
    tags: ["!v1"]
`,
		"types on push": `on:
  push:
    types: [opened]
`,
	} {
		t.Run(name, func(t *testing.T) {
			content := filteredWorkflowBlobForTests(onBlock)
			if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v is not invalid filter evidence", err)
			}
		})
	}
}

func TestWorkflowFilterBindingMergeGroupBranchesAndTypes(t *testing.T) {
	content := filteredWorkflowBlobForTests(`on:
  merge_group:
    types: [checks_requested]
    branches: [main]
`)
	event := policy.DirectTriggerEvent{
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
	if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
		t.Fatalf("target branch mismatch err=%v", err)
	}
}

func TestWorkflowFilterBindingMergeGroupRejectsUnsupportedFilters(t *testing.T) {
	event := policy.DirectTriggerEvent{Event: "merge_group", Repo: "org/repo", Ref: testDirectMergeGroupRef, BaseRef: "main", HeadSHA: testDirectMergeSHA}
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
			if err := validateWorkflowFilterBindingForTests(content, event, &fakeTreeResolver{}); !errors.Is(err, ErrWorkflowEventFilterInvalid) {
				t.Fatalf("err=%v is not invalid filter evidence", err)
			}
		})
	}
}
