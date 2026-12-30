package workflow

import (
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
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(workflowYAML, blobSHA, "build", "go build -o dist/app ./...", nil, nil)
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBindingWithSecondaryResolver: %v", err)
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

	// Classification capability check admits when mappedArtifactSteps >= ActionsArtifactStepCount.
	caps := &WorkflowClassificationCapabilities{
		PermissionResolution:      "JOB_EXPLICIT",
		WritePermissions:          []string{},
		SecretReferences:          []string{},
		ActionsArtifactDependency: true,
		ActionsArtifactStepCount:  2,
	}
	job := &WorkflowClassificationJob{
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
}

func TestWorkflowArtifactNamedDownloadResolution(t *testing.T) {
	sha := strings.Repeat("a", 40)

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
	namedBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(namedOnlyYAML, gitBlobSHA1(namedOnlyYAML), "consume", "./in/app/test.sh", nil, nil)
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBindingWithSecondaryResolver(namedOnly): %v", err)
	}
	if len(namedBinding.ArtifactDownloads) != 1 || namedBinding.ArtifactDownloads[0].Name != "app-bin" || namedBinding.ArtifactDownloads[0].Input.Path != "" {
		t.Fatalf("named-only download should preserve name without widening to **: %+v", namedBinding.ArtifactDownloads)
	}
	resolved, err := ResolveNamedWorkflowArtifactInputs(namedBinding.ArtifactDownloads, []PortableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app"}},
		{Name: "other-bundle", Paths: []string{"dist/other"}},
	})
	if err != nil || len(resolved) != 1 || resolved[0].Path != "dist/app" || resolved[0].Dest != "in/app" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs = (%+v, %v), want [dist/app -> in/app]", resolved, err)
	}
	if _, err := ResolveNamedWorkflowArtifactInputs(namedBinding.ArtifactDownloads, []PortableWorkflowArtifactUpload{
		{Name: "other-bundle", Paths: []string{"dist/other"}},
	}); err == nil {
		t.Fatal("expected ResolveNamedWorkflowArtifactInputs to fail closed when named upload is missing")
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
	namedPatternBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(namedPatternYAML, gitBlobSHA1(namedPatternYAML), "consume", "./in/app/test.sh", nil, nil)
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBindingWithSecondaryResolver(namedPattern): %v", err)
	}
	filtered, err := ResolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []PortableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/debug.sym", "docs/readme.md"}},
		{Name: "other-bundle", Paths: []string{"dist/other.bin"}},
	})
	if err != nil || len(filtered) != 1 || filtered[0].Path != "dist/app.bin" || filtered[0].Dest != "in/app" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs(named+pattern) = (%+v, %v), want [dist/app.bin -> in/app]", filtered, err)
	}
	narrowed, err := ResolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []PortableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/**"}},
	})
	if err != nil || len(narrowed) != 1 || narrowed[0].Path != "dist/*.bin" || narrowed[0].Dest != "in/app" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs(named+narrow glob) = (%+v, %v), want [dist/*.bin -> in/app]", narrowed, err)
	}
	if _, err := ResolveNamedWorkflowArtifactInputs(namedPatternBinding.ArtifactDownloads, []PortableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"docs/readme.md"}},
	}); err == nil {
		t.Fatal("expected ResolveNamedWorkflowArtifactInputs to fail closed when pattern matches no path in named upload")
	}
}

func TestWorkflowArtifactNamedDownloadGlobOverlap(t *testing.T) {
	// Named download without pattern must deduplicate repeated paths across
	// multiple upstream uploads sharing the same artifact name.
	deduped, err := ResolveNamedWorkflowArtifactInputs([]PortableWorkflowArtifactDownload{{
		Name:  "app-bin",
		Input: domain.ArtifactInput{Dest: "in/app", Required: true},
	}}, []PortableWorkflowArtifactUpload{
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/manifest.json"}},
		{Name: "app-bin", Paths: []string{"dist/app.bin", "dist/extra.txt"}},
	})
	if err != nil || len(deduped) != 3 || deduped[0].Path != "dist/app.bin" || deduped[1].Path != "dist/manifest.json" || deduped[2].Path != "dist/extra.txt" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs(named no-pattern dedup) = (%+v, %v), want 3 unique paths", deduped, err)
	}

	// Named download glob partially overlapping an upload glob (e.g. a/*.js vs a/b*)
	// must be narrowed to the exact overlap (a/b*.js) rather than widening to a/b*,
	// while disjoint globs (e.g. a/*.js vs a/*.ts) must fail closed.
	partialOverlap, err := ResolveNamedWorkflowArtifactInputs([]PortableWorkflowArtifactDownload{{
		Name:  "js-bundle",
		Input: domain.ArtifactInput{Path: "a/b*", Dest: "in/js", Required: true},
	}}, []PortableWorkflowArtifactUpload{
		{Name: "js-bundle", Paths: []string{"a/*.js"}},
		{Name: "other-bundle", Paths: []string{"a/bar.txt"}},
	})
	if err != nil || len(partialOverlap) != 1 || partialOverlap[0].Path != "a/b*.js" || partialOverlap[0].Dest != "in/js" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs(partial glob overlap) = (%+v, %v), want [a/b*.js -> in/js]", partialOverlap, err)
	}
	if matchWorkflowArtifactPattern(partialOverlap[0].Path, "a/bar.txt") || !matchWorkflowArtifactPattern(partialOverlap[0].Path, "a/bar.js") {
		t.Fatalf("narrowed overlap %q must match a/bar.js and reject a/bar.txt", partialOverlap[0].Path)
	}
	if _, err := ResolveNamedWorkflowArtifactInputs([]PortableWorkflowArtifactDownload{{
		Name:  "js-bundle",
		Input: domain.ArtifactInput{Path: "a/*.ts", Dest: "in/js", Required: true},
	}}, []PortableWorkflowArtifactUpload{
		{Name: "js-bundle", Paths: []string{"a/*.js"}},
	}); err == nil {
		t.Fatal("expected disjoint globs (a/*.ts vs a/*.js) to fail closed")
	}
}

func TestGlobAtomsIntersectUnicodeRanges(t *testing.T) {
	if got, ok := intersectGlobAtoms("[α-ω]", "[μ-ώ]"); !ok || got != "[μ-ω]" {
		t.Fatalf("intersectGlobAtoms([α-ω], [μ-ώ]) = (%q, %v), want ([μ-ω], true)", got, ok)
	}
	if _, ok := intersectGlobAtoms("[α-γ]", "[δ-ζ]"); ok {
		t.Fatal("expected disjoint Greek Unicode ranges [α-γ] and [δ-ζ] not to intersect")
	}
	if got, ok := intersectGlobAtoms("[^a-z]", "[α-ω]"); !ok || got != "[α-ω]" {
		t.Fatalf("intersectGlobAtoms([^a-z], [α-ω]) = (%q, %v), want ([α-ω], true)", got, ok)
	}
	if _, ok := intersectGlobAtoms("[^α-ω]", "[α-ω]"); ok {
		t.Fatal("expected [^α-ω] and [α-ω] not to intersect")
	}
	if got, ok := intersectGlobAtoms("é", "[à-ÿ]"); !ok || got != "é" {
		t.Fatalf("intersectGlobAtoms(é, [à-ÿ]) = (%q, %v), want (é, true)", got, ok)
	}

	resolved, err := ResolveNamedWorkflowArtifactInputs([]PortableWorkflowArtifactDownload{{
		Name:  "i18n",
		Input: domain.ArtifactInput{Path: "a/[β-δ]*.js", Dest: "in/i18n", Required: true},
	}}, []PortableWorkflowArtifactUpload{
		{Name: "i18n", Paths: []string{"a/[α-γ]*.js"}},
	})
	if err != nil || len(resolved) != 1 || resolved[0].Path != "a/[β-γ]*.js" {
		t.Fatalf("ResolveNamedWorkflowArtifactInputs(unicode range overlap) = (%+v, %v), want [a/[β-γ]*.js]", resolved, err)
	}
	if _, err := ResolveNamedWorkflowArtifactInputs([]PortableWorkflowArtifactDownload{{
		Name:  "i18n",
		Input: domain.ArtifactInput{Path: "a/[δ-ζ]*.js", Dest: "in/i18n", Required: true},
	}}, []PortableWorkflowArtifactUpload{
		{Name: "i18n", Paths: []string{"a/[α-γ]*.js"}},
	}); err == nil {
		t.Fatal("expected disjoint Unicode glob ranges to fail closed")
	}
}

func TestWorkflowArtifactActionFailClosed(t *testing.T) {
	sha := strings.Repeat("a", 40)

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
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(externalYAML, gitBlobSHA1(externalYAML), "build", "go test ./...", nil, nil); err == nil {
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
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(unpinnedYAML, gitBlobSHA1(unpinnedYAML), "build", "go test ./...", nil, nil); err == nil {
		t.Fatal("expected unpinned upload-artifact@v4 to fail closed")
	}
}
