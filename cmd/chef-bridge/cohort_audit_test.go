package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const cohortAuditCheckoutSHA = "3d3c42e5aac5ba805825da76410c181273ba90b1"
const cohortAuditSetupPythonSHA = "a26ff69c30c7c9a8e1648b8a3f9281a2189e45ce"

func cohortAuditPortableWorkflow() []byte {
	return []byte(fmt.Sprintf(`name: Portable validation
on:
  push:
    branches: [main]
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
`, cohortAuditCheckoutSHA, cohortAuditSetupPythonSHA))
}

func TestAuditPortableWorkflowJobPositive(t *testing.T) {
	audit, err := auditPortableWorkflowJobWithSecondaryResolver(cohortAuditPortableWorkflow(), "validate", nil, nil)
	if err != nil {
		t.Fatalf("portable workflow audit rejected: %v", err)
	}
	if audit.selectorCommand != "python3 --version" || audit.selectorCandidateCount != 2 || audit.runStepCount != 2 {
		t.Fatalf("unexpected selector evidence: %+v", audit)
	}
	if audit.executionTimeoutSec == nil || *audit.executionTimeoutSec != 1200 {
		t.Fatalf("unexpected timeout evidence: %+v", audit.executionTimeoutSec)
	}
	if len(audit.toolchainRequirements) != 1 || audit.toolchainRequirements[0].Toolchain != domain.ToolchainPython || audit.toolchainRequirements[0].VersionSpec != "3.12" {
		t.Fatalf("unexpected toolchain evidence: %+v", audit.toolchainRequirements)
	}
}

func TestAuditPortableWorkflowJobReportsRustComponentEvidence(t *testing.T) {
	content := []byte(fmt.Sprintf(`name: Rust validation
on:
  push:
    branches: [main]
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@%s
        with:
          persist-credentials: false
      - uses: dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca
        with:
          toolchain: 1.98.0
          components: rustfmt, clippy
      - run: cargo test --locked
`, cohortAuditCheckoutSHA))
	audit, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, nil)
	if err != nil {
		t.Fatalf("rust portable workflow audit rejected: %v", err)
	}
	if len(audit.toolchainRequirements) != 1 {
		t.Fatalf("unexpected rust toolchain evidence: %+v", audit.toolchainRequirements)
	}
	requirement := audit.toolchainRequirements[0]
	if requirement.Toolchain != domain.ToolchainRust || requirement.VersionSpec != "1.98.0" || len(requirement.Components) != 2 || requirement.Components[0] != domain.ToolchainComponentClippy || requirement.Components[1] != domain.ToolchainComponentRustfmt {
		t.Fatalf("unexpected rust requirement evidence: %+v", requirement)
	}
	rowJSON, err := json.Marshal(discoveryCohortAuditJob{Status: "portable_candidate", ToolchainRequirements: audit.toolchainRequirements})
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{`"toolchain":"rust"`, `"version_spec":"1.98.0"`, `"components":["clippy","rustfmt"]`} {
		if !strings.Contains(string(rowJSON), part) {
			t.Fatalf("audit row misses %s: %s", part, rowJSON)
		}
	}
}

func TestCheckoutFetchDepthEvidenceIsAbsentBeforePortableBinding(t *testing.T) {
	workloadJSON, err := json.Marshal(workloadCatalogAuditRecord{})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(workloadJSON, []byte("checkout_fetch_depth")) {
		t.Fatalf("unbound workload audit emits misleading checkout depth: %s", workloadJSON)
	}
	discoveryJSON, err := json.Marshal(discoveryCohortAuditJob{})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(discoveryJSON, []byte("checkout_fetch_depth")) {
		t.Fatalf("unbound discovery audit emits misleading checkout depth: %s", discoveryJSON)
	}
}

func TestAuditPortableWorkflowJobReportsCheckoutFetchDepth(t *testing.T) {
	content := bytes.Replace(cohortAuditPortableWorkflow(), []byte("persist-credentials: false\n"), []byte("persist-credentials: false\n          fetch-depth: 0\n"), 1)
	audit, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, nil)
	if err != nil {
		t.Fatalf("full-history portable workflow audit rejected: %v", err)
	}
	if audit.checkoutFetchDepth != 0 {
		t.Fatalf("checkout fetch depth=%d, want full-history depth 0", audit.checkoutFetchDepth)
	}
}

func TestAuditPortableWorkflowJobRejectsMissingCheckout(t *testing.T) {
	content := []byte(`name: Invalid
on: push
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    steps:
      - run: python3 --version
`)
	if _, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, nil); err == nil || !strings.Contains(err.Error(), "checkout materialization") {
		t.Fatalf("missing checkout was not rejected exactly: %v", err)
	}
}

func TestAuditPortableWorkflowJobRejectsMissingSelector(t *testing.T) {
	content := []byte(fmt.Sprintf(`name: Multiline only
on: push
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@%s
        with:
          persist-credentials: false
      - run: |
          python3 --version
          python3 -m unittest discover -v
`, cohortAuditCheckoutSHA))
	if _, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, nil); !errors.Is(err, errPortableSelectorCommandMissing) {
		t.Fatalf("multiline-only workflow did not fail closed as missing selector: %v", err)
	}
}

type cohortAuditResolverFile struct {
	content []byte
	blobSHA string
	err     error
}

type cohortAuditResolver struct {
	files map[string]cohortAuditResolverFile
	trees map[string]string
	calls []string
}

func cohortAuditResolverKey(owner, repo, filePath, commitSHA string) string {
	return owner + "/" + repo + ":" + filePath + ":" + commitSHA
}

func cohortAuditResolverTreeKey(owner, repo, commitSHA string) string {
	return owner + "/" + repo + ":" + commitSHA
}

func (f *cohortAuditResolver) GetCommitTree(_ context.Context, owner, repo, commitSHA string) (string, error) {
	treeSHA, ok := f.trees[cohortAuditResolverTreeKey(owner, repo, commitSHA)]
	if !ok {
		return "", errors.New("missing tree fixture")
	}
	return treeSHA, nil
}

func (f *cohortAuditResolver) GetCommitParents(context.Context, string, string, string) ([]string, error) {
	return nil, errors.New("not used")
}

func (f *cohortAuditResolver) GetRefHead(context.Context, string, string, string) (string, error) {
	return "", errors.New("not used")
}

func (f *cohortAuditResolver) GetFileContent(_ context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	key := cohortAuditResolverKey(owner, repo, filePath, commitSHA)
	f.calls = append(f.calls, key)
	file, ok := f.files[key]
	if !ok {
		return nil, "", errors.New("missing fixture")
	}
	return file.content, file.blobSHA, file.err
}

func TestAuditWorkloadCatalogSelectsExactPortableCandidates(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	blockedCommitSHA := strings.Repeat("3", 40)
	unresolvedCommitSHA := strings.Repeat("4", 40)
	portable := cohortAuditPortableWorkflow()
	blocked := []byte(fmt.Sprintf(`name: Unsupported action
on: push
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@%s
        with:
          persist-credentials: false
      - uses: astral-sh/setup-uv@%s
      - run: uv run pytest
`, cohortAuditCheckoutSHA, strings.Repeat("5", 40)))
	resolver := &cohortAuditResolver{
		files: map[string]cohortAuditResolverFile{
			cohortAuditResolverKey("GroepOnline", "portable", ".github/workflows/ci.yml", commitSHA):       {content: portable, blobSHA: gitBlobSHA1(portable)},
			cohortAuditResolverKey("GroepOnline", "blocked", ".github/workflows/ci.yml", blockedCommitSHA): {content: blocked, blobSHA: gitBlobSHA1(blocked)},
			cohortAuditResolverKey("GroepOnline", "missing", ".github/workflows/ci.yml", unresolvedCommitSHA): {
				err: errors.New("not found"),
			},
		},
		trees: map[string]string{
			cohortAuditResolverTreeKey("GroepOnline", "portable", commitSHA):              treeSHA,
			cohortAuditResolverTreeKey("GroepOnline", "blocked", blockedCommitSHA):        treeSHA,
			cohortAuditResolverTreeKey("GroepOnline", "missing", unresolvedCommitSHA):     treeSHA,
			cohortAuditResolverTreeKey("GroepOnline", "not-scanned", unresolvedCommitSHA): treeSHA,
		},
	}
	catalog := map[string]any{
		"catalog_version": "test/v1",
		"workloads": []map[string]any{
			{"fit": "go-candidate", "repo": "GroepOnline/portable", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": commitSHA, "source_tree_sha": treeSHA},
			{"fit": "go-candidate", "repo": "GroepOnline/blocked", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": blockedCommitSHA, "source_tree_sha": treeSHA},
			{"fit": "go-candidate", "repo": "GroepOnline/missing", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": unresolvedCommitSHA, "source_tree_sha": treeSHA},
			{"fit": "conditional", "repo": "GroepOnline/not-scanned", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": commitSHA, "source_tree_sha": treeSHA},
		},
	}
	raw, err := json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := auditWorkloadCatalog(context.Background(), path, "go-candidate", resolver)
	if err != nil {
		t.Fatalf("catalog audit failed: %v", err)
	}
	if report.Counts.Input != 3 || report.Counts.PortableCandidates != 1 || report.Counts.BindingBlocked != 1 || report.Counts.ResolutionUnverified != 1 {
		t.Fatalf("unexpected audit counts: %+v", report.Counts)
	}
	if len(report.Workloads) != 3 {
		t.Fatalf("unexpected report workload count: %+v", report.Workloads)
	}
	if report.Workloads[0].Status != "portable_candidate" || report.Workloads[0].SelectorCommand != "python3 --version" || report.Workloads[0].WorkflowBlobSHA != gitBlobSHA1(portable) {
		t.Fatalf("portable candidate evidence mismatch: %+v", report.Workloads[0])
	}
	if report.Workloads[1].Status != "binding_blocked" || !strings.Contains(report.Workloads[1].Blocker, "unsupported modifiers or inputs") {
		t.Fatalf("blocked evidence mismatch: %+v", report.Workloads[1])
	}
	if report.Workloads[2].Status != "resolution_unverified" {
		t.Fatalf("unverified evidence mismatch: %+v", report.Workloads[2])
	}
	if len(resolver.calls) != 3 {
		t.Fatalf("conditional record was scanned or resolver calls missing: %v", resolver.calls)
	}
}

func TestAuditWorkloadCatalogReadsShardedManifest(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	portable := cohortAuditPortableWorkflow()
	resolver := &cohortAuditResolver{
		files: map[string]cohortAuditResolverFile{
			cohortAuditResolverKey("GroepOnline", "portable", ".github/workflows/ci.yml", commitSHA): {content: portable, blobSHA: gitBlobSHA1(portable)},
		},
		trees: map[string]string{cohortAuditResolverTreeKey("GroepOnline", "portable", commitSHA): treeSHA},
	}
	dir := t.TempDir()
	rows := []map[string]any{{"fit": "go-candidate", "repo": "GroepOnline/portable", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": commitSHA, "source_tree_sha": treeSHA}}
	shardRaw, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	shardRaw = append(shardRaw, '\n')
	shardPath := filepath.Join(dir, "catalog.workloads-0001.json")
	if err := os.WriteFile(shardPath, shardRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	manifest := fmt.Sprintf(`{"catalog_version":"test/v1","workload_shards":[{"path":"catalog.workloads-0001.json","workload_count":1,"sha256":"%x"}]}`+"\n", sha256.Sum256(shardRaw))
	catalogPath := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(catalogPath, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := auditWorkloadCatalog(context.Background(), catalogPath, "go-candidate", resolver)
	if err != nil {
		t.Fatalf("sharded catalog audit failed: %v", err)
	}
	if report.Counts.PortableCandidates != 1 || len(report.Workloads) != 1 {
		t.Fatalf("unexpected sharded audit report: %+v", report)
	}
}

func TestAuditWorkloadCatalogRejectsShardHashMismatch(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rows.json"), []byte(`[{"fit":"go-candidate"}]`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(catalogPath, []byte(`{"catalog_version":"test/v1","workload_shards":[{"path":"rows.json","workload_count":1,"sha256":"`+strings.Repeat("0", 64)+`"}]}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver := &cohortAuditResolver{files: map[string]cohortAuditResolverFile{}, trees: map[string]string{}}
	if _, err := auditWorkloadCatalog(context.Background(), catalogPath, "go-candidate", resolver); err == nil || !strings.Contains(err.Error(), "sha256") {
		t.Fatalf("shard hash mismatch accepted or wrong error: %v", err)
	}
}

func TestAuditWorkloadCatalogRejectsMalformedIdentity(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	resolver := &cohortAuditResolver{files: map[string]cohortAuditResolverFile{}}
	catalog := map[string]any{
		"catalog_version": "test/v1",
		"workloads": []map[string]any{
			{"fit": "go-candidate", "repo": "invalid", "workflow_path": ".github/workflows/ci.yml", "job_id": "validate", "source_commit_sha": commitSHA, "source_tree_sha": strings.Repeat("2", 40)},
		},
	}
	raw, err := json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := auditWorkloadCatalog(context.Background(), path, "go-candidate", resolver)
	if err != nil {
		t.Fatalf("malformed record should be evidence, not scan failure: %v", err)
	}
	if report.Counts.CatalogInputInvalid != 1 || len(resolver.calls) != 0 {
		t.Fatalf("invalid catalog input reached resolver or count mismatch: %+v calls=%v", report.Counts, resolver.calls)
	}
}

func TestCmdAuditWorkloadCatalogWritesExactReport(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	workflow := cohortAuditPortableWorkflow()
	blobSHA := gitBlobSHA1(workflow)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "unexpected method", http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") == "" {
			http.Error(w, "missing auth", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/repos/GroepOnline/portable/commits/"+commitSHA {
			_ = json.NewEncoder(w).Encode(map[string]any{"commit": map[string]any{"tree": map[string]any{"sha": treeSHA}}})
			return
		}
		if r.URL.Path != "/repos/GroepOnline/portable/contents/.github/workflows/ci.yml" || r.URL.Query().Get("ref") != commitSHA {
			http.Error(w, "unexpected request", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type":     "file",
			"path":     ".github/workflows/ci.yml",
			"sha":      blobSHA,
			"size":     len(workflow),
			"encoding": "base64",
			"content":  base64.StdEncoding.EncodeToString(workflow),
		})
	}))
	defer server.Close()
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "github-token")
	if err := os.WriteFile(tokenPath, []byte("catalog-audit-test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(dir, "catalog.json")
	catalog := fmt.Sprintf(`{"catalog_version":"test/v1","workloads":[{"fit":"go-candidate","repo":"GroepOnline/portable","workflow_path":".github/workflows/ci.yml","job_id":"validate","source_commit_sha":%q,"source_tree_sha":%q}]}`+"\n", commitSHA, treeSHA)
	if err := os.WriteFile(catalogPath, []byte(catalog), 0o600); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(dir, "report.json")
	var stdout, stderr bytes.Buffer
	rc := cmdAuditWorkloadCatalog([]string{"--catalog", catalogPath, "--github-api-url", server.URL, "--github-token-file", tokenPath, "--output", outputPath}, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("audit command rc=%d stderr=%s", rc, stderr.String())
	}
	raw, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	var report workloadCatalogAuditReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if report.Counts.PortableCandidates != 1 || len(report.Workloads) != 1 || report.Workloads[0].WorkflowBlobSHA != blobSHA {
		t.Fatalf("unexpected command report: %+v", report)
	}
}

func TestAuditWorkloadCatalogInputErrors(t *testing.T) {
	dir := t.TempDir()
	validCatalog := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(validCatalog, []byte(`{"catalog_version":"test/v1","workloads":[{"fit":"go-candidate"}]}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	malformedCatalog := filepath.Join(dir, "malformed.json")
	if err := os.WriteFile(malformedCatalog, []byte(`{"catalog_version":`), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyCatalog := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(emptyCatalog, []byte(`{"catalog_version":"test/v1","workloads":[]}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver := &cohortAuditResolver{files: map[string]cohortAuditResolverFile{}, trees: map[string]string{}}
	for name, tc := range map[string]struct {
		path     string
		fit      string
		resolver commitTreeResolver
	}{
		"missing resolver":   {path: validCatalog, fit: "go-candidate"},
		"missing fit":        {path: validCatalog, resolver: resolver},
		"missing catalog":    {path: filepath.Join(dir, "missing.json"), fit: "go-candidate", resolver: resolver},
		"malformed catalog":  {path: malformedCatalog, fit: "go-candidate", resolver: resolver},
		"empty catalog rows": {path: emptyCatalog, fit: "go-candidate", resolver: resolver},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := auditWorkloadCatalog(context.Background(), tc.path, tc.fit, tc.resolver); err == nil {
				t.Fatal("invalid catalog audit input accepted")
			}
		})
	}
}

func TestWriteWorkloadCatalogAuditReportStdout(t *testing.T) {
	report := workloadCatalogAuditReport{SchemaVersion: workloadCatalogAuditSchemaVersion, Scope: "test", CatalogVersion: "test/v1"}
	var stdout bytes.Buffer
	if err := writeWorkloadCatalogAuditReport("", report, &stdout); err != nil {
		t.Fatalf("write stdout report: %v", err)
	}
	var decoded workloadCatalogAuditReport
	if err := json.Unmarshal(stdout.Bytes(), &decoded); err != nil || decoded.CatalogVersion != "test/v1" {
		t.Fatalf("stdout report invalid decoded=%+v err=%v", decoded, err)
	}
}

func TestCmdAuditWorkloadCatalogRejectsInvalidFlags(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(catalogPath, []byte(`{"catalog_version":"test/v1","workloads":[{"fit":"go-candidate"}]}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"unexpected argument": {"--catalog", catalogPath, "--github-api-url", "http://127.0.0.1", "--github-token-file", tokenPath, "extra"},
		"missing required":    {"--catalog", catalogPath},
		"invalid timeout":     {"--catalog", catalogPath, "--github-api-url", "http://127.0.0.1", "--github-token-file", tokenPath, "--http-timeout", "0s"},
		"missing token file":  {"--catalog", catalogPath, "--github-api-url", "http://127.0.0.1", "--github-token-file", filepath.Join(dir, "missing-token")},
		"invalid github url":  {"--catalog", catalogPath, "--github-api-url", "not-a-url", "--github-token-file", tokenPath},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if rc := cmdAuditWorkloadCatalog(args, &stdout, &stderr); rc == 0 {
				t.Fatalf("invalid command input accepted stdout=%s stderr=%s", stdout.String(), stderr.String())
			}
		})
	}
}

func TestAuditCatalogWorkloadRejectsUnverifiedExactEvidence(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	workflow := cohortAuditPortableWorkflow()
	workload := workloadCatalogInputRecord{
		Repo:            "GroepOnline/portable",
		WorkflowPath:    ".github/workflows/ci.yml",
		JobID:           "validate",
		SourceCommitSHA: commitSHA,
		SourceTreeSHA:   treeSHA,
	}
	for name, tc := range map[string]struct {
		treeSHA string
		blobSHA string
	}{
		"tree mismatch": {treeSHA: strings.Repeat("3", 40), blobSHA: gitBlobSHA1(workflow)},
		"blob mismatch": {treeSHA: treeSHA, blobSHA: strings.Repeat("4", 40)},
	} {
		t.Run(name, func(t *testing.T) {
			resolver := &cohortAuditResolver{
				files: map[string]cohortAuditResolverFile{
					cohortAuditResolverKey("GroepOnline", "portable", ".github/workflows/ci.yml", commitSHA): {content: workflow, blobSHA: tc.blobSHA},
				},
				trees: map[string]string{cohortAuditResolverTreeKey("GroepOnline", "portable", commitSHA): tc.treeSHA},
			}
			record := workloadCatalogAuditRecord{}
			auditCatalogWorkload(context.Background(), resolver, workload, &record)
			if record.Status != "resolution_unverified" {
				t.Fatalf("unverified exact evidence accepted: %+v", record)
			}
		})
	}
}

func TestAuditPortableWorkflowJobRejectsOversizedBlob(t *testing.T) {
	content := append(cohortAuditPortableWorkflow(), bytes.Repeat([]byte("# comment\n"), maxWorkflowBindingBlobBytes)...)
	if _, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, nil); err == nil || !strings.Contains(err.Error(), "bounded workflow size") {
		t.Fatalf("oversized workflow was not rejected like direct admission: %v", err)
	}
}

func TestWriteWorkloadCatalogAuditReportRestrictsExistingOutputMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	report := workloadCatalogAuditReport{SchemaVersion: workloadCatalogAuditSchemaVersion, Scope: "test", CatalogVersion: "test/v1"}
	if err := writeWorkloadCatalogAuditReport(path, report, &bytes.Buffer{}); err != nil {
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

func TestAuditPortableWorkflowJobReportsSecondaryCheckoutEvidence(t *testing.T) {
	secondarySHA := strings.Repeat("a", 39) + "7"
	secondaryTreeSHA := strings.Repeat("8", 40)
	content := []byte(fmt.Sprintf(`name: Design-system validation
on: pull_request
jobs:
  validate:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@%s
        with:
          persist-credentials: false
      - uses: actions/checkout@%s
        with:
          repository: GroepOnline/design-system
          ref: %s
          path: .design-system-validator
          persist-credentials: false
      - uses: actions/setup-python@%s
        with:
          python-version: "3.12"
      - run: python3 .design-system-validator/scripts/validate-consumer-contract.py .github/design-system.json
`, cohortAuditCheckoutSHA, cohortAuditCheckoutSHA, secondarySHA, cohortAuditSetupPythonSHA))
	audit, err := auditPortableWorkflowJobWithSecondaryResolver(content, "validate", nil, func(owner, repo, headSHA string) (int64, string, string, error) {
		if owner != "GroepOnline" || repo != "design-system" || headSHA != secondarySHA {
			t.Fatalf("unexpected secondary resolution %s/%s@%s", owner, repo, headSHA)
		}
		return 1322419725, "public", secondaryTreeSHA, nil
	})
	if err != nil {
		t.Fatalf("secondary checkout audit rejected: %v", err)
	}
	if len(audit.secondaryCheckouts) != 1 {
		t.Fatalf("secondary checkout evidence missing: %+v", audit)
	}
	checkout := audit.secondaryCheckouts[0]
	if checkout.Repository != "GroepOnline/design-system" || checkout.RepositoryID != 1322419725 || checkout.HeadSHA != secondarySHA || checkout.TreeSHA != secondaryTreeSHA || checkout.Path != ".design-system-validator" || checkout.FetchDepth != 1 {
		t.Fatalf("unexpected secondary checkout evidence: %+v", checkout)
	}
	rowJSON, err := json.Marshal(discoveryCohortAuditJob{Status: "portable_candidate", SecondaryCheckouts: audit.secondaryCheckouts})
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{`"repository":"GroepOnline/design-system"`, `"repository_id":1322419725`, `"path":".design-system-validator"`} {
		if !strings.Contains(string(rowJSON), part) {
			t.Fatalf("discovery audit row misses %s: %s", part, rowJSON)
		}
	}
}
