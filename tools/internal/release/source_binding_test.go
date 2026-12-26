package release

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckReleaseWorkflowEligibility(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	currentReleaseWF, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatalf("read release.yml: %v", err)
	}
	if err := CheckReleaseWorkflowEligibility(currentReleaseWF); err != nil {
		t.Fatalf("current release.yml should be eligible, got error: %v", err)
	}

	cases := []struct {
		name string
		yaml string
	}{
		{name: "empty", yaml: ""},
		{name: "invalid_yaml", yaml: ":\n  - [\n"},
		{name: "non_empty_permissions", yaml: "permissions:\n  contents: write\n"},
		{name: "missing_on", yaml: "permissions: {}\n"},
		{name: "missing_workflow_dispatch", yaml: "permissions: {}\non:\n  push: {}\n"},
		{name: "missing_tag_input", yaml: "permissions: {}\non:\n  workflow_dispatch:\n    inputs: {}\n"},
		{name: "missing_jobs", yaml: "permissions: {}\non:\n  workflow_dispatch:\n    inputs:\n      tag:\n        required: true\n"},
		{
			name: "missing_required_job",
			yaml: "permissions: {}\non:\n  workflow_dispatch:\n    inputs:\n      tag:\n        required: true\njobs:\n  validate-and-build: {}\n",
		},
		{
			name: "legacy_missing_needles",
			yaml: `
name: Release artifacts
on:
  workflow_dispatch:
    inputs:
      tag:
        required: true
        type: string
permissions: {}
jobs:
  validate-and-build:
    steps:
      - run: echo "no ref check"
  publish-github-release:
    steps:
      - run: gh attestation verify foo --repo "$GITHUB_REPOSITORY"
  publish-oci-image:
    steps:
      - run: echo "no source-sha check"
  stage-m4-release:
    needs: validate-and-build
`,
		},
		{
			name: "incomplete_stage_needs",
			yaml: `
permissions: {}
on:
  workflow_dispatch:
    inputs:
      tag:
        required: true
jobs:
  validate-and-build:
    steps:
      - run: |
          expected_tag_ref="refs/tags/${tag}"
          echo "wrong-ref dispatch denied" "$WORKFLOW_REF" "$WORKFLOW_SHA"
  publish-github-release:
    steps:
      - run: |
          gh release create --draft
          gh attestation verify --signer-workflow foo --source-sha "$TARGET"
          gh release edit "$TAG" --draft=false
  publish-oci-image:
    steps:
      - run: gh attestation verify --source-sha "$TARGET"
  stage-m4-release:
    needs:
      - validate-and-build
      - publish-github-release
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := CheckReleaseWorkflowEligibility([]byte(tc.yaml)); err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
		})
	}
}

func TestJobNeedsAll(t *testing.T) {
	t.Parallel()
	if !jobNeedsAll("validate-and-build", "validate-and-build") {
		t.Fatal("expected single string need to match")
	}
	if jobNeedsAll("validate-and-build", "validate-and-build", "publish-oci-image") {
		t.Fatal("expected single string need to fail when multiple required")
	}
	if jobNeedsAll(42, "validate-and-build") {
		t.Fatal("expected unsupported type to fail")
	}
}

func validTestReceipt() TargetSourceReceipt {
	return TargetSourceReceipt{
		SchemaVersion:               TargetSourceReceiptSchemaVersion,
		Kind:                        TargetSourceReceiptKind,
		Repository:                  "GroepOnline/Smart-load-orchestra",
		Tag:                         "v0.19.3-m4",
		TargetSHA:                   "eaf5adc246c06bc209697830900bddefd67f8a72",
		WorkflowRef:                 trustedDefaultBranchRef,
		WorkflowSHA:                 "8b5b26ed311827d2a10b88cadfafe3b9816d0a0b",
		RunID:                       "51951720608",
		RunAttempt:                  "2",
		LegacyTagWorkflowIneligible: true,
		Subjects: []TargetSourceReceiptSubject{
			{
				Name:   "SHA256SUMS",
				Digest: map[string]string{"sha256": "3333333333333333333333333333333333333333333333333333333333333333"},
			},
		},
	}
}

func TestWriteAndParseTargetSourceReceipt(t *testing.T) {
	t.Parallel()
	outPath := filepath.Join(t.TempDir(), "nested", TargetSourceReceiptAssetName)
	want := validTestReceipt()
	want.SchemaVersion = 0
	want.Kind = ""
	if err := WriteTargetSourceReceipt(outPath, want); err != nil {
		t.Fatalf("WriteTargetSourceReceipt: %v", err)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read written receipt: %v", err)
	}
	got, err := ParseTargetSourceReceipt(raw)
	if err != nil {
		t.Fatalf("ParseTargetSourceReceipt: %v", err)
	}
	if got.TargetSHA != want.TargetSHA || got.WorkflowSHA != want.WorkflowSHA || got.Tag != want.Tag {
		t.Fatalf("parsed receipt mismatch: got=%+v want=%+v", got, want)
	}
	if _, err := ParseTargetSourceReceipt([]byte("{not-json")); err == nil {
		t.Fatal("expected error for invalid JSON")
	}

	// Write error when output path is an existing directory.
	if err := WriteTargetSourceReceipt(t.TempDir(), validTestReceipt()); err == nil {
		t.Fatal("expected write error when outputPath is a directory")
	}
}

func TestValidateTargetSourceReceiptErrors(t *testing.T) {
	t.Parallel()
	mutations := []struct {
		name   string
		mutate func(*TargetSourceReceipt)
	}{
		{name: "bad_schema", mutate: func(r *TargetSourceReceipt) { r.SchemaVersion = 99 }},
		{name: "bad_kind", mutate: func(r *TargetSourceReceipt) { r.Kind = "other.kind" }},
		{name: "bad_repo", mutate: func(r *TargetSourceReceipt) { r.Repository = "invalid-repo" }},
		{name: "bad_tag", mutate: func(r *TargetSourceReceipt) { r.Tag = "0.19.3" }},
		{name: "bad_target_sha_len", mutate: func(r *TargetSourceReceipt) { r.TargetSHA = "abc" }},
		{name: "bad_target_sha_hex", mutate: func(r *TargetSourceReceipt) { r.TargetSHA = strings.Repeat("z", 40) }},
		{name: "bad_workflow_ref", mutate: func(r *TargetSourceReceipt) { r.WorkflowRef = "refs/heads/feature" }},
		{name: "bad_workflow_sha", mutate: func(r *TargetSourceReceipt) { r.WorkflowSHA = "not-a-sha" }},
		{name: "empty_run_id", mutate: func(r *TargetSourceReceipt) { r.RunID = " " }},
		{name: "empty_run_attempt", mutate: func(r *TargetSourceReceipt) { r.RunAttempt = "" }},
		{name: "legacy_ineligible_false", mutate: func(r *TargetSourceReceipt) { r.LegacyTagWorkflowIneligible = false }},
		{name: "empty_subjects", mutate: func(r *TargetSourceReceipt) { r.Subjects = nil }},
		{name: "blank_subject_name", mutate: func(r *TargetSourceReceipt) { r.Subjects[0].Name = "  " }},
		{name: "bad_subject_digest", mutate: func(r *TargetSourceReceipt) { r.Subjects[0].Digest["sha256"] = "short" }},
	}

	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := validTestReceipt()
			tc.mutate(&r)
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if _, err := ParseTargetSourceReceipt(raw); err == nil {
				t.Fatalf("case %s: expected validation error", tc.name)
			}
		})
	}
}

func TestPeelGitTagCommitSHA(t *testing.T) {
	t.Parallel()
	const (
		commitSHA = "eaf5adc246c06bc209697830900bddefd67f8a72"
		tagObjSHA = "1111111111111111111111111111111111111111"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/org/repo/git/ref/tags/v-annotated":
			_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"` + tagObjSHA + `"}}`))
		case "/repos/org/repo/git/tags/" + tagObjSHA:
			_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + commitSHA + `"}}`))
		case "/repos/org/repo/git/ref/tags/v-notfound":
			w.WriteHeader(http.StatusNotFound)
		case "/repos/org/repo/git/ref/tags/v-servererr":
			w.WriteHeader(http.StatusInternalServerError)
		case "/repos/org/repo/git/ref/tags/v-badjson":
			_, _ = w.Write([]byte(`{invalid`))
		case "/repos/org/repo/git/ref/tags/v-badsha":
			_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"not-a-sha"}}`))
		case "/repos/org/repo/git/ref/tags/v-ann-500":
			_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"2222222222222222222222222222222222222222"}}`))
		case "/repos/org/repo/git/tags/2222222222222222222222222222222222222222":
			w.WriteHeader(http.StatusBadGateway)
		case "/repos/org/repo/git/ref/tags/v-ann-badjson":
			_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"3333333333333333333333333333333333333333"}}`))
		case "/repos/org/repo/git/tags/3333333333333333333333333333333333333333":
			_, _ = w.Write([]byte(`{invalid`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var stderr bytes.Buffer
	sha, rc := peelGitTagCommitSHA(context.Background(), srv.Client(), srv.URL, "org/repo", "v-annotated", "tok", &stderr)
	if rc != 0 || sha != commitSHA {
		t.Fatalf("annotated tag: got sha=%q rc=%d stderr=%s", sha, rc, stderr.String())
	}

	errCases := []struct {
		tag    string
		wantRC int
	}{
		{tag: "v-notfound", wantRC: 1},
		{tag: "v-servererr", wantRC: 2},
		{tag: "v-badjson", wantRC: 2},
		{tag: "v-badsha", wantRC: 2},
		{tag: "v-ann-500", wantRC: 2},
		{tag: "v-ann-badjson", wantRC: 2},
	}
	for _, tc := range errCases {
		stderr.Reset()
		_, gotRC := peelGitTagCommitSHA(context.Background(), srv.Client(), srv.URL, "org/repo", tc.tag, "tok", &stderr)
		if gotRC != tc.wantRC {
			t.Fatalf("tag %s: got rc=%d want %d (stderr=%s)", tc.tag, gotRC, tc.wantRC, stderr.String())
		}
	}

	// Transport error against unreachable server.
	stderr.Reset()
	if _, gotRC := peelGitTagCommitSHA(context.Background(), srv.Client(), "http://127.0.0.1:1", "org/repo", "v-any", "", &stderr); gotRC != 2 {
		t.Fatalf("transport error: got rc=%d want 2", gotRC)
	}
}

func TestLoadAndVerifyLegacyReceiptsBranches(t *testing.T) {
	t.Parallel()
	const targetSHA = "eaf5adc246c06bc209697830900bddefd67f8a72"

	// Empty receipts returns nil, 0.
	var stderr bytes.Buffer
	got, rc := loadAndVerifyLegacyReceipts(context.Background(), http.DefaultClient, "http://unused", AttestationConfig{
		Repo:               "GroepOnline/Smart-load-orchestra",
		Tag:                "v0.19.3-m4",
		LegacyReceiptFiles: []string{"   "},
	}, "wf", targetSHA, nil, nil, nil, &stderr)
	if rc != 0 || len(got) != 0 {
		t.Fatalf("empty receipts: got len=%d rc=%d", len(got), rc)
	}

	// Missing file returns rc=2.
	stderr.Reset()
	_, rc = loadAndVerifyLegacyReceipts(context.Background(), http.DefaultClient, "http://unused", AttestationConfig{
		Repo:               "GroepOnline/Smart-load-orchestra",
		Tag:                "v0.19.3-m4",
		LegacyReceiptFiles: []string{filepath.Join(t.TempDir(), "does-not-exist.json")},
	}, "wf", targetSHA, nil, nil, nil, &stderr)
	if rc != 2 {
		t.Fatalf("missing file: got rc=%d want 2", rc)
	}

	// Reject malformed, repo-mismatch, tag-mismatch, target-sha-mismatch, and unattested receipts.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/attestations/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	badRepo := validTestReceipt()
	badRepo.Repository = "OtherOrg/OtherRepo"
	badTag := validTestReceipt()
	badTag.Tag = "v0.19.4"
	badTarget := validTestReceipt()
	badTarget.TargetSHA = strings.Repeat("a", 40)
	unattested := validTestReceipt()

	tmpDir := t.TempDir()
	writeTemp := func(name string, data []byte) string {
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}
	marshalReceipt := func(r TargetSourceReceipt) []byte {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return b
	}

	files := []string{
		writeTemp("invalid.json", []byte("{bad")),
		writeTemp("bad-repo.json", marshalReceipt(badRepo)),
		writeTemp("bad-tag.json", marshalReceipt(badTag)),
		writeTemp("bad-target.json", marshalReceipt(badTarget)),
		writeTemp("unattested.json", marshalReceipt(unattested)),
	}

	stderr.Reset()
	got, rc = loadAndVerifyLegacyReceipts(context.Background(), srv.Client(), srv.URL, AttestationConfig{
		Repo:               "GroepOnline/Smart-load-orchestra",
		Tag:                "v0.19.3-m4",
		LegacyReceiptFiles: files,
	}, "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml", targetSHA, nil, nil, nil, &stderr)
	if rc != 0 || len(got) != 0 {
		t.Fatalf("rejected receipts: got len=%d rc=%d stderr=%s", len(got), rc, stderr.String())
	}

	// Transport error during attestation lookup returns rc=2.
	stderr.Reset()
	_, rc = loadAndVerifyLegacyReceipts(context.Background(), srv.Client(), "http://127.0.0.1:1", AttestationConfig{
		Repo: "GroepOnline/Smart-load-orchestra",
		Tag:  "v0.19.3-m4",
	}, "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml", targetSHA, marshalReceipt(unattested), nil, nil, &stderr)
	if rc != 2 {
		t.Fatalf("transport error on receipt attestation: got rc=%d want 2", rc)
	}
}

func TestVerifySLSAStatementBranches(t *testing.T) {
	t.Parallel()
	const (
		repo      = "GroepOnline/Smart-load-orchestra"
		digestHex = "3333333333333333333333333333333333333333333333333333333333333333"
		sourceSHA = "eaf5adc246c06bc209697830900bddefd67f8a72"
	)

	if err := verifySLSAStatement([]byte("{bad"), repo, "sha256:"+digestHex, sourceSHA); err == nil {
		t.Fatal("expected error for invalid JSON")
	}

	makeStmt := func(stmtType, predType, subjHex string, deps []slsaResourceDescriptor) []byte {
		var s inTotoStatement
		s.Type = stmtType
		s.PredicateType = predType
		s.Subject = []inTotoSubject{
			{Name: "artifact", Digest: map[string]string{"sha256": subjHex}},
		}
		s.Predicate.BuildDefinition.ResolvedDependencies = deps
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("marshal statement: %v", err)
		}
		return b
	}

	if err := verifySLSAStatement(makeStmt("wrong", slsaProvenanceV1Type, digestHex, nil), repo, "sha256:"+digestHex, ""); err == nil {
		t.Fatal("expected error for wrong statement type")
	}
	if err := verifySLSAStatement(makeStmt(inTotoStatementV1Type, "wrong", digestHex, nil), repo, "sha256:"+digestHex, ""); err == nil {
		t.Fatal("expected error for wrong predicate type")
	}
	if err := verifySLSAStatement(makeStmt(inTotoStatementV1Type, slsaProvenanceV1Type, strings.Repeat("4", 64), nil), repo, "sha256:"+digestHex, ""); err == nil {
		t.Fatal("expected error for subject digest mismatch")
	}

	// Wrong repo URI prefix in resolvedDependencies must fail.
	wrongURIDeps := []slsaResourceDescriptor{
		{URI: "git+https://github.com/other/repo@refs/tags/v1", Digest: map[string]string{"gitCommit": sourceSHA}},
	}
	if err := verifySLSAStatement(makeStmt(inTotoStatementV1Type, slsaProvenanceV1Type, digestHex, wrongURIDeps), repo, "sha256:"+digestHex, sourceSHA); err == nil {
		t.Fatal("expected error for mismatched repo URI in resolvedDependencies")
	}

	// Empty URI with matching gitCommit should pass.
	emptyURIDeps := []slsaResourceDescriptor{
		{URI: "", Digest: map[string]string{"gitCommit": sourceSHA}},
	}
	if err := verifySLSAStatement(makeStmt(inTotoStatementV1Type, slsaProvenanceV1Type, digestHex, emptyURIDeps), repo, "sha256:"+digestHex, sourceSHA); err != nil {
		t.Fatalf("expected matching commit with empty URI to succeed, got %v", err)
	}
}
