package release

import (
	"os"
	"path/filepath"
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

	legacyWF := []byte(`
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
`)
	if err := CheckReleaseWorkflowEligibility(legacyWF); err == nil {
		t.Fatal("legacy pre-hardening release.yml should be ineligible")
	}

	if err := CheckReleaseWorkflowEligibility(nil); err == nil {
		t.Fatal("empty workflow should be ineligible")
	}
}

func TestWriteAndParseTargetSourceReceipt(t *testing.T) {
	t.Parallel()
	outPath := filepath.Join(t.TempDir(), TargetSourceReceiptAssetName)
	want := TargetSourceReceipt{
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

	// Reject non-main workflow_ref.
	bad := want
	bad.WorkflowRef = "refs/heads/feature"
	if err := WriteTargetSourceReceipt(outPath, bad); err == nil {
		t.Fatal("expected error for non-main workflow_ref")
	}
}
