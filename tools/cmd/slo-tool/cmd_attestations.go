package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

func runCheckAttestations(args []string, stderr io.Writer) int {
	fs := newFlagSet("check-attestations", stderr)
	repo := fs.String("repo", "", "GitHub repository in owner/repo format")
	digests := fs.StringSlice("digest", nil, "Subject sha256:<hex> digest(s) to verify")
	tag := fs.String("tag", "", "Release tag (e.g. v0.1.0-m4) for full release and OCI attestation check")
	owner := fs.String("owner", "", "Lowercase GHCR repository owner (required with --tag)")
	version := fs.String("version", "", "OCI image version tag without v prefix (required with --tag)")
	sourceSHA := fs.String("source-sha", "", "Expected peeled 40-hex source commit SHA bound in SLSA provenance")
	requireOriginal := fs.Bool("require-original-invocation", false, "Require an original build run/attempt before reusing a digest")
	allowLegacyReceipt := fs.Bool("allow-legacy-receipt", false, "Allow signed default-branch target-source receipt fallback for ineligible legacy tags")
	legacyReceipts := fs.StringSlice("legacy-receipt", nil, "Path(s) to signed legacy target-source receipt JSON file(s)")
	apiURL := fs.String("api-url", "", "Optional GitHub API base URL override")
	ghcrBaseURL := fs.String("ghcr-base-url", "", "Optional GHCR base URL override")
	signerWorkflow := fs.String("signer-workflow", "", "Expected signer workflow in owner/repo/.github/workflows/<file> format (default: <repo>/.github/workflows/release.yml)")
	trustedRoot := fs.String("trusted-root", "", "Optional path to Sigstore trusted_root.json or PEM root bundle (default: gh attestation trusted-root)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *repo == "" {
		_, _ = fmt.Fprintln(stderr, "check-attestations: --repo is required")
		return 2
	}
	if len(*digests) == 0 && (*tag == "" || *owner == "" || *version == "") {
		_, _ = fmt.Fprintln(stderr, "check-attestations: specify --digest or all of --tag, --owner, and --version")
		return 2
	}
	token := os.Getenv("GH_TOKEN")
	if token == "" {
		token = os.Getenv("GITHUB_TOKEN")
	}
	cfg := release.AttestationConfig{
		RequireInvocation:  *requireOriginal,
		Repo:               *repo,
		Tag:                *tag,
		Owner:              *owner,
		ImageVersion:       *version,
		SourceSHA:          *sourceSHA,
		AllowLegacyReceipt: *allowLegacyReceipt,
		LegacyReceiptFiles: *legacyReceipts,
		Digests:            *digests,
		SignerWorkflow:     *signerWorkflow,
		TrustedRootFile:    *trustedRoot,
		Actor:              os.Getenv("GITHUB_ACTOR"),
		Token:              token,
		APIBaseURL:         *apiURL,
		GHCRBaseURL:        *ghcrBaseURL,
	}
	return release.CheckAttestations(context.Background(), cfg, stderr)
}

func runCheckReleaseWorkflowEligibility(args []string, stdin io.Reader, stderr io.Writer) int {
	fs := newFlagSet("check-release-workflow-eligibility", stderr)
	filePath := fs.String("file", "", "Optional workflow YAML file path (reads stdin when omitted)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	var (
		raw []byte
		err error
	)
	if *filePath != "" {
		raw, err = os.ReadFile(*filePath)
	} else {
		raw, err = io.ReadAll(stdin)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "check-release-workflow-eligibility: read workflow: %v\n", err)
		return 2
	}
	if err := release.CheckReleaseWorkflowEligibility(raw); err != nil {
		_, _ = fmt.Fprintf(stderr, "check-release-workflow-eligibility: %v\n", err)
		return 1
	}
	return 0
}

func runWriteTargetSourceReceipt(args []string, stderr io.Writer) int {
	fs := newFlagSet("write-target-source-receipt", stderr)
	output := fs.String("output", "", "Destination JSON file path")
	repo := fs.String("repo", "", "GitHub repository in owner/repo format")
	tag := fs.String("tag", "", "Immutable release tag")
	targetSHA := fs.String("target-sha", "", "Peeled immutable tag commit SHA")
	workflowRef := fs.String("workflow-ref", "", "Trusted workflow ref (refs/heads/main)")
	workflowSHA := fs.String("workflow-sha", "", "Trusted workflow commit SHA")
	runID := fs.String("run-id", "", "GitHub Actions workflow run ID")
	runAttempt := fs.String("run-attempt", "", "GitHub Actions workflow run attempt")
	subjectsRaw := fs.StringSlice("subject", nil, "Subject binding in name=sha256:<hex> or name=file:<path> format (repeatable)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if anyEmpty(*output, *repo, *tag, *targetSHA, *workflowRef, *workflowSHA, *runID, *runAttempt) || len(*subjectsRaw) == 0 {
		_, _ = fmt.Fprintln(stderr, "write-target-source-receipt: --output, --repo, --tag, --target-sha, --workflow-ref, --workflow-sha, --run-id, --run-attempt, and at least one --subject are required")
		return 2
	}
	subjects, err := parseReceiptSubjectFlags(*subjectsRaw)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "write-target-source-receipt: %v\n", err)
		return 2
	}
	receipt := release.TargetSourceReceipt{
		SchemaVersion:               release.TargetSourceReceiptSchemaVersion,
		Kind:                        release.TargetSourceReceiptKind,
		Repository:                  *repo,
		Tag:                         *tag,
		TargetSHA:                   strings.ToLower(strings.TrimSpace(*targetSHA)),
		WorkflowRef:                 *workflowRef,
		WorkflowSHA:                 strings.ToLower(strings.TrimSpace(*workflowSHA)),
		RunID:                       *runID,
		RunAttempt:                  *runAttempt,
		LegacyTagWorkflowIneligible: true,
		Subjects:                    subjects,
	}
	if err := release.WriteTargetSourceReceipt(*output, receipt); err != nil {
		_, _ = fmt.Fprintf(stderr, "write-target-source-receipt: %v\n", err)
		return 1
	}
	return 0
}

func anyEmpty(vals ...string) bool {
	return slices.Contains(vals, "")
}

func parseReceiptSubjectFlags(raw []string) ([]release.TargetSourceReceiptSubject, error) {
	subjects := make([]release.TargetSourceReceiptSubject, 0, len(raw))
	for _, spec := range raw {
		subj, err := parseReceiptSubjectFlag(spec)
		if err != nil {
			return nil, err
		}
		subjects = append(subjects, subj)
	}
	return subjects, nil
}

func parseReceiptSubjectFlag(spec string) (release.TargetSourceReceiptSubject, error) {
	name, val, ok := strings.Cut(spec, "=")
	if !ok || strings.TrimSpace(name) == "" || strings.TrimSpace(val) == "" {
		return release.TargetSourceReceiptSubject{}, fmt.Errorf("invalid --subject %q (expected name=sha256:<hex> or name=file:<path>)", spec)
	}
	var hexDigest string
	switch {
	case strings.HasPrefix(val, "file:"):
		path := strings.TrimPrefix(val, "file:")
		data, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return release.TargetSourceReceiptSubject{}, fmt.Errorf("read subject file %q: %w", path, err)
		}
		sum := sha256.Sum256(data)
		hexDigest = hex.EncodeToString(sum[:])
	case strings.HasPrefix(strings.ToLower(val), "sha256:"):
		hexDigest = strings.ToLower(strings.TrimPrefix(strings.ToLower(val), "sha256:"))
	default:
		return release.TargetSourceReceiptSubject{}, fmt.Errorf("invalid --subject digest %q", val)
	}
	return release.TargetSourceReceiptSubject{
		Name:   strings.TrimSpace(name),
		Digest: map[string]string{"sha256": hexDigest},
	}, nil
}

func runWriteM4StagingHandoff(args []string, stderr io.Writer) int {
	fs := newFlagSet("write-m4-staging-handoff", stderr)
	output := fs.String("output", "", "Destination JSON file path for the M4 staging handoff artifact")
	repo := fs.String("repo", "", "GitHub repository in owner/repo format")
	tag := fs.String("tag", "", "Immutable release tag (e.g. v0.20.0-m4)")
	version := fs.String("version", "", "Release SemVer without leading v")
	owner := fs.String("owner", "", "Lowercase GHCR repository owner")
	imageVersion := fs.String("image-version", "", "OCI image version tag without v prefix (defaults to version with + replaced by _)")
	sourceSHA := fs.String("source-sha", "", "Expected peeled 40-hex source commit SHA bound in SLSA provenance")
	ociImage := fs.String("oci-image", "", "Published OCI image name (e.g. ghcr.io/<owner>/chef-relay)")
	expectedOCIDigest := fs.String("expected-oci-digest", "", "Upstream publish-oci-image sha256:<hex> digest to compare against GHCR tags")
	provenanceMode := fs.String("provenance-mode", "immutable-tag-ref", "Provenance mode (immutable-tag-ref or legacy-default-branch-receipt)")
	handoffRunID := fs.String("handoff-run-id", "", "GitHub Actions run ID emitting this handoff artifact")
	handoffRunAttempt := fs.String("handoff-run-attempt", "", "GitHub Actions run attempt emitting this handoff artifact")
	signerWorkflow := fs.String("signer-workflow", "", "Expected signer workflow in owner/repo/.github/workflows/<file> format")
	allowLegacyReceipt := fs.Bool("allow-legacy-receipt", false, "Allow signed default-branch target-source receipt fallback for ineligible legacy tags")
	legacyReceipts := fs.StringSlice("legacy-receipt", nil, "Path(s) to signed legacy target-source receipt JSON file(s)")
	apiURL := fs.String("api-url", "", "Optional GitHub API base URL override")
	ghcrBaseURL := fs.String("ghcr-base-url", "", "Optional GHCR base URL override")
	trustedRoot := fs.String("trusted-root", "", "Optional path to Sigstore trusted_root.json or PEM root bundle")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	imgVer := strings.TrimSpace(*imageVersion)
	if imgVer == "" {
		imgVer = strings.ReplaceAll(*version, "+", "_")
	}
	token := os.Getenv("GH_TOKEN")
	if token == "" {
		token = os.Getenv("GITHUB_TOKEN")
	}
	cfg := release.M4StagingHandoffConfig{
		Attestation: release.AttestationConfig{
			Repo:               *repo,
			Tag:                *tag,
			Owner:              *owner,
			ImageVersion:       imgVer,
			SourceSHA:          *sourceSHA,
			AllowLegacyReceipt: *allowLegacyReceipt,
			LegacyReceiptFiles: *legacyReceipts,
			SignerWorkflow:     *signerWorkflow,
			TrustedRootFile:    *trustedRoot,
			Actor:              os.Getenv("GITHUB_ACTOR"),
			Token:              token,
			APIBaseURL:         *apiURL,
			GHCRBaseURL:        *ghcrBaseURL,
		},
		Version:           *version,
		OCIImage:          *ociImage,
		ExpectedOCIDigest: *expectedOCIDigest,
		ProvenanceMode:    *provenanceMode,
		HandoffRunID:      *handoffRunID,
		HandoffRunAttempt: *handoffRunAttempt,
		OutputPath:        *output,
	}
	return release.VerifyAndWriteM4StagingHandoff(context.Background(), cfg, stderr)
}
