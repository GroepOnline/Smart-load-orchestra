package release

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// M4StagingHandoffSchemaVersion is the current schema version for M4 staging handoff artifacts.
	M4StagingHandoffSchemaVersion = 2
	// M4StagingHandoffKind identifies an uploaded M4 staging handoff artifact (not an applied deployment).
	M4StagingHandoffKind = "slo.release.m4-staging-handoff"
	// M4StagingDeliveryStatusHandoffOnly documents that uploading the JSON is a handoff, not an applied staging deployment.
	M4StagingDeliveryStatusHandoffOnly = "handoff_only_not_applied"
)

// VerifiedBuildInvocation identifies the original GitHub Actions workflow run
// extracted from a cryptographically verified SLSA provenance attestation.
type VerifiedBuildInvocation struct {
	InvocationID string `json:"invocation_id"`
	RunID        string `json:"run_id"`
	RunAttempt   string `json:"run_attempt"`
	SourceSHA    string `json:"source_sha,omitempty"`
}

// HandoffInvocation records the workflow run and attempt that emitted this handoff artifact,
// kept explicitly separate from the original verified build invocation(s) (which may differ on retries).
type HandoffInvocation struct {
	RunID      string `json:"run_id"`
	RunAttempt string `json:"run_attempt"`
}

// M4VerifiedBuildInvocations groups the verified original build invocations for the OCI image
// and the GitHub Release archive assets.
type M4VerifiedBuildInvocations struct {
	OCIImage      VerifiedBuildInvocation   `json:"oci_image"`
	ReleaseAssets []VerifiedBuildInvocation `json:"release_assets"`
}

// M4StagingHandoff is the canonical JSON handoff artifact produced by stage-m4-release.
// Uploading this artifact is a handoff only and does not represent a received or applied staging deployment.
type M4StagingHandoff struct {
	SchemaVersion            int                        `json:"schema_version"`
	Kind                     string                     `json:"kind"`
	Stage                    string                     `json:"stage"`
	DeliveryStatus           string                     `json:"delivery_status"`
	ProductionAdmission      bool                       `json:"production_admission"`
	Repository               string                     `json:"repository"`
	Tag                      string                     `json:"tag"`
	Version                  string                     `json:"version"`
	TargetSHA                string                     `json:"target_sha"`
	OCIImage                 string                     `json:"oci_image"`
	OCIDigest                string                     `json:"oci_digest"`
	VerifiedOCIDigest        string                     `json:"verified_oci_digest"`
	ProvenanceMode           string                     `json:"provenance_mode"`
	HandoffInvocation        HandoffInvocation          `json:"handoff_invocation"`
	VerifiedBuildInvocations M4VerifiedBuildInvocations `json:"verified_build_invocations"`
}

// M4StagingHandoffConfig configures end-to-end M4 release verification and handoff emission.
type M4StagingHandoffConfig struct {
	Attestation       AttestationConfig
	Version           string
	OCIImage          string
	ExpectedOCIDigest string
	ProvenanceMode    string
	HandoffRunID      string
	HandoffRunAttempt string
	OutputPath        string
}

func verifySLSAStatementWithInvocation(
	payloadBytes []byte,
	expectedRepo, expectedDigest, expectedSourceSHA, certInvocationURI string,
	requireInvocationIdentity bool,
) (VerifiedBuildInvocation, error) {
	if err := verifySLSAStatement(payloadBytes, expectedRepo, expectedDigest, expectedSourceSHA); err != nil {
		return VerifiedBuildInvocation{}, err
	}
	var stmt inTotoStatement
	if err := json.Unmarshal(payloadBytes, &stmt); err != nil {
		return VerifiedBuildInvocation{}, fmt.Errorf("decode in-toto statement: %w", err)
	}
	stmtInvocationURI := strings.TrimSpace(stmt.Predicate.RunDetails.Metadata.InvocationID)
	if certInvocationURI != "" && stmtInvocationURI != "" && !strings.EqualFold(certInvocationURI, stmtInvocationURI) {
		return VerifiedBuildInvocation{}, fmt.Errorf(
			"SLSA invocationId %q does not match Fulcio run invocation URI %q",
			stmtInvocationURI, certInvocationURI,
		)
	}
	effectiveURI := stmtInvocationURI
	if effectiveURI == "" {
		effectiveURI = certInvocationURI
	}
	if effectiveURI == "" {
		if requireInvocationIdentity {
			return VerifiedBuildInvocation{}, errors.New("SLSA provenance attestation missing original build invocation identity")
		}
		return VerifiedBuildInvocation{}, nil
	}
	runID, runAttempt, err := parseGitHubRunInvocationURI(effectiveURI, expectedRepo)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	return VerifiedBuildInvocation{
		InvocationID: effectiveURI,
		RunID:        runID,
		RunAttempt:   runAttempt,
		SourceSHA:    expectedSourceSHA,
	}, nil
}

func parseGitHubRunInvocationURI(uri, expectedRepo string) (string, string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(uri), "/")
	prefix := "https://github.com/" + expectedRepo + "/actions/runs/"
	if len(trimmed) <= len(prefix) || !strings.EqualFold(trimmed[:len(prefix)], prefix) {
		return "", "", fmt.Errorf("build invocation URI %q does not belong to repository %q", uri, expectedRepo)
	}
	rest := trimmed[len(prefix):]
	runID, attemptPart, ok := strings.Cut(rest, "/attempts/")
	if !ok || !isAllDigits(runID) || !isAllDigits(attemptPart) {
		return "", "", fmt.Errorf("build invocation URI %q has invalid run_id/attempt format", uri)
	}
	return runID, attemptPart, nil
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// VerifyAndWriteM4StagingHandoff verifies the published GitHub Release assets and GHCR OCI tags
// for an M4 release, enforces exact agreement between the tag-resolved OCI digest and the upstream
// publish-oci-image digest, extracts the original verified build invocation identity from the SLSA
// attestations, and writes the canonical M4StagingHandoff JSON file.
// Returns 0 on success, 1 on verification/agreement/identity mismatch, or 2 on config/API/IO errors.
func VerifyAndWriteM4StagingHandoff(ctx context.Context, cfg M4StagingHandoffConfig, stderr io.Writer) int {
	expectedOCIDigest, expectedSourceSHA, rc := validateM4HandoffConfig(cfg, stderr)
	if rc != 0 {
		return rc
	}
	apiBaseURL := strings.TrimRight(cfg.Attestation.APIBaseURL, "/")
	if apiBaseURL == "" {
		apiBaseURL = defaultGitHubAPIBaseURL
	}
	client := cfg.Attestation.Client
	if client == nil {
		client = &http.Client{Timeout: attestationHTTPTimeout}
	}
	peeledSHA, rc := peelGitTagCommitSHA(ctx, client, apiBaseURL, cfg.Attestation.Repo, cfg.Attestation.Tag, cfg.Attestation.Token, stderr)
	if rc != 0 {
		return rc
	}
	if peeledSHA != expectedSourceSHA {
		_, _ = fmt.Fprintf(stderr, "tag %s peels to %s, which does not match expected source SHA %s\n", cfg.Attestation.Tag, peeledSHA, expectedSourceSHA)
		return 1
	}

	assetDigests, receiptBytes, rc := resolveReleaseAssetDigests(
		ctx, client, apiBaseURL, cfg.Attestation.Repo, cfg.Attestation.Tag,
		cfg.Attestation.Token, cfg.Attestation.AllowLegacyReceipt, stderr,
	)
	if rc != 0 {
		return rc
	}
	ociDigests, rc := ResolveGHCRTagDigests(ctx, GHCRConfig{
		Owner:        cfg.Attestation.Owner,
		ImageVersion: cfg.Attestation.ImageVersion,
		Actor:        cfg.Attestation.Actor,
		Token:        cfg.Attestation.Token,
		BaseURL:      cfg.Attestation.GHCRBaseURL,
		Client:       client,
	}, stderr)
	if rc != 0 {
		return rc
	}
	resolvedOCIDigest := ociDigests[0]
	if resolvedOCIDigest != expectedOCIDigest {
		_, _ = fmt.Fprintf(stderr, "OCI digest mismatch: tag-resolved %s != upstream publish-oci-image %s\n", resolvedOCIDigest, expectedOCIDigest)
		return 1
	}

	roots, intermediates, err := resolveTrustedRootPools(ctx, cfg.Attestation)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to load Sigstore trusted root: %v\n", err)
		return 2
	}
	signerWorkflow := strings.TrimSpace(cfg.Attestation.SignerWorkflow)
	if signerWorkflow == "" {
		signerWorkflow = fmt.Sprintf("%s/%s", cfg.Attestation.Repo, defaultReleaseWorkflowRel)
	}
	allDigests := dedupeStrings(append(append([]string(nil), assetDigests...), resolvedOCIDigest))
	invocations, rc := verifyDigestAttestationsWithInvocations(
		ctx, client, apiBaseURL, cfg.Attestation, signerWorkflow, expectedSourceSHA,
		allDigests, receiptBytes, true, roots, intermediates, stderr,
	)
	if rc != 0 {
		return rc
	}

	handoff := buildM4StagingHandoff(cfg, expectedSourceSHA, resolvedOCIDigest, assetDigests, invocations)
	if err := writeM4StagingHandoffFile(cfg.OutputPath, handoff); err != nil {
		_, _ = fmt.Fprintf(stderr, "write M4 staging handoff %q: %v\n", cfg.OutputPath, err)
		return 2
	}
	return 0
}

func validateM4HandoffConfig(cfg M4StagingHandoffConfig, stderr io.Writer) (string, string, int) {
	if !isValidRepoSlug(cfg.Attestation.Repo) {
		_, _ = fmt.Fprintf(stderr, "invalid GitHub repository slug: %q\n", cfg.Attestation.Repo)
		return "", "", 2
	}
	if cfg.Attestation.Tag == "" || cfg.Version == "" || cfg.Attestation.Owner == "" || cfg.Attestation.ImageVersion == "" ||
		cfg.OCIImage == "" || cfg.ProvenanceMode == "" || cfg.OutputPath == "" {
		_, _ = fmt.Fprintln(stderr, "write-m4-staging-handoff requires --repo, --tag, --version, --owner, --source-sha, --oci-image, --expected-oci-digest, --provenance-mode, --handoff-run-id, --handoff-run-attempt, and --output")
		return "", "", 2
	}
	if !isAllDigits(strings.TrimSpace(cfg.HandoffRunID)) || !isAllDigits(strings.TrimSpace(cfg.HandoffRunAttempt)) {
		_, _ = fmt.Fprintf(stderr, "invalid handoff run identity: run_id=%q run_attempt=%q\n", cfg.HandoffRunID, cfg.HandoffRunAttempt)
		return "", "", 2
	}
	expectedSourceSHA := strings.ToLower(strings.TrimSpace(cfg.Attestation.SourceSHA))
	if !isValidGitCommitSHA(expectedSourceSHA) {
		_, _ = fmt.Fprintf(stderr, "invalid expected source SHA: %q\n", cfg.Attestation.SourceSHA)
		return "", "", 2
	}
	expectedOCIDigest := strings.ToLower(strings.TrimSpace(cfg.ExpectedOCIDigest))
	if !isValidSHA256Digest(expectedOCIDigest) {
		_, _ = fmt.Fprintf(stderr, "invalid expected OCI digest: %q\n", cfg.ExpectedOCIDigest)
		return "", "", 2
	}
	return expectedOCIDigest, expectedSourceSHA, 0
}

func buildM4StagingHandoff(
	cfg M4StagingHandoffConfig,
	expectedSourceSHA, resolvedOCIDigest string,
	assetDigests []string,
	invocations map[string]VerifiedBuildInvocation,
) M4StagingHandoff {
	assetInvMap := make(map[string]VerifiedBuildInvocation, len(assetDigests))
	for _, d := range assetDigests {
		inv := invocations[d]
		assetInvMap[inv.InvocationID] = inv
	}
	assetInvs := make([]VerifiedBuildInvocation, 0, len(assetInvMap))
	for _, inv := range assetInvMap {
		assetInvs = append(assetInvs, inv)
	}
	slices.SortFunc(assetInvs, func(a, b VerifiedBuildInvocation) int {
		return cmp.Compare(a.InvocationID, b.InvocationID)
	})
	return M4StagingHandoff{
		SchemaVersion:       M4StagingHandoffSchemaVersion,
		Kind:                M4StagingHandoffKind,
		Stage:               "m4-staging",
		DeliveryStatus:      M4StagingDeliveryStatusHandoffOnly,
		ProductionAdmission: false,
		Repository:          cfg.Attestation.Repo,
		Tag:                 cfg.Attestation.Tag,
		Version:             cfg.Version,
		TargetSHA:           expectedSourceSHA,
		OCIImage:            cfg.OCIImage,
		OCIDigest:           resolvedOCIDigest,
		VerifiedOCIDigest:   resolvedOCIDigest,
		ProvenanceMode:      cfg.ProvenanceMode,
		HandoffInvocation: HandoffInvocation{
			RunID:      strings.TrimSpace(cfg.HandoffRunID),
			RunAttempt: strings.TrimSpace(cfg.HandoffRunAttempt),
		},
		VerifiedBuildInvocations: M4VerifiedBuildInvocations{
			OCIImage:      invocations[resolvedOCIDigest],
			ReleaseAssets: assetInvs,
		},
	}
}

func writeM4StagingHandoffFile(outputPath string, handoff M4StagingHandoff) error {
	raw, err := json.MarshalIndent(handoff, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal handoff JSON: %w", err)
	}
	raw = append(raw, '\n')
	if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create handoff directory %q: %w", dir, err)
		}
	}
	return os.WriteFile(outputPath, raw, 0o600)
}
