package release

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/sigstore/sigstore-go/pkg/root"
	"go.yaml.in/yaml/v3"
)

const (
	// TargetSourceReceiptSchemaVersion is the current schema version for legacy default-branch target-source receipts.
	TargetSourceReceiptSchemaVersion = 1
	// TargetSourceReceiptKind identifies a legacy release target-source receipt document.
	TargetSourceReceiptKind = "slo.release.target-source-receipt"
	// TargetSourceReceiptAssetName is the GitHub Release asset name for a legacy archive target-source receipt.
	TargetSourceReceiptAssetName = "RELEASE_TARGET_SOURCE_RECEIPT.json"
	// OCITargetSourceReceiptAssetName is the GitHub Release asset name for a legacy OCI target-source receipt.
	OCITargetSourceReceiptAssetName = "OCI_TARGET_SOURCE_RECEIPT.json"
	trustedDefaultBranchRef         = "refs/heads/main"
)

// TargetSourceReceiptSubject binds a published artifact or OCI manifest digest inside a signed receipt.
type TargetSourceReceiptSubject struct {
	Name   string            `json:"name"`
	Digest map[string]string `json:"digest"`
}

// TargetSourceReceipt explicitly binds a legacy default-branch retry run to the peeled immutable tag commit SHA
// and the exact published subject digests without moving or overwriting immutable release artifacts.
type TargetSourceReceipt struct {
	SchemaVersion               int                          `json:"schema_version"`
	Kind                        string                       `json:"kind"`
	Repository                  string                       `json:"repository"`
	Tag                         string                       `json:"tag"`
	TargetSHA                   string                       `json:"target_sha"`
	WorkflowRef                 string                       `json:"workflow_ref"`
	WorkflowSHA                 string                       `json:"workflow_sha"`
	RunID                       string                       `json:"run_id"`
	RunAttempt                  string                       `json:"run_attempt"`
	LegacyTagWorkflowIneligible bool                         `json:"legacy_tag_workflow_ineligible"`
	Subjects                    []TargetSourceReceiptSubject `json:"subjects"`
}

type githubGitRefResponse struct {
	Object struct {
		Type string `json:"type"`
		SHA  string `json:"sha"`
	} `json:"object"`
}

type githubGitTagResponse struct {
	Object struct {
		Type string `json:"type"`
		SHA  string `json:"sha"`
	} `json:"object"`
}

// WriteTargetSourceReceipt validates and writes a canonical TargetSourceReceipt JSON file.
func WriteTargetSourceReceipt(outputPath string, receipt TargetSourceReceipt) error {
	if receipt.SchemaVersion == 0 {
		receipt.SchemaVersion = TargetSourceReceiptSchemaVersion
	}
	if receipt.Kind == "" {
		receipt.Kind = TargetSourceReceiptKind
	}
	if err := validateTargetSourceReceipt(receipt); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal target-source receipt: %w", err)
	}
	raw = append(raw, '\n')
	if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create receipt directory %q: %w", dir, err)
		}
	}
	if err := os.WriteFile(outputPath, raw, 0o600); err != nil {
		return fmt.Errorf("write target-source receipt %q: %w", outputPath, err)
	}
	return nil
}

// ParseTargetSourceReceipt parses and validates a TargetSourceReceipt JSON document.
func ParseTargetSourceReceipt(raw []byte) (TargetSourceReceipt, error) {
	var receipt TargetSourceReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return TargetSourceReceipt{}, fmt.Errorf("decode target-source receipt: %w", err)
	}
	if err := validateTargetSourceReceipt(receipt); err != nil {
		return TargetSourceReceipt{}, err
	}
	return receipt, nil
}

func validateTargetSourceReceipt(r TargetSourceReceipt) error {
	if r.SchemaVersion != TargetSourceReceiptSchemaVersion {
		return fmt.Errorf("unexpected target-source receipt schema_version %d (want %d)", r.SchemaVersion, TargetSourceReceiptSchemaVersion)
	}
	if r.Kind != TargetSourceReceiptKind {
		return fmt.Errorf("unexpected target-source receipt kind %q (want %q)", r.Kind, TargetSourceReceiptKind)
	}
	if !isValidRepoSlug(r.Repository) {
		return fmt.Errorf("invalid target-source receipt repository %q", r.Repository)
	}
	if strings.TrimSpace(r.Tag) == "" || !strings.HasPrefix(r.Tag, "v") {
		return fmt.Errorf("invalid target-source receipt tag %q", r.Tag)
	}
	if !isValidGitCommitSHA(r.TargetSHA) {
		return fmt.Errorf("invalid target-source receipt target_sha %q", r.TargetSHA)
	}
	if r.WorkflowRef != trustedDefaultBranchRef {
		return fmt.Errorf("target-source receipt workflow_ref %q must be %q", r.WorkflowRef, trustedDefaultBranchRef)
	}
	if !isValidGitCommitSHA(r.WorkflowSHA) {
		return fmt.Errorf("invalid target-source receipt workflow_sha %q", r.WorkflowSHA)
	}
	if strings.TrimSpace(r.RunID) == "" || strings.TrimSpace(r.RunAttempt) == "" {
		return errors.New("target-source receipt requires non-empty run_id and run_attempt")
	}
	if !r.LegacyTagWorkflowIneligible {
		return errors.New("target-source receipt must assert legacy_tag_workflow_ineligible=true")
	}
	return validateTargetSourceReceiptSubjects(r.Subjects)
}

func validateTargetSourceReceiptSubjects(subjects []TargetSourceReceiptSubject) error {
	if len(subjects) == 0 {
		return errors.New("target-source receipt must list at least one subject")
	}
	for i, subj := range subjects {
		if strings.TrimSpace(subj.Name) == "" {
			return fmt.Errorf("target-source receipt subject[%d] missing name", i)
		}
		if !isValidSHA256Digest("sha256:" + strings.ToLower(strings.TrimSpace(subj.Digest["sha256"]))) {
			return fmt.Errorf("target-source receipt subject[%d] (%s) has invalid sha256 digest", i, subj.Name)
		}
	}
	return nil
}

// CheckReleaseWorkflowEligibility verifies that a tagged commit's .github/workflows/release.yml
// enforces immutable tag-ref dispatch, source-SHA provenance verification, draft staging, and
// the downstream M4 staging handoff job before auto-tag dispatches it directly at the tag ref.
func CheckReleaseWorkflowEligibility(raw []byte) error {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return errors.New("release workflow is empty")
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("parse release workflow yaml: %w", err)
	}
	if err := validateReleaseWorkflowTriggers(doc); err != nil {
		return err
	}
	jobs, ok := doc["jobs"].(map[string]any)
	if !ok {
		return errors.New("release workflow missing jobs map")
	}
	for _, jobID := range []string{"validate-and-build", "publish-github-release", "publish-oci-image", "stage-m4-release"} {
		if _, exists := jobs[jobID]; !exists {
			return fmt.Errorf("release workflow missing required job %q", jobID)
		}
	}
	checks := []struct {
		jobID   string
		desc    string
		needles []string
	}{
		{
			jobID: "validate-and-build",
			desc:  "source-binding guard",
			needles: []string{
				`expected_tag_ref="refs/tags/${tag}"`,
				`wrong-ref dispatch denied`,
				`WORKFLOW_REF`,
				`WORKFLOW_SHA`,
			},
		},
		{
			jobID: "publish-github-release",
			desc:  "hardened verification contract",
			needles: []string{
				`--draft`,
				`gh attestation verify`,
				`--signer-workflow`,
				`--source-sha "$TARGET"`,
				`gh release edit "$TAG" --draft=false`,
			},
		},
		{
			jobID:   "publish-oci-image",
			desc:    "source-bound OCI verification",
			needles: []string{`--source-sha "$TARGET"`, `gh attestation verify`},
		},
	}
	for _, c := range checks {
		if err := requireJobStepNeedles(jobs[c.jobID], c.jobID, c.desc, c.needles); err != nil {
			return err
		}
	}
	stageJob, _ := jobs["stage-m4-release"].(map[string]any)
	if !jobNeedsAll(stageJob["needs"], "validate-and-build", "publish-github-release", "publish-oci-image") {
		return errors.New("stage-m4-release must wait for validate-and-build, publish-github-release, and publish-oci-image")
	}
	return nil
}

func validateReleaseWorkflowTriggers(doc map[string]any) error {
	if perms, ok := doc["permissions"].(map[string]any); !ok || len(perms) != 0 {
		return errors.New("release workflow must declare empty top-level permissions")
	}
	onMap, ok := doc["on"].(map[string]any)
	if !ok {
		return errors.New("release workflow missing 'on' trigger map")
	}
	dispatchMap, ok := onMap["workflow_dispatch"].(map[string]any)
	if !ok {
		return errors.New("release workflow missing workflow_dispatch trigger")
	}
	inputsMap, ok := dispatchMap["inputs"].(map[string]any)
	if !ok || inputsMap["tag"] == nil {
		return errors.New("release workflow missing workflow_dispatch.inputs.tag")
	}
	return nil
}

func requireJobStepNeedles(rawJob any, jobID, desc string, needles []string) error {
	run := concatJobStepRuns(rawJob)
	for _, needle := range needles {
		if !strings.Contains(run, needle) {
			return fmt.Errorf("%s missing %s %q", jobID, desc, needle)
		}
	}
	return nil
}

func concatJobStepRuns(rawJob any) string {
	job, _ := rawJob.(map[string]any)
	steps, _ := job["steps"].([]any)
	var b strings.Builder
	for _, rawStep := range steps {
		step, _ := rawStep.(map[string]any)
		if run, ok := step["run"].(string); ok {
			b.WriteString(run)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func jobNeedsAll(rawNeeds any, required ...string) bool {
	present := map[string]bool{}
	switch v := rawNeeds.(type) {
	case string:
		present[v] = true
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				present[s] = true
			}
		}
	}
	for _, req := range required {
		if !present[req] {
			return false
		}
	}
	return true
}

func peelGitTagCommitSHA(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, tag, token string,
	stderr io.Writer,
) (string, int) {
	refURL := fmt.Sprintf("%s/repos/%s/git/ref/tags/%s", apiBaseURL, repo, url.PathEscape(tag))
	status, body, err := githubAPIGet(ctx, client, refURL, token, "application/vnd.github+json")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "GitHub API transport error resolving tag %s: %v\n", tag, err)
		return "", 2
	}
	if status == http.StatusNotFound {
		_, _ = fmt.Fprintf(stderr, "Git tag %s not found in %s\n", tag, repo)
		return "", 1
	}
	if status != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "GitHub API HTTP %d error resolving tag %s\n", status, tag)
		return "", 2
	}
	var ref githubGitRefResponse
	if err := json.Unmarshal(body, &ref); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to decode git ref response for %s: %v\n", tag, err)
		return "", 2
	}
	sha := strings.ToLower(strings.TrimSpace(ref.Object.SHA))
	if ref.Object.Type == "tag" {
		tagURL := fmt.Sprintf("%s/repos/%s/git/tags/%s", apiBaseURL, repo, url.PathEscape(sha))
		tStatus, tBody, err := githubAPIGet(ctx, client, tagURL, token, "application/vnd.github+json")
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "GitHub API transport error peeling annotated tag %s: %v\n", tag, err)
			return "", 2
		}
		if tStatus != http.StatusOK {
			_, _ = fmt.Fprintf(stderr, "GitHub API HTTP %d error peeling annotated tag %s\n", tStatus, tag)
			return "", 2
		}
		var tagObj githubGitTagResponse
		if err := json.Unmarshal(tBody, &tagObj); err != nil {
			_, _ = fmt.Fprintf(stderr, "failed to decode annotated tag %s: %v\n", tag, err)
			return "", 2
		}
		sha = strings.ToLower(strings.TrimSpace(tagObj.Object.SHA))
	}
	if !isValidGitCommitSHA(sha) {
		_, _ = fmt.Fprintf(stderr, "peeled tag %s returned invalid commit SHA %q\n", tag, sha)
		return "", 2
	}
	return sha, 0
}

type verifiedLegacyReceipt struct {
	workflowSHA string
	subjects    map[string]struct{}
}

func collectRawLegacyReceipts(files []string, releaseReceiptBytes [][]byte, stderr io.Writer) ([][]byte, int) {
	var rawReceipts [][]byte
	for _, path := range files {
		trimmed := strings.TrimSpace(path)
		if trimmed == "" {
			continue
		}
		raw, err := os.ReadFile(trimmed) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "failed to read legacy receipt %q: %v\n", trimmed, err)
			return nil, 2
		}
		rawReceipts = append(rawReceipts, raw)
	}
	for _, raw := range releaseReceiptBytes {
		if len(raw) > 0 {
			rawReceipts = append(rawReceipts, raw)
		}
	}
	return rawReceipts, 0
}

func verifySingleLegacyReceipt(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow, expectedSourceSHA string,
	raw []byte,
	trustedMaterial root.TrustedMaterial,
	stderr io.Writer,
) (verifiedLegacyReceipt, bool, int) {
	receipt, err := ParseTargetSourceReceipt(raw)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "legacy target-source receipt rejected: %v\n", err)
		return verifiedLegacyReceipt{}, false, 0
	}
	if !strings.EqualFold(receipt.Repository, cfg.Repo) {
		_, _ = fmt.Fprintf(stderr, "legacy target-source receipt repository %q does not match %q\n", receipt.Repository, cfg.Repo)
		return verifiedLegacyReceipt{}, false, 0
	}
	if cfg.Tag != "" && receipt.Tag != cfg.Tag {
		_, _ = fmt.Fprintf(stderr, "legacy target-source receipt tag %q does not match %q\n", receipt.Tag, cfg.Tag)
		return verifiedLegacyReceipt{}, false, 0
	}
	if !strings.EqualFold(receipt.TargetSHA, expectedSourceSHA) {
		_, _ = fmt.Fprintf(stderr, "legacy target-source receipt target_sha %s does not match expected source SHA %s\n", receipt.TargetSHA, expectedSourceSHA)
		return verifiedLegacyReceipt{}, false, 0
	}
	sum := sha256.Sum256(raw)
	receiptDigest := "sha256:" + hex.EncodeToString(sum[:])
	rc := checkSingleDigestAttestation(
		ctx, client, apiBaseURL, cfg.Repo, signerWorkflow, cfg.Token,
		receiptDigest, receipt.WorkflowSHA, trustedDefaultBranchRef,
		trustedMaterial, stderr,
	)
	if rc == 2 {
		return verifiedLegacyReceipt{}, false, 2
	}
	if rc != 0 {
		_, _ = fmt.Fprintf(stderr, "legacy target-source receipt %s lacks valid trusted default-branch attestation\n", receiptDigest)
		return verifiedLegacyReceipt{}, false, 0
	}
	subjects := make(map[string]struct{}, len(receipt.Subjects))
	for _, s := range receipt.Subjects {
		subjects["sha256:"+strings.ToLower(strings.TrimSpace(s.Digest["sha256"]))] = struct{}{}
	}
	return verifiedLegacyReceipt{
		workflowSHA: strings.ToLower(strings.TrimSpace(receipt.WorkflowSHA)),
		subjects:    subjects,
	}, true, 0
}

func loadAndVerifyLegacyReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow string,
	expectedSourceSHA string,
	releaseReceiptBytes [][]byte,
	trustedMaterial root.TrustedMaterial,
	stderr io.Writer,
) ([]verifiedLegacyReceipt, int) {
	rawReceipts, rc := collectRawLegacyReceipts(cfg.LegacyReceiptFiles, releaseReceiptBytes, stderr)
	if rc != 0 || len(rawReceipts) == 0 {
		return nil, rc
	}
	verified := make([]verifiedLegacyReceipt, 0, len(rawReceipts))
	for _, raw := range rawReceipts {
		entry, ok, verifyRC := verifySingleLegacyReceipt(
			ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA, raw, trustedMaterial, stderr,
		)
		if verifyRC != 0 {
			return nil, verifyRC
		}
		if ok {
			verified = append(verified, entry)
		}
	}
	return verified, 0
}

func verifySLSAStatement(payloadBytes []byte, expectedRepo, expectedDigest, expectedSourceSHA string) error {
	var stmt inTotoStatement
	if err := json.Unmarshal(payloadBytes, &stmt); err != nil {
		return fmt.Errorf("decode in-toto statement: %w", err)
	}
	if stmt.Type != inTotoStatementV1Type {
		return fmt.Errorf("unexpected in-toto statement type %q", stmt.Type)
	}
	if stmt.PredicateType != slsaProvenanceV1Type {
		return fmt.Errorf("unexpected predicateType %q", stmt.PredicateType)
	}
	wantHex := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(expectedDigest)), "sha256:")
	subjectMatched := false
	for _, subj := range stmt.Subject {
		if strings.EqualFold(strings.TrimSpace(subj.Digest["sha256"]), wantHex) {
			subjectMatched = true
			break
		}
	}
	if !subjectMatched {
		return fmt.Errorf("in-toto statement subject does not match digest %s", expectedDigest)
	}
	if expectedSourceSHA != "" {
		if !matchesSLSASourceCommit(stmt.Predicate.BuildDefinition.ResolvedDependencies, expectedRepo, expectedSourceSHA) {
			return fmt.Errorf("in-toto SLSA resolvedDependencies gitCommit does not match expected source SHA %s", expectedSourceSHA)
		}
	}
	return nil
}

func matchesSLSASourceCommit(deps []slsaResourceDescriptor, expectedRepo, expectedSourceSHA string) bool {
	wantRepoPrefix := strings.ToLower("git+https://github.com/" + expectedRepo + "@")
	for _, dep := range deps {
		if !strings.EqualFold(strings.TrimSpace(dep.Digest["gitCommit"]), expectedSourceSHA) {
			continue
		}
		if uri := strings.ToLower(strings.TrimSpace(dep.URI)); uri != "" && !strings.HasPrefix(uri, wantRepoPrefix) {
			continue
		}
		return true
	}
	return false
}

func isValidGitCommitSHA(sha string) bool {
	if len(sha) != 40 {
		return false
	}
	for i := 0; i < len(sha); i++ {
		c := sha[i]
		isDigit := c >= '0' && c <= '9'
		isHex := c >= 'a' && c <= 'f'
		if !isDigit && !isHex {
			return false
		}
	}
	return true
}
