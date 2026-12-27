package release

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultGitHubAPIBaseURL = "https://api.github.com"
	slsaProvenanceV1Type    = "https://slsa.dev/provenance/v1"
	attestationHTTPTimeout  = 30 * time.Second
)

// AttestationConfig configures GitHub SLSA build provenance attestation checks.
type AttestationConfig struct {
	Repo                     string
	Tag                      string
	Owner                    string
	ImageVersion             string
	SourceSHA                string
	RequireInvocation        bool
	AllowLegacyReceipt       bool
	LegacyReceiptFiles       []string
	Digests                  []string
	SignerWorkflow           string
	TrustedRootFile          string
	TrustedRootPool          *x509.CertPool
	TrustedRootIntermediates *x509.CertPool
	Actor                    string
	Token                    string
	APIBaseURL               string
	GHCRBaseURL              string
	Client                   *http.Client
}

type githubReleaseAsset struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
	URL    string `json:"url"`
}

type githubReleaseResponse struct {
	TagName string               `json:"tag_name"`
	Draft   bool                 `json:"draft"`
	Assets  []githubReleaseAsset `json:"assets"`
}

type githubAttestationsResponse struct {
	Attestations []struct {
		Bundle sigstoreBundle `json:"bundle"`
	} `json:"attestations"`
}

// CheckAttestations verifies that cryptographically valid SLSA v1 provenance attestations exist
// on GitHub for either explicit subject digests (Digests) or a full release tag (Tag + Owner + ImageVersion).
// Returns 0 if all required attestations are verified, 1 if the release is draft/missing or any
// required attestation is missing or invalid, or 2 on auth/API/transport/configuration errors (fail closed).
func CheckAttestations(ctx context.Context, cfg AttestationConfig, stderr io.Writer) int {
	if !isValidRepoSlug(cfg.Repo) {
		_, _ = fmt.Fprintf(stderr, "invalid GitHub repository slug: %q\n", cfg.Repo)
		return 2
	}
	apiBaseURL := strings.TrimRight(cfg.APIBaseURL, "/")
	if apiBaseURL == "" {
		apiBaseURL = defaultGitHubAPIBaseURL
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: attestationHTTPTimeout}
	}

	expectedSourceSHA := strings.ToLower(strings.TrimSpace(cfg.SourceSHA))
	if expectedSourceSHA != "" && !isValidGitCommitSHA(expectedSourceSHA) {
		_, _ = fmt.Fprintf(stderr, "invalid expected source SHA: %q\n", cfg.SourceSHA)
		return 2
	}
	if cfg.Tag != "" && len(cfg.Digests) == 0 {
		peeledSHA, rc := peelGitTagCommitSHA(ctx, client, apiBaseURL, cfg.Repo, cfg.Tag, cfg.Token, stderr)
		if rc != 0 {
			return rc
		}
		if expectedSourceSHA != "" && peeledSHA != expectedSourceSHA {
			_, _ = fmt.Fprintf(stderr, "tag %s peels to %s, which does not match expected source SHA %s\n", cfg.Tag, peeledSHA, expectedSourceSHA)
			return 1
		}
		expectedSourceSHA = peeledSHA
	}

	digests, releaseReceiptBytes, rc := collectSubjectDigests(ctx, client, apiBaseURL, cfg, stderr)
	if rc != 0 {
		return rc
	}
	roots, intermediates, err := resolveTrustedRootPools(ctx, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to load Sigstore trusted root: %v\n", err)
		return 2
	}
	signerWorkflow := strings.TrimSpace(cfg.SignerWorkflow)
	if signerWorkflow == "" {
		signerWorkflow = fmt.Sprintf("%s/%s", cfg.Repo, defaultReleaseWorkflowRel)
	}
	return verifyDigestAttestations(
		ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA,
		digests, releaseReceiptBytes, roots, intermediates, stderr,
	)
}

func collectSubjectDigests(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	stderr io.Writer,
) ([]string, []byte, int) {
	if len(cfg.Digests) > 0 {
		digests, rc := normalizeDigests(cfg.Digests, stderr)
		return digests, nil, rc
	}
	if cfg.Tag == "" || cfg.Owner == "" || cfg.ImageVersion == "" {
		_, _ = fmt.Fprintln(stderr, "check-attestations requires either --digest or all of --tag, --owner, and --version")
		return nil, nil, 2
	}
	assetDigests, receiptBytes, rc := resolveReleaseAssetDigests(ctx, client, apiBaseURL, cfg.Repo, cfg.Tag, cfg.Token, cfg.AllowLegacyReceipt, stderr)
	if rc != 0 {
		return nil, nil, rc
	}
	ociDigests, rc := ResolveGHCRTagDigests(ctx, GHCRConfig{
		Owner:        cfg.Owner,
		ImageVersion: cfg.ImageVersion,
		Actor:        cfg.Actor,
		Token:        cfg.Token,
		BaseURL:      cfg.GHCRBaseURL,
		Client:       client,
	}, stderr)
	if rc != 0 {
		return nil, nil, rc
	}
	return dedupeStrings(append(assetDigests, ociDigests...)), receiptBytes, 0
}

func normalizeDigests(raw []string, stderr io.Writer) ([]string, int) {
	out := make([]string, 0, len(raw))
	for _, d := range raw {
		norm := strings.ToLower(strings.TrimSpace(d))
		if !isValidSHA256Digest(norm) {
			_, _ = fmt.Fprintf(stderr, "invalid sha256 digest: %q\n", d)
			return nil, 2
		}
		out = append(out, norm)
	}
	return dedupeStrings(out), 0
}

func resolveReleaseAssetDigests(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, tag, token string,
	fetchLegacyReceipt bool,
	stderr io.Writer,
) ([]string, []byte, int) {
	relURL := fmt.Sprintf("%s/repos/%s/releases/tags/%s", apiBaseURL, repo, url.PathEscape(tag))
	status, body, err := githubAPIGet(ctx, client, relURL, token, "application/vnd.github+json")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "GitHub API transport error fetching release %s: %v\n", tag, err)
		return nil, nil, 2
	}
	if status == http.StatusNotFound {
		_, _ = fmt.Fprintf(stderr, "GitHub Release %s not found or still a draft (HTTP 404)\n", tag)
		return nil, nil, 1
	}
	if status != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "GitHub API HTTP %d error fetching release %s\n", status, tag)
		return nil, nil, 2
	}
	var rel githubReleaseResponse
	if err := json.Unmarshal(body, &rel); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to decode GitHub Release %s response: %v\n", tag, err)
		return nil, nil, 2
	}
	if rel.Draft {
		_, _ = fmt.Fprintf(stderr, "GitHub Release %s is still a draft\n", tag)
		return nil, nil, 1
	}
	digests, rc := extractExpectedAssetDigests(ctx, client, rel.Assets, tag, token, stderr)
	if rc != 0 {
		return nil, nil, rc
	}
	var receiptBytes []byte
	if fetchLegacyReceipt {
		for _, a := range rel.Assets {
			if a.Name == TargetSourceReceiptAssetName && a.URL != "" {
				rStatus, rBody, err := githubAPIGet(ctx, client, a.URL, token, "application/octet-stream")
				if err != nil {
					_, _ = fmt.Fprintf(stderr, "transport error downloading legacy receipt %s: %v\n", a.Name, err)
					return nil, nil, 2
				}
				if rStatus != http.StatusOK {
					_, _ = fmt.Fprintf(stderr, "HTTP %d downloading legacy receipt %s\n", rStatus, a.Name)
					return nil, nil, 2
				}
				receiptBytes = rBody
				break
			}
		}
	}
	return digests, receiptBytes, 0
}

func extractExpectedAssetDigests(
	ctx context.Context,
	client *http.Client,
	assets []githubReleaseAsset,
	tag, token string,
	stderr io.Writer,
) ([]string, int) {
	byName := make(map[string]githubReleaseAsset, len(assets))
	for _, a := range assets {
		byName[a.Name] = a
	}
	version := strings.TrimPrefix(tag, "v")
	expected := []string{
		fmt.Sprintf("chef-orchestrator_%s_linux_amd64.tar.gz", version),
		fmt.Sprintf("chef-orchestrator_%s_linux_arm64.tar.gz", version),
		"SHA256SUMS",
	}
	digests := make([]string, 0, len(expected))
	for _, name := range expected {
		asset, ok := byName[name]
		if !ok {
			_, _ = fmt.Fprintf(stderr, "GitHub Release %s is missing expected asset %s\n", tag, name)
			return nil, 1
		}
		digest, rc := resolveSingleAssetDigest(ctx, client, asset, token, stderr)
		if rc != 0 {
			return nil, rc
		}
		digests = append(digests, digest)
	}
	return digests, 0
}

func resolveSingleAssetDigest(
	ctx context.Context,
	client *http.Client,
	asset githubReleaseAsset,
	token string,
	stderr io.Writer,
) (string, int) {
	norm := strings.ToLower(strings.TrimSpace(asset.Digest))
	if isValidSHA256Digest(norm) {
		return norm, 0
	}
	if asset.URL == "" {
		_, _ = fmt.Fprintf(stderr, "release asset %s has neither digest nor download URL\n", asset.Name)
		return "", 2
	}
	req, err := newGitHubRequest(ctx, asset.URL, token, "application/octet-stream")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to build request for asset %s: %v\n", asset.Name, err)
		return "", 2
	}
	resp, err := client.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "transport error downloading release asset %s: %v\n", asset.Name, err)
		return "", 2
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "HTTP %d downloading release asset %s\n", resp.StatusCode, asset.Name)
		return "", 2
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, resp.Body); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed reading release asset %s: %v\n", asset.Name, err)
		return "", 2
	}
	return "sha256:" + hex.EncodeToString(hasher.Sum(nil)), 0
}

func verifyDigestAttestations(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow, expectedSourceSHA string,
	digests []string,
	releaseReceiptBytes []byte,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) int {
	_, rc := verifyDigestAttestationsWithInvocations(
		ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA,
		digests, releaseReceiptBytes, cfg.RequireInvocation, roots, intermediates, stderr,
	)
	return rc
}

func verifyDigestAttestationsWithInvocations(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow, expectedSourceSHA string,
	digests []string,
	releaseReceiptBytes []byte,
	requireInvocationIdentity bool,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) (map[string]VerifiedBuildInvocation, int) {
	invocations := make(map[string]VerifiedBuildInvocation, len(digests))
	var missing []string
	for _, digest := range digests {
		inv, rc := checkSingleDigestAttestationWithInvocation(
			ctx, client, apiBaseURL, cfg.Repo, signerWorkflow, cfg.Token,
			digest, expectedSourceSHA, "", requireInvocationIdentity, roots, intermediates, stderr,
		)
		if rc == 2 {
			return nil, 2
		}
		if rc == 1 {
			missing = append(missing, digest)
			continue
		}
		invocations[digest] = inv
	}
	if len(missing) > 0 && expectedSourceSHA != "" && (cfg.AllowLegacyReceipt || len(cfg.LegacyReceiptFiles) > 0) {
		var rc int
		missing, rc = filterAdmittedByLegacyReceipts(
			ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA,
			missing, releaseReceiptBytes, requireInvocationIdentity, invocations, roots, intermediates, stderr,
		)
		if rc == 2 {
			return nil, 2
		}
	}
	if len(missing) > 0 {
		_, _ = fmt.Fprintf(stderr, "missing verified SLSA provenance attestation(s) for: %s\n", strings.Join(missing, ", "))
		return nil, 1
	}
	return invocations, 0
}

func checkSingleDigestAttestation(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, signerWorkflow, token, digest, expectedSourceSHA, expectedSourceRef string,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) int {
	_, rc := checkSingleDigestAttestationWithInvocation(
		ctx, client, apiBaseURL, repo, signerWorkflow, token,
		digest, expectedSourceSHA, expectedSourceRef, false, roots, intermediates, stderr,
	)
	return rc
}

func checkSingleDigestAttestationWithInvocation(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, signerWorkflow, token, digest, expectedSourceSHA, expectedSourceRef string,
	requireInvocationIdentity bool,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) (VerifiedBuildInvocation, int) {
	attURL := fmt.Sprintf(
		"%s/repos/%s/attestations/%s?per_page=100&predicate_type=%s",
		apiBaseURL,
		repo,
		url.PathEscape(digest),
		url.QueryEscape(slsaProvenanceV1Type),
	)
	status, body, err := githubAPIGet(ctx, client, attURL, token, "application/vnd.github+json")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "GitHub API transport error checking attestation for %s: %v\n", digest, err)
		return VerifiedBuildInvocation{}, 2
	}
	if status == http.StatusNotFound {
		return VerifiedBuildInvocation{}, 1
	}
	if status != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "GitHub API HTTP %d error checking attestation for %s\n", status, digest)
		return VerifiedBuildInvocation{}, 2
	}
	var payload githubAttestationsResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to decode attestation response for %s: %v\n", digest, err)
		return VerifiedBuildInvocation{}, 2
	}
	var lastErr error
	for _, att := range payload.Attestations {
		inv, err := verifyAttestationBundleWithInvocation(
			att.Bundle, repo, signerWorkflow, digest, expectedSourceSHA, expectedSourceRef,
			requireInvocationIdentity, roots, intermediates,
		)
		if err == nil {
			return inv, 0
		}
		lastErr = err
	}
	if lastErr != nil {
		_, _ = fmt.Fprintf(stderr, "attestation verification rejected for %s: %v\n", digest, lastErr)
	}
	return VerifiedBuildInvocation{}, 1
}

func githubAPIGet(
	ctx context.Context,
	client *http.Client,
	targetURL, token, accept string,
) (int, []byte, error) {
	req, err := newGitHubRequest(ctx, targetURL, token, accept)
	if err != nil {
		return 0, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func newGitHubRequest(ctx context.Context, targetURL, token, accept string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", sloToolUserAgent)
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}

func isValidRepoSlug(repo string) bool {
	owner, name, ok := strings.Cut(repo, "/")
	return ok && owner != "" && name != "" && !strings.Contains(name, "/")
}

func isValidSHA256Digest(digest string) bool {
	if !strings.HasPrefix(digest, "sha256:") {
		return false
	}
	hexPart := strings.TrimPrefix(digest, "sha256:")
	if len(hexPart) != 64 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		isDigit := c >= '0' && c <= '9'
		isHex := c >= 'a' && c <= 'f'
		if !isDigit && !isHex {
			return false
		}
	}
	return true
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
