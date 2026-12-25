package release

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"
)

const (
	defaultGitHubAPIURL           = "https://api.github.com"
	gitHubAPIVersion              = "2022-11-28"
	slsaProvenanceV1PredicateType = "https://slsa.dev/provenance/v1"
	inTotoPayloadType             = "application/vnd.in-toto+json"
	attestationHTTPTimeout        = 15 * time.Second
)

var sha256DigestRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// AttestationConfig configures SLSA build provenance attestation checks for
// GitHub Release assets and GHCR chef-relay OCI image digests.
type AttestationConfig struct {
	Repo         string
	Tag          string
	Version      string
	Owner        string
	ImageVersion string
	Digest       string
	Actor        string
	Token        string
	GitHubAPIURL string
	GHCRBaseURL  string
	Client       *http.Client
}

type attestationSubject struct {
	label  string
	digest string
}

type githubReleaseAsset struct {
	Name               string `json:"name"`
	Digest             string `json:"digest"`
	URL                string `json:"url"`
	BrowserDownloadURL string `json:"browser_download_url"`
}

type githubReleaseResponse struct {
	Assets []githubReleaseAsset `json:"assets"`
}

type githubAttestationsResponse struct {
	Attestations []struct {
		Bundle struct {
			DSSEEnvelope struct {
				PayloadType string `json:"payloadType"`
				Payload     string `json:"payload"`
				Signatures  []any  `json:"signatures"`
			} `json:"dsseEnvelope"`
		} `json:"bundle"`
	} `json:"attestations"`
}

type inTotoStatement struct {
	PredicateType string `json:"predicateType"`
	Subject       []struct {
		Name   string            `json:"name"`
		Digest map[string]string `json:"digest"`
	} `json:"subject"`
}

// CheckDigestAttestation verifies that a single sha256 digest has a valid SLSA v1
// provenance attestation in cfg.Repo.
// Returns 0 if verified, 1 if missing, or 2 on invalid input/auth/transport errors.
func CheckDigestAttestation(ctx context.Context, cfg AttestationConfig, stderr io.Writer) int {
	if !isValidRepoSlug(cfg.Repo) {
		_, _ = fmt.Fprintf(stderr, "invalid --repo %q (expected owner/repo)\n", cfg.Repo)
		return 2
	}
	digest := strings.ToLower(strings.TrimSpace(cfg.Digest))
	if !sha256DigestRe.MatchString(digest) {
		_, _ = fmt.Fprintf(stderr, "invalid --digest %q (expected sha256:<64-hex>)\n", cfg.Digest)
		return 2
	}
	client := attestationClient(cfg.Client)
	apiBase := githubAPIBaseURL(cfg.GitHubAPIURL)
	rc, err := verifySubjectSLSA(ctx, client, apiBase, cfg.Repo, cfg.Token, digest)
	if rc == 2 {
		_, _ = fmt.Fprintf(stderr, "SLSA attestation check failed for %s: %v\n", digest, err)
		return 2
	}
	if rc == 1 {
		_, _ = fmt.Fprintf(stderr, "missing valid SLSA provenance attestation for %s\n", digest)
		return 1
	}
	return 0
}

// CheckReleaseAttestations verifies SLSA v1 provenance attestations for the three
// GitHub Release assets (amd64 tarball, arm64 tarball, SHA256SUMS) and the GHCR
// chef-relay manifest digest(s) for cfg.Tag.
// Returns 0 if all attestations exist, 1 if any artifact/tag/attestation is missing,
// or 2 on invalid input/auth/transport/unexpected errors (fail closed).
func CheckReleaseAttestations(ctx context.Context, cfg AttestationConfig, stderr io.Writer) int {
	if !isValidRepoSlug(cfg.Repo) || strings.TrimSpace(cfg.Tag) == "" {
		_, _ = fmt.Fprintf(stderr, "invalid attestation check config: repo=%q tag=%q\n", cfg.Repo, cfg.Tag)
		return 2
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = strings.TrimPrefix(strings.TrimSpace(cfg.Tag), "v")
	}
	owner := strings.ToLower(strings.TrimSpace(cfg.Owner))
	if owner == "" {
		owner = strings.ToLower(strings.SplitN(cfg.Repo, "/", 2)[0])
	}
	imageVersion := strings.TrimSpace(cfg.ImageVersion)
	if imageVersion == "" {
		imageVersion = strings.ReplaceAll(version, "+", "_")
	}

	client := attestationClient(cfg.Client)
	apiBase := githubAPIBaseURL(cfg.GitHubAPIURL)
	ghcrBase := strings.TrimRight(cfg.GHCRBaseURL, "/")
	if ghcrBase == "" {
		ghcrBase = defaultGHCRBaseURL
	}

	assetSubjects, rc := resolveReleaseAssetSubjects(ctx, client, apiBase, cfg.Repo, cfg.Tag, version, cfg.Token, stderr)
	if rc != 0 {
		return rc
	}
	ociSubjects, rc := resolveGHCRSubjects(ctx, client, ghcrBase, owner, imageVersion, cfg.Actor, cfg.Token, stderr)
	if rc != 0 {
		return rc
	}

	subjects := append(assetSubjects, ociSubjects...)
	var missing []string
	for _, subj := range subjects {
		checkRC, err := verifySubjectSLSA(ctx, client, apiBase, cfg.Repo, cfg.Token, subj.digest)
		if checkRC == 2 {
			_, _ = fmt.Fprintf(stderr, "SLSA attestation check failed for %s (%s): %v\n", subj.label, subj.digest, err)
			return 2
		}
		if checkRC == 1 {
			missing = append(missing, fmt.Sprintf("%s (%s)", subj.label, subj.digest))
		}
	}
	if len(missing) > 0 {
		_, _ = fmt.Fprintf(stderr, "missing valid SLSA provenance attestation(s): %s\n", strings.Join(missing, ", "))
		return 1
	}
	return 0
}

func attestationClient(c *http.Client) *http.Client {
	if c != nil {
		return c
	}
	return &http.Client{Timeout: attestationHTTPTimeout}
}

func githubAPIBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return defaultGitHubAPIURL
	}
	return trimmed
}

func isValidRepoSlug(repo string) bool {
	parts := strings.Split(strings.TrimSpace(repo), "/")
	return len(parts) == 2 && parts[0] != "" && parts[1] != ""
}

func expectedReleaseAssetNames(version string) []string {
	return []string{
		fmt.Sprintf("chef-orchestrator_%s_linux_amd64.tar.gz", version),
		fmt.Sprintf("chef-orchestrator_%s_linux_arm64.tar.gz", version),
		"SHA256SUMS",
	}
}

func resolveReleaseAssetSubjects(
	ctx context.Context,
	client *http.Client,
	apiBase, repo, tag, version, token string,
	stderr io.Writer,
) ([]attestationSubject, int) {
	relURL := fmt.Sprintf("%s/repos/%s/releases/tags/%s", apiBase, repo, url.PathEscape(tag))
	req, err := newGitHubAPIRequest(ctx, http.MethodGet, relURL, token, "application/vnd.github+json")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "build GitHub release request: %v\n", err)
		return nil, 2
	}
	resp, err := client.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "GitHub release transport error for %s: %v\n", tag, err)
		return nil, 2
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = fmt.Fprintf(stderr, "GitHub release %s not found (HTTP 404)\n", tag)
		return nil, 1
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "GitHub release query for %s returned HTTP %d\n", tag, resp.StatusCode)
		return nil, 2
	}

	var rel githubReleaseResponse
	if err := json.NewDecoder(resp.Body).Decode(&rel); err != nil {
		_, _ = fmt.Fprintf(stderr, "decode GitHub release %s: %v\n", tag, err)
		return nil, 2
	}
	return extractReleaseAssetSubjects(ctx, client, rel.Assets, version, token, stderr)
}

func extractReleaseAssetSubjects(
	ctx context.Context,
	client *http.Client,
	assets []githubReleaseAsset,
	version, token string,
	stderr io.Writer,
) ([]attestationSubject, int) {
	byName := make(map[string]githubReleaseAsset, len(assets))
	for _, a := range assets {
		byName[a.Name] = a
	}
	required := expectedReleaseAssetNames(version)
	var missingAssets []string
	for _, name := range required {
		if _, ok := byName[name]; !ok {
			missingAssets = append(missingAssets, name)
		}
	}
	if len(missingAssets) > 0 {
		_, _ = fmt.Fprintf(stderr, "GitHub release missing expected asset(s): %s\n", strings.Join(missingAssets, ", "))
		return nil, 1
	}

	digests := make(map[string]string, len(required))
	needFallback := false
	for _, name := range required {
		d := strings.ToLower(strings.TrimSpace(byName[name].Digest))
		if sha256DigestRe.MatchString(d) {
			digests[name] = d
		} else {
			needFallback = true
		}
	}

	if needFallback {
		sumsDigests, rc := fetchDigestsFromSHA256SUMS(ctx, client, byName["SHA256SUMS"], token, stderr)
		if rc != 0 {
			return nil, rc
		}
		for _, name := range required {
			if digests[name] != "" {
				continue
			}
			d, ok := sumsDigests[name]
			if !ok {
				_, _ = fmt.Fprintf(stderr, "SHA256SUMS missing checksum entry for %s\n", name)
				return nil, 1
			}
			digests[name] = d
		}
	}

	subjects := make([]attestationSubject, 0, len(required))
	for _, name := range required {
		subjects = append(subjects, attestationSubject{label: name, digest: digests[name]})
	}
	return subjects, 0
}

func fetchDigestsFromSHA256SUMS(
	ctx context.Context,
	client *http.Client,
	sumsAsset githubReleaseAsset,
	token string,
	stderr io.Writer,
) (map[string]string, int) {
	downloadURL := sumsAsset.URL
	accept := "application/octet-stream"
	if downloadURL == "" {
		downloadURL = sumsAsset.BrowserDownloadURL
		accept = "*/*"
	}
	if downloadURL == "" {
		_, _ = fmt.Fprintln(stderr, "SHA256SUMS asset has no download URL and no API digest")
		return nil, 2
	}
	req, err := newGitHubAPIRequest(ctx, http.MethodGet, downloadURL, token, accept)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "build SHA256SUMS download request: %v\n", err)
		return nil, 2
	}
	resp, err := client.Do(req)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "download SHA256SUMS failed: %v\n", err)
		return nil, 2
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "download SHA256SUMS returned HTTP %d\n", resp.StatusCode)
		return nil, 2
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "read SHA256SUMS body: %v\n", err)
		return nil, 2
	}
	sum := sha256.Sum256(body)
	digests := map[string]string{
		"SHA256SUMS": "sha256:" + hex.EncodeToString(sum[:]),
	}
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		candidate := "sha256:" + strings.ToLower(fields[0])
		if !sha256DigestRe.MatchString(candidate) {
			continue
		}
		name := path.Base(strings.TrimPrefix(fields[1], "*"))
		digests[name] = candidate
	}
	return digests, 0
}

func resolveGHCRSubjects(
	ctx context.Context,
	client *http.Client,
	ghcrBase, owner, imageVersion, actor, token string,
	stderr io.Writer,
) ([]attestationSubject, int) {
	repoPath := owner + "/chef-relay"
	bearer, err := fetchGHCRToken(ctx, client, ghcrBase, repoPath, actor, token)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to obtain GHCR pull token for %s: %v\n", repoPath, err)
		return nil, 2
	}
	if bearer == "" {
		_, _ = fmt.Fprintf(stderr, "empty GHCR pull token for %s\n", repoPath)
		return nil, 2
	}

	var missing []string
	seen := make(map[string]bool, 2)
	var subjects []attestationSubject
	for _, tag := range []string{imageVersion, "v" + imageVersion} {
		status, digest, err := headManifest(ctx, client, ghcrBase, repoPath, tag, bearer)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "GHCR transport error checking ghcr.io/%s:%s: %v\n", repoPath, tag, err)
			return nil, 2
		}
		if status == http.StatusNotFound {
			missing = append(missing, fmt.Sprintf("ghcr.io/%s:%s (HTTP 404)", repoPath, tag))
			continue
		}
		if status != http.StatusOK {
			_, _ = fmt.Fprintf(stderr, "GHCR HTTP %d error checking ghcr.io/%s:%s\n", status, repoPath, tag)
			return nil, 2
		}
		digest = strings.ToLower(digest)
		if !sha256DigestRe.MatchString(digest) {
			_, _ = fmt.Fprintf(stderr, "GHCR ghcr.io/%s:%s missing valid Docker-Content-Digest header (%q)\n", repoPath, tag, digest)
			return nil, 2
		}
		if !seen[digest] {
			seen[digest] = true
			subjects = append(subjects, attestationSubject{
				label:  fmt.Sprintf("ghcr.io/%s:%s", repoPath, tag),
				digest: digest,
			})
		}
	}
	if len(missing) > 0 {
		_, _ = fmt.Fprintf(stderr, "missing required OCI tag(s): %s\n", strings.Join(missing, ", "))
		return nil, 1
	}
	return subjects, 0
}

func verifySubjectSLSA(
	ctx context.Context,
	client *http.Client,
	apiBase, repo, token, digest string,
) (int, error) {
	query := url.Values{}
	query.Set("predicate_type", slsaProvenanceV1PredicateType)
	query.Set("per_page", "100")
	endpoint := fmt.Sprintf("%s/repos/%s/attestations/%s?%s", apiBase, repo, url.PathEscape(digest), query.Encode())

	req, err := newGitHubAPIRequest(ctx, http.MethodGet, endpoint, token, "application/vnd.github+json")
	if err != nil {
		return 2, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 2, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return 1, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 2, fmt.Errorf("HTTP %d from GitHub attestations API", resp.StatusCode)
	}

	var payload githubAttestationsResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 2, fmt.Errorf("decode attestations response: %w", err)
	}

	wantHex := strings.TrimPrefix(strings.ToLower(digest), "sha256:")
	for _, att := range payload.Attestations {
		env := att.Bundle.DSSEEnvelope
		if env.PayloadType != inTotoPayloadType || env.Payload == "" {
			continue
		}
		if matchesSLSAStatement(env.Payload, wantHex) {
			return 0, nil
		}
	}
	return 1, nil
}

func matchesSLSAStatement(b64Payload, wantHex string) bool {
	raw, err := base64.StdEncoding.DecodeString(b64Payload)
	if err != nil {
		return false
	}
	var stmt inTotoStatement
	if err := json.Unmarshal(raw, &stmt); err != nil {
		return false
	}
	if stmt.PredicateType != slsaProvenanceV1PredicateType {
		return false
	}
	for _, subj := range stmt.Subject {
		if strings.EqualFold(subj.Digest["sha256"], wantHex) {
			return true
		}
	}
	return false
}

func newGitHubAPIRequest(ctx context.Context, method, rawURL, token, accept string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", sloToolUserAgent)
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", gitHubAPIVersion)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}
