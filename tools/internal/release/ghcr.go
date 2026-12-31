package release

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultGHCRBaseURL = "https://ghcr.io"
	sloToolUserAgent   = "chefgroep-exec-slo-tool/0.1.0"
	ghcrHTTPTimeout    = 15 * time.Second
)

var ociAcceptHeader = strings.Join([]string{
	"application/vnd.oci.image.index.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json",
	"application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.v2+json",
}, ", ")

// GHCRConfig configures OCI tag presence verification against GHCR.
type GHCRConfig struct {
	Owner        string
	Service      string
	ImageVersion string
	Actor        string
	Token        string
	BaseURL      string
	Client       *http.Client
}

// CheckGHCRTags verifies that both <version> and v<version> OCI tags exist for
// <owner>/chef-relay on GHCR.
// Returns 0 if both tags exist, 1 if one or both return 404, or 2 on auth/transport/unexpected errors.
func CheckGHCRTags(ctx context.Context, cfg GHCRConfig, stderr io.Writer) int {
	_, rc := resolveGHCRTagDigests(ctx, cfg, false, stderr)
	return rc
}

// ResolveGHCRTagDigests verifies that both <version> and v<version> OCI tags exist
// for <owner>/chef-relay on GHCR and returns their deduplicated sha256 manifest digests.
// Returns (digests, 0) on success, (nil, 1) if one or both tags return 404, or (nil, 2)
// on auth, transport, unexpected HTTP status, or missing Docker-Content-Digest errors.
func ResolveGHCRTagDigests(ctx context.Context, cfg GHCRConfig, stderr io.Writer) ([]string, int) {
	return resolveGHCRTagDigests(ctx, cfg, true, stderr)
}

func resolveGHCRTagDigests(ctx context.Context, cfg GHCRConfig, requireDigest bool, stderr io.Writer) ([]string, int) {
	baseURL, client, repoPath := normalizeGHCRConfig(cfg)
	bearer, err := fetchGHCRToken(ctx, client, baseURL, repoPath, cfg.Actor, cfg.Token)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to obtain GHCR pull token for %s: %v\n", repoPath, err)
		return nil, 2
	}
	if bearer == "" {
		_, _ = fmt.Fprintf(stderr, "empty GHCR pull token for %s\n", repoPath)
		return nil, 2
	}

	var missing []string
	var resolvedTag string
	var resolvedDigest string
	for _, tag := range []string{cfg.ImageVersion, "v" + cfg.ImageVersion} {
		status, digest, err := headManifest(ctx, client, baseURL, repoPath, tag, bearer)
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
		if requireDigest {
			if rc := recordGHCRTagDigest(repoPath, tag, digest, &resolvedTag, &resolvedDigest, stderr); rc != 0 {
				return nil, rc
			}
		}
	}
	if len(missing) > 0 {
		_, _ = fmt.Fprintf(stderr, "missing required OCI tag(s): %s\n", strings.Join(missing, ", "))
		return nil, 1
	}
	if !requireDigest {
		return nil, 0
	}
	return []string{resolvedDigest}, 0
}

func normalizeGHCRConfig(cfg GHCRConfig) (string, *http.Client, string) {
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	if baseURL == "" {
		baseURL = defaultGHCRBaseURL
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: ghcrHTTPTimeout}
	}
	service := strings.TrimSpace(cfg.Service)
	if service == "" {
		service = "chef-relay"
	}
	return baseURL, client, cfg.Owner + "/" + service
}

func recordGHCRTagDigest(repoPath, tag, digest string, resolvedTag, resolvedDigest *string, stderr io.Writer) int {
	normalized := strings.ToLower(strings.TrimSpace(digest))
	if !isValidSHA256Digest(normalized) {
		_, _ = fmt.Fprintf(stderr, "GHCR missing or invalid Docker-Content-Digest for ghcr.io/%s:%s: %q\n", repoPath, tag, digest)
		return 2
	}
	if *resolvedDigest == "" {
		*resolvedTag = tag
		*resolvedDigest = normalized
		return 0
	}
	if normalized != *resolvedDigest {
		_, _ = fmt.Fprintf(stderr, "GHCR OCI tag aliases disagree: ghcr.io/%s:%s (%s) != ghcr.io/%s:%s (%s)\n", repoPath, *resolvedTag, *resolvedDigest, repoPath, tag, normalized)
		return 1
	}
	return 0
}

func fetchGHCRToken(ctx context.Context, client *http.Client, baseURL, repoPath, actor, tokenSecret string) (string, error) {
	tokenURL := fmt.Sprintf("%s/token?scope=repository:%s:pull&service=ghcr.io", baseURL, repoPath)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", sloToolUserAgent)
	if actor != "" && tokenSecret != "" {
		creds := base64.StdEncoding.EncodeToString([]byte(actor + ":" + tokenSecret))
		req.Header.Set("Authorization", "Basic "+creds)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	return payload.Token, nil
}

func headManifest(ctx context.Context, client *http.Client, baseURL, repoPath, tag, bearer string) (int, string, error) {
	manifestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", baseURL, repoPath, tag)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, manifestURL, nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("User-Agent", sloToolUserAgent)
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Accept", ociAcceptHeader)
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode, resp.Header.Get("Docker-Content-Digest"), nil
}
