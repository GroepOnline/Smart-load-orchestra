package release

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/sigstore/sigstore-go/pkg/root"
)

func filterAdmittedByLegacyReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow, expectedSourceSHA string,
	missing []string,
	releaseReceiptBytes [][]byte,
	requireInvocationIdentity bool,
	invocations map[string]VerifiedBuildInvocation,
	trustedMaterial root.TrustedMaterial,
	stderr io.Writer,
) ([]string, int) {
	receipts, rc := loadAndVerifyLegacyReceipts(
		ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA,
		releaseReceiptBytes, trustedMaterial, stderr,
	)
	if rc == 2 {
		return nil, 2
	}
	var stillMissing []string
	for _, digest := range missing {
		inv, admitted, subRC := isDigestAdmittedByReceipts(
			ctx, client, apiBaseURL, cfg.Repo, signerWorkflow, cfg.Token,
			digest, receipts, requireInvocationIdentity, trustedMaterial, stderr,
		)
		if subRC == 2 {
			return nil, 2
		}
		if !admitted {
			stillMissing = append(stillMissing, digest)
			continue
		}
		if invocations != nil {
			invocations[digest] = inv
		}
	}
	return stillMissing, 0
}

func isDigestAdmittedByReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, signerWorkflow, token, digest string,
	receipts []verifiedLegacyReceipt,
	requireInvocationIdentity bool,
	trustedMaterial root.TrustedMaterial,
	stderr io.Writer,
) (VerifiedBuildInvocation, bool, int) {
	for _, receipt := range receipts {
		if _, covered := receipt.subjects[digest]; !covered {
			continue
		}
		inv, subRC := checkSingleDigestAttestationWithInvocation(
			ctx, client, apiBaseURL, repo, signerWorkflow, token,
			digest, receipt.workflowSHA, trustedDefaultBranchRef,
			requireInvocationIdentity, trustedMaterial, stderr,
		)
		if subRC == 2 {
			return VerifiedBuildInvocation{}, false, 2
		}
		if subRC == 0 {
			return inv, true, 0
		}
	}
	return VerifiedBuildInvocation{}, false, 0
}

func fetchPublishedRelease(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, tag, token string,
	logMissing bool,
	stderr io.Writer,
) (githubReleaseResponse, bool, int) {
	relURL := fmt.Sprintf("%s/repos/%s/releases/tags/%s", apiBaseURL, repo, url.PathEscape(tag))
	status, body, err := githubAPIGet(ctx, client, relURL, token, "application/vnd.github+json")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "GitHub API transport error fetching release %s: %v\n", tag, err)
		return githubReleaseResponse{}, false, 2
	}
	if status == http.StatusNotFound {
		if logMissing {
			_, _ = fmt.Fprintf(stderr, "GitHub Release %s not found or still a draft (HTTP 404)\n", tag)
		}
		return githubReleaseResponse{}, false, 0
	}
	if status != http.StatusOK {
		_, _ = fmt.Fprintf(stderr, "GitHub API HTTP %d error fetching release %s\n", status, tag)
		return githubReleaseResponse{}, false, 2
	}
	var rel githubReleaseResponse
	if err := json.Unmarshal(body, &rel); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to decode GitHub Release %s response: %v\n", tag, err)
		return githubReleaseResponse{}, false, 2
	}
	if rel.Draft {
		if logMissing {
			_, _ = fmt.Fprintf(stderr, "GitHub Release %s is still a draft\n", tag)
		}
		return githubReleaseResponse{}, false, 0
	}
	return rel, true, 0
}

func fetchReleaseLegacyReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, tag, token string,
	stderr io.Writer,
) ([][]byte, int) {
	rel, found, rc := fetchPublishedRelease(ctx, client, apiBaseURL, repo, tag, token, false, stderr)
	if rc != 0 || !found {
		return nil, rc
	}
	return downloadReleaseLegacyReceipts(ctx, client, rel.Assets, token, stderr)
}

func downloadReleaseLegacyReceipts(
	ctx context.Context,
	client *http.Client,
	assets []githubReleaseAsset,
	token string,
	stderr io.Writer,
) ([][]byte, int) {
	var receipts [][]byte
	for _, a := range assets {
		if (a.Name != TargetSourceReceiptAssetName && a.Name != OCITargetSourceReceiptAssetName) || a.URL == "" {
			continue
		}
		rStatus, rBody, err := githubAPIGet(ctx, client, a.URL, token, "application/octet-stream")
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "transport error downloading legacy receipt %s: %v\n", a.Name, err)
			return nil, 2
		}
		if rStatus != http.StatusOK {
			_, _ = fmt.Fprintf(stderr, "HTTP %d downloading legacy receipt %s\n", rStatus, a.Name)
			return nil, 2
		}
		receipts = append(receipts, rBody)
	}
	return receipts, 0
}
