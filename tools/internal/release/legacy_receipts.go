package release

import (
	"context"
	"crypto/x509"
	"io"
	"net/http"
)

func filterAdmittedByLegacyReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL string,
	cfg AttestationConfig,
	signerWorkflow, expectedSourceSHA string,
	missing []string,
	releaseReceiptBytes []byte,
	requireInvocationIdentity bool,
	invocations map[string]VerifiedBuildInvocation,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) ([]string, int) {
	receipts, rc := loadAndVerifyLegacyReceipts(
		ctx, client, apiBaseURL, cfg, signerWorkflow, expectedSourceSHA,
		releaseReceiptBytes, roots, intermediates, stderr,
	)
	if rc == 2 {
		return nil, 2
	}
	var stillMissing []string
	for _, digest := range missing {
		inv, admitted, subRC := isDigestAdmittedByReceipts(
			ctx, client, apiBaseURL, cfg.Repo, signerWorkflow, cfg.Token,
			digest, receipts, requireInvocationIdentity, roots, intermediates, stderr,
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
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) (VerifiedBuildInvocation, bool, int) {
	for _, receipt := range receipts {
		if _, covered := receipt.subjects[digest]; !covered {
			continue
		}
		inv, subRC := checkSingleDigestAttestationWithInvocation(
			ctx, client, apiBaseURL, repo, signerWorkflow, token,
			digest, receipt.workflowSHA, trustedDefaultBranchRef,
			requireInvocationIdentity, roots, intermediates, stderr,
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
