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
		admitted, subRC := isDigestAdmittedByReceipts(
			ctx, client, apiBaseURL, cfg.Repo, signerWorkflow, cfg.Token,
			digest, receipts, roots, intermediates, stderr,
		)
		if subRC == 2 {
			return nil, 2
		}
		if !admitted {
			stillMissing = append(stillMissing, digest)
		}
	}
	return stillMissing, 0
}

func isDigestAdmittedByReceipts(
	ctx context.Context,
	client *http.Client,
	apiBaseURL, repo, signerWorkflow, token, digest string,
	receipts []verifiedLegacyReceipt,
	roots, intermediates *x509.CertPool,
	stderr io.Writer,
) (bool, int) {
	for _, receipt := range receipts {
		if _, covered := receipt.subjects[digest]; !covered {
			continue
		}
		subRC := checkSingleDigestAttestation(
			ctx, client, apiBaseURL, repo, signerWorkflow, token,
			digest, receipt.workflowSHA, trustedDefaultBranchRef, roots, intermediates, stderr,
		)
		if subRC == 2 {
			return false, 2
		}
		if subRC == 0 {
			return true, 0
		}
	}
	return false, 0
}
