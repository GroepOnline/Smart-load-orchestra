package release

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

const (
	inTotoStatementV1Type     = "https://in-toto.io/Statement/v1"
	inTotoPayloadType         = "application/vnd.in-toto+json"
	githubActionsOIDCIssuer   = "https://token.actions.githubusercontent.com"
	defaultReleaseWorkflowRel = ".github/workflows/release.yml"
)

var (
	oidFulcioIssuerV1            = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 1}
	oidFulcioWorkflowRepoV1      = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 5}
	oidFulcioIssuerV2            = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 8}
	oidFulcioBuildSignerURIV2    = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 9}
	oidFulcioBuildSignerDigestV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 10}
	oidFulcioSourceRepoURIV2     = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 12}
	oidFulcioSourceRepoDigestV2  = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 13}
	oidFulcioSourceRepoRefV2     = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 14}
	oidFulcioRunInvocationURIV2  = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 21}
)

type inTotoSubject struct {
	Name   string            `json:"name"`
	Digest map[string]string `json:"digest"`
}

type slsaResourceDescriptor struct {
	URI    string            `json:"uri"`
	Digest map[string]string `json:"digest"`
}

type slsaProvenancePredicate struct {
	BuildDefinition struct {
		ResolvedDependencies []slsaResourceDescriptor `json:"resolvedDependencies"`
	} `json:"buildDefinition"`
	RunDetails struct {
		Metadata struct {
			InvocationID string `json:"invocationId"`
		} `json:"metadata"`
	} `json:"runDetails"`
}

type inTotoStatement struct {
	Type          string                  `json:"_type"`
	PredicateType string                  `json:"predicateType"`
	Subject       []inTotoSubject         `json:"subject"`
	Predicate     slsaProvenancePredicate `json:"predicate"`
}

func verifyAttestationBundleWithInvocation(
	rawBundle json.RawMessage,
	expectedRepo string,
	expectedSignerWorkflow string,
	expectedDigest string,
	expectedSourceSHA string,
	expectedSourceRef string,
	requireInvocationIdentity bool,
	trustedMaterial root.TrustedMaterial,
) (VerifiedBuildInvocation, error) {
	if trustedMaterial == nil {
		return VerifiedBuildInvocation{}, errors.New("trusted material is required for cryptographic verification")
	}
	if len(rawBundle) == 0 {
		return VerifiedBuildInvocation{}, errors.New("attestation bundle is empty")
	}
	var b bundle.Bundle
	if err := b.UnmarshalJSON(rawBundle); err != nil {
		return VerifiedBuildInvocation{}, fmt.Errorf("parse Sigstore bundle: %w", err)
	}
	verContent, err := b.VerificationContent()
	if err != nil {
		return VerifiedBuildInvocation{}, fmt.Errorf("extract bundle verification content: %w", err)
	}
	leaf := verContent.Certificate()
	if leaf == nil {
		return VerifiedBuildInvocation{}, errors.New("bundle missing signing certificate")
	}
	verifierOpts, err := buildVerifierOptions(&b)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	verifier, err := verify.NewVerifier(trustedMaterial, verifierOpts...)
	if err != nil {
		return VerifiedBuildInvocation{}, fmt.Errorf("create Sigstore verifier: %w", err)
	}
	policy, err := buildVerificationPolicy(expectedDigest, expectedSignerWorkflow, expectedSourceRef)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	if _, err := verifier.Verify(&b, policy); err != nil {
		return VerifiedBuildInvocation{}, fmt.Errorf("sigstore offline verification failed: %w", err)
	}
	if err := verifyFulcioIdentity(leaf, expectedRepo, expectedSignerWorkflow, expectedSourceSHA, expectedSourceRef); err != nil {
		return VerifiedBuildInvocation{}, err
	}
	payloadBytes, err := extractVerifiedInTotoPayload(&b)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	certInvocationURI := strings.TrimSpace(findFulcioExtension(leaf.Extensions, oidFulcioRunInvocationURIV2))
	return verifySLSAStatementWithInvocation(
		payloadBytes, expectedRepo, expectedDigest, expectedSourceSHA,
		certInvocationURI, requireInvocationIdentity,
	)
}

func buildVerifierOptions(b *bundle.Bundle) ([]verify.VerifierOption, error) {
	tlogEntries, err := b.TlogEntries()
	if err != nil {
		return nil, fmt.Errorf("extract bundle transparency log entries: %w", err)
	}
	timestamps, err := b.Timestamps()
	if err != nil {
		return nil, fmt.Errorf("extract bundle RFC 3161 timestamps: %w", err)
	}
	if len(tlogEntries) == 0 && len(timestamps) == 0 {
		return nil, errors.New("bundle has neither transparency log entries nor RFC 3161 timestamps")
	}
	opts := []verify.VerifierOption{
		verify.WithObserverTimestamps(1),
		verify.WithoutStatementPredicate(),
	}
	if len(tlogEntries) > 0 {
		opts = append(opts, verify.WithTransparencyLog(1))
	}
	if len(timestamps) > 0 {
		opts = append(opts, verify.WithSignedTimestamps(1))
	}
	return opts, nil
}

func buildVerificationPolicy(expectedDigest, expectedSignerWorkflow, expectedSourceRef string) (verify.PolicyBuilder, error) {
	digestBytes, err := decodeSHA256DigestBytes(expectedDigest)
	if err != nil {
		return verify.PolicyBuilder{}, err
	}
	wantPrefix := "https://github.com/" + strings.TrimPrefix(expectedSignerWorkflow, "/") + "@"
	sanRegex := "(?i)^" + regexp.QuoteMeta(wantPrefix)
	if expectedSourceRef != "" {
		sanRegex = "(?i)^" + regexp.QuoteMeta(wantPrefix+expectedSourceRef) + "$"
	}
	certID, err := verify.NewShortCertificateIdentity(githubActionsOIDCIssuer, "", "", sanRegex)
	if err != nil {
		return verify.PolicyBuilder{}, fmt.Errorf("build certificate identity policy: %w", err)
	}
	return verify.NewPolicy(
		verify.WithArtifactDigest("sha256", digestBytes),
		verify.WithCertificateIdentity(certID),
	), nil
}

func decodeSHA256DigestBytes(digest string) ([]byte, error) {
	norm := strings.ToLower(strings.TrimSpace(digest))
	if !isValidSHA256Digest(norm) {
		return nil, fmt.Errorf("invalid expected sha256 digest %q", digest)
	}
	return hex.DecodeString(strings.TrimPrefix(norm, "sha256:"))
}

func extractVerifiedInTotoPayload(b *bundle.Bundle) ([]byte, error) {
	env, err := b.Envelope()
	if err != nil {
		return nil, fmt.Errorf("extract bundle DSSE envelope: %w", err)
	}
	if env == nil || env.Envelope == nil {
		return nil, errors.New("bundle missing DSSE envelope")
	}
	if env.PayloadType != inTotoPayloadType {
		return nil, fmt.Errorf("unexpected DSSE payloadType %q", env.PayloadType)
	}
	payloadBytes, err := env.DecodeB64Payload()
	if err != nil {
		return nil, fmt.Errorf("decode verified DSSE payload: %w", err)
	}
	return payloadBytes, nil
}

func verifyFulcioIdentity(leaf *x509.Certificate, expectedRepo, expectedSignerWorkflow, expectedSourceSHA, expectedSourceRef string) error {
	issuer := findFulcioExtension(leaf.Extensions, oidFulcioIssuerV2, oidFulcioIssuerV1)
	if issuer != githubActionsOIDCIssuer {
		return fmt.Errorf("unexpected OIDC issuer %q (want %q)", issuer, githubActionsOIDCIssuer)
	}
	if !matchesExpectedRepo(leaf, expectedRepo) {
		return fmt.Errorf("certificate repository identity does not match %q", expectedRepo)
	}
	if !matchesExpectedSignerWorkflow(leaf, expectedSignerWorkflow, expectedSourceRef) {
		return fmt.Errorf("certificate signer workflow does not match %q", expectedSignerWorkflow)
	}
	if expectedSourceSHA != "" {
		srcDigest := strings.TrimSpace(findFulcioExtension(leaf.Extensions, oidFulcioSourceRepoDigestV2))
		if srcDigest == "" {
			return fmt.Errorf("certificate missing required Fulcio V2 source repository digest extension (want %s)", expectedSourceSHA)
		}
		if !strings.EqualFold(srcDigest, expectedSourceSHA) {
			return fmt.Errorf("certificate source repository digest %q does not match expected %s", srcDigest, expectedSourceSHA)
		}
		signerDigest := strings.TrimSpace(findFulcioExtension(leaf.Extensions, oidFulcioBuildSignerDigestV2))
		if signerDigest == "" {
			return fmt.Errorf("certificate missing required Fulcio V2 build signer digest extension (want %s)", expectedSourceSHA)
		}
		if !strings.EqualFold(signerDigest, expectedSourceSHA) {
			return fmt.Errorf("certificate build signer digest %q does not match expected %s", signerDigest, expectedSourceSHA)
		}
	}
	if expectedSourceRef != "" {
		srcRef := strings.TrimSpace(findFulcioExtension(leaf.Extensions, oidFulcioSourceRepoRefV2))
		if srcRef == "" {
			return fmt.Errorf("certificate missing required Fulcio V2 source repository ref extension (want %q)", expectedSourceRef)
		}
		if !strings.EqualFold(srcRef, expectedSourceRef) {
			return fmt.Errorf("certificate source repository ref %q does not match expected %q", srcRef, expectedSourceRef)
		}
	}
	return nil
}

func matchesExpectedRepo(leaf *x509.Certificate, expectedRepo string) bool {
	wantURI := strings.ToLower("https://github.com/" + expectedRepo)
	if srcRepoURI := findFulcioExtension(leaf.Extensions, oidFulcioSourceRepoURIV2); srcRepoURI != "" {
		return strings.EqualFold(strings.TrimRight(srcRepoURI, "/"), wantURI)
	}
	if wfRepo := findFulcioExtension(leaf.Extensions, oidFulcioWorkflowRepoV1); wfRepo != "" {
		return strings.EqualFold(wfRepo, expectedRepo)
	}
	return false
}

func matchesExpectedSignerWorkflow(leaf *x509.Certificate, expectedSignerWorkflow, expectedSourceRef string) bool {
	wantPrefix := strings.ToLower("https://github.com/" + strings.TrimPrefix(expectedSignerWorkflow, "/") + "@")
	wantExact := ""
	if expectedSourceRef != "" {
		wantExact = wantPrefix + strings.ToLower(expectedSourceRef)
	}
	matchURI := func(uri string) bool {
		low := strings.ToLower(uri)
		if wantExact != "" {
			return low == wantExact
		}
		return strings.HasPrefix(low, wantPrefix)
	}
	if signerURI := findFulcioExtension(leaf.Extensions, oidFulcioBuildSignerURIV2); signerURI != "" && matchURI(signerURI) {
		return true
	}
	for _, u := range leaf.URIs {
		if matchURI(u.String()) {
			return true
		}
	}
	return false
}

func findFulcioExtension(exts []pkix.Extension, oids ...asn1.ObjectIdentifier) string {
	for _, oid := range oids {
		for _, ext := range exts {
			if ext.Id.Equal(oid) {
				return decodeFulcioExtensionString(ext.Value)
			}
		}
	}
	return ""
}

func decodeFulcioExtensionString(raw []byte) string {
	var s string
	if rest, err := asn1.Unmarshal(raw, &s); err == nil && len(rest) == 0 {
		return s
	}
	return string(raw)
}
