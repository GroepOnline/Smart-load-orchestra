package sigstoreverify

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
	"time"

	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

const inTotoPayloadType = "application/vnd.in-toto+json"

var (
	// OIDFulcioIssuerV1 is the Fulcio v1 OIDC issuer extension OID.
	OIDFulcioIssuerV1 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 1}
	// OIDFulcioWorkflowRepoV1 is the Fulcio v1 GitHub workflow repository OID.
	OIDFulcioWorkflowRepoV1 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 5}
	// OIDFulcioIssuerV2 is the Fulcio v2 OIDC issuer extension OID.
	OIDFulcioIssuerV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 8}
	// OIDFulcioBuildSignerURIV2 is the Fulcio v2 build signer URI OID.
	OIDFulcioBuildSignerURIV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 9}
	// OIDFulcioBuildSignerDigestV2 is the Fulcio v2 build signer digest OID.
	OIDFulcioBuildSignerDigestV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 10}
	// OIDFulcioSourceRepoURIV2 is the Fulcio v2 source repository URI OID.
	OIDFulcioSourceRepoURIV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 12}
	// OIDFulcioSourceRepoDigestV2 is the Fulcio v2 source repository digest OID.
	OIDFulcioSourceRepoDigestV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 13}
	// OIDFulcioSourceRepoRefV2 is the Fulcio v2 source repository ref OID.
	OIDFulcioSourceRepoRefV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 14}
	// OIDFulcioRunInvocationURIV2 is the Fulcio v2 run invocation URI OID.
	OIDFulcioRunInvocationURIV2 = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 1, 21}
)

// BundleOptions configures offline Sigstore bundle verification.
type BundleOptions struct {
	ExpectedDigest         string
	ExpectedIssuer         string
	ExpectedRepo           string
	ExpectedSignerWorkflow string
	ExpectedSourceSHA      string
	ExpectedSourceRef      string
	TrustedMaterial        root.TrustedMaterial
}

// VerifiedBundle carries the cryptographically verified outputs of an offline
// Sigstore bundle verification.
type VerifiedBundle struct {
	Leaf          *x509.Certificate
	Payload       []byte
	InvocationURI string
	VerifiedTime  time.Time
}

// IsValidSHA256Digest reports whether digest has the canonical lowercase
// "sha256:<64-hex>" form.
func IsValidSHA256Digest(digest string) bool {
	if !strings.HasPrefix(digest, "sha256:") || len(digest) != len("sha256:")+64 {
		return false
	}
	for _, c := range digest[len("sha256:"):] {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// VerifyOfflineBundle cryptographically verifies rawBundle offline using
// opts.TrustedMaterial, enforces Fulcio OIDC identity extensions, and returns
// the verified DSSE in-toto payload and observer timestamp.
func VerifyOfflineBundle(rawBundle json.RawMessage, opts BundleOptions) (VerifiedBundle, error) {
	if opts.TrustedMaterial == nil {
		return VerifiedBundle{}, errors.New("trusted material is required for cryptographic verification")
	}
	if len(rawBundle) == 0 {
		return VerifiedBundle{}, errors.New("attestation bundle is empty")
	}
	if strings.TrimSpace(opts.ExpectedIssuer) == "" {
		return VerifiedBundle{}, errors.New("expected OIDC issuer is required for cryptographic verification")
	}
	var b bundle.Bundle
	if err := b.UnmarshalJSON(rawBundle); err != nil {
		return VerifiedBundle{}, fmt.Errorf("parse Sigstore bundle: %w", err)
	}
	verContent, err := b.VerificationContent()
	if err != nil {
		return VerifiedBundle{}, fmt.Errorf("extract bundle verification content: %w", err)
	}
	leaf := verContent.Certificate()
	if leaf == nil {
		return VerifiedBundle{}, errors.New("bundle missing signing certificate")
	}
	verifierOpts, err := buildVerifierOptions(&b)
	if err != nil {
		return VerifiedBundle{}, err
	}
	verifier, err := verify.NewVerifier(opts.TrustedMaterial, verifierOpts...)
	if err != nil {
		return VerifiedBundle{}, fmt.Errorf("create Sigstore verifier: %w", err)
	}
	policy, err := buildVerificationPolicy(opts)
	if err != nil {
		return VerifiedBundle{}, err
	}
	res, err := verifier.Verify(&b, policy)
	if err != nil {
		return VerifiedBundle{}, fmt.Errorf("sigstore offline verification failed: %w", err)
	}
	if err := verifyFulcioIdentity(leaf, opts); err != nil {
		return VerifiedBundle{}, err
	}
	payloadBytes, err := extractVerifiedInTotoPayload(&b)
	if err != nil {
		return VerifiedBundle{}, err
	}
	return VerifiedBundle{
		Leaf:          leaf,
		Payload:       payloadBytes,
		InvocationURI: strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioRunInvocationURIV2)),
		VerifiedTime:  earliestVerifiedTimestamp(res),
	}, nil
}

func earliestVerifiedTimestamp(res *verify.VerificationResult) time.Time {
	if res == nil {
		return time.Time{}
	}
	var earliest time.Time
	for _, ts := range res.VerifiedTimestamps {
		if ts.Timestamp.IsZero() {
			continue
		}
		if earliest.IsZero() || ts.Timestamp.Before(earliest) {
			earliest = ts.Timestamp.UTC()
		}
	}
	return earliest
}

func buildVerifierOptions(b *bundle.Bundle) ([]verify.VerifierOption, error) {
	if b == nil || b.Bundle == nil {
		return nil, errors.New("bundle is empty")
	}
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

func buildVerificationPolicy(opts BundleOptions) (verify.PolicyBuilder, error) {
	digestBytes, err := decodeSHA256DigestBytes(opts.ExpectedDigest)
	if err != nil {
		return verify.PolicyBuilder{}, err
	}
	wantPrefix := "https://github.com/" + strings.TrimPrefix(opts.ExpectedSignerWorkflow, "/") + "@"
	sanRegex := "(?i)^" + regexp.QuoteMeta(wantPrefix)
	if opts.ExpectedSourceRef != "" {
		sanRegex = "(?i)^" + regexp.QuoteMeta(wantPrefix+opts.ExpectedSourceRef) + "$"
	}
	certID, err := verify.NewShortCertificateIdentity(opts.ExpectedIssuer, "", "", sanRegex)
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
	if !IsValidSHA256Digest(norm) {
		return nil, fmt.Errorf("invalid expected sha256 digest %q", digest)
	}
	return hex.DecodeString(strings.TrimPrefix(norm, "sha256:"))
}

func extractVerifiedInTotoPayload(b *bundle.Bundle) ([]byte, error) {
	if b == nil || b.Bundle == nil {
		return nil, errors.New("bundle is empty")
	}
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

func verifyFulcioIdentity(leaf *x509.Certificate, opts BundleOptions) error {
	issuer := FindFulcioExtension(leaf.Extensions, OIDFulcioIssuerV2, OIDFulcioIssuerV1)
	if issuer != opts.ExpectedIssuer {
		return fmt.Errorf("unexpected OIDC issuer %q (want %q)", issuer, opts.ExpectedIssuer)
	}
	if !matchesExpectedRepo(leaf, opts.ExpectedRepo) {
		return fmt.Errorf("certificate repository identity does not match %q", opts.ExpectedRepo)
	}
	if !matchesExpectedSignerWorkflow(leaf, opts.ExpectedSignerWorkflow, opts.ExpectedSourceRef) {
		return fmt.Errorf("certificate signer workflow does not match %q", opts.ExpectedSignerWorkflow)
	}
	if opts.ExpectedSourceSHA != "" {
		if err := verifyFulcioSourceSHA(leaf, opts.ExpectedSourceSHA); err != nil {
			return err
		}
	}
	if opts.ExpectedSourceRef != "" {
		srcRef := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoRefV2))
		if srcRef == "" {
			return fmt.Errorf("certificate missing required Fulcio V2 source repository ref extension (want %q)", opts.ExpectedSourceRef)
		}
		if !strings.EqualFold(srcRef, opts.ExpectedSourceRef) {
			return fmt.Errorf("certificate source repository ref %q does not match expected %q", srcRef, opts.ExpectedSourceRef)
		}
	}
	return nil
}

func verifyFulcioSourceSHA(leaf *x509.Certificate, expectedSourceSHA string) error {
	srcDigest := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoDigestV2))
	if srcDigest == "" {
		return fmt.Errorf("certificate missing required Fulcio V2 source repository digest extension (want %s)", expectedSourceSHA)
	}
	if !strings.EqualFold(srcDigest, expectedSourceSHA) {
		return fmt.Errorf("certificate source repository digest %q does not match expected %s", srcDigest, expectedSourceSHA)
	}
	signerDigest := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioBuildSignerDigestV2))
	if signerDigest == "" {
		return fmt.Errorf("certificate missing required Fulcio V2 build signer digest extension (want %s)", expectedSourceSHA)
	}
	if !strings.EqualFold(signerDigest, expectedSourceSHA) {
		return fmt.Errorf("certificate build signer digest %q does not match expected %s", signerDigest, expectedSourceSHA)
	}
	return nil
}

func matchesExpectedRepo(leaf *x509.Certificate, expectedRepo string) bool {
	wantURI := strings.ToLower("https://github.com/" + expectedRepo)
	if srcRepoURI := FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoURIV2); srcRepoURI != "" {
		return strings.EqualFold(strings.TrimRight(srcRepoURI, "/"), wantURI)
	}
	if wfRepo := FindFulcioExtension(leaf.Extensions, OIDFulcioWorkflowRepoV1); wfRepo != "" {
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
	if signerURI := FindFulcioExtension(leaf.Extensions, OIDFulcioBuildSignerURIV2); signerURI != "" {
		return matchURI(signerURI)
	}
	for _, u := range leaf.URIs {
		if matchURI(u.String()) {
			return true
		}
	}
	return false
}

// FindFulcioExtension returns the first decoded string value matching any of
// the supplied Fulcio X.509 extension OIDs.
func FindFulcioExtension(exts []pkix.Extension, oids ...asn1.ObjectIdentifier) string {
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
