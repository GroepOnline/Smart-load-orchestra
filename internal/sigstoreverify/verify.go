package sigstoreverify

import (
	"crypto/x509"
	"encoding/asn1"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

const (
	inTotoPayloadType      = "application/vnd.in-toto+json"
	sha256DigestPrefix     = "sha256:"
	sha256DigestHexLen     = 64
	sha256DigestFullLen    = len(sha256DigestPrefix) + sha256DigestHexLen
	maxCertIdentityEntries = 256
)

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

	verifierOptsTlogOnly = []verify.VerifierOption{
		verify.WithObserverTimestamps(1),
		verify.WithoutStatementPredicate(),
		verify.WithTransparencyLog(1),
	}
	verifierOptsTSAOnly = []verify.VerifierOption{
		verify.WithObserverTimestamps(1),
		verify.WithoutStatementPredicate(),
		verify.WithSignedTimestamps(1),
	}
	verifierOptsTlogAndTSA = []verify.VerifierOption{
		verify.WithObserverTimestamps(1),
		verify.WithoutStatementPredicate(),
		verify.WithTransparencyLog(1),
		verify.WithSignedTimestamps(1),
	}

	certIdentityCacheMu sync.RWMutex
	certIdentityCache   = make(map[certIdentityKey]verify.CertificateIdentity, 16)
)

type certIdentityKey struct {
	issuer         string
	signerWorkflow string
	sourceRef      string
}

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
	if len(digest) != sha256DigestFullLen || !strings.HasPrefix(digest, sha256DigestPrefix) {
		return false
	}
	for i := len(sha256DigestPrefix); i < sha256DigestFullLen; i++ {
		c := digest[i]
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
	entity := &cachedSignedEntity{b: &b}
	verContent, err := entity.VerificationContent()
	if err != nil {
		return VerifiedBundle{}, fmt.Errorf("extract bundle verification content: %w", err)
	}
	leaf := verContent.Certificate()
	if leaf == nil {
		return VerifiedBundle{}, errors.New("bundle missing signing certificate")
	}
	verifier, err := resolveVerifier(entity, opts.TrustedMaterial)
	if err != nil {
		return VerifiedBundle{}, err
	}
	policy, err := buildVerificationPolicy(opts)
	if err != nil {
		return VerifiedBundle{}, err
	}
	res, err := verifier.Verify(entity, policy)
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

func resolveVerifier(entity *cachedSignedEntity, tm root.TrustedMaterial) (*verify.Verifier, error) {
	if indexed, ok := tm.(*indexedTrustedMaterial); ok {
		tlogEntries, err := entity.TlogEntries()
		if err != nil {
			return nil, fmt.Errorf("extract bundle transparency log entries: %w", err)
		}
		timestamps, err := entity.Timestamps()
		if err != nil {
			return nil, fmt.Errorf("extract bundle RFC 3161 timestamps: %w", err)
		}
		hasTlog := len(tlogEntries) > 0
		hasTSA := len(timestamps) > 0
		if !hasTlog && !hasTSA {
			return nil, errors.New("bundle has neither transparency log entries nor RFC 3161 timestamps")
		}
		return indexed.verifierFor(hasTlog, hasTSA)
	}
	verifierOpts, err := buildVerifierOptions(entity)
	if err != nil {
		return nil, err
	}
	verifier, err := verify.NewVerifier(tm, verifierOpts...)
	if err != nil {
		return nil, fmt.Errorf("create Sigstore verifier: %w", err)
	}
	return verifier, nil
}

func verifierOptionsForFlags(hasTlog, hasTSA bool) []verify.VerifierOption {
	switch {
	case hasTlog && hasTSA:
		return verifierOptsTlogAndTSA
	case hasTlog:
		return verifierOptsTlogOnly
	default:
		return verifierOptsTSAOnly
	}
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

func buildVerifierOptions(entity verify.SignedEntity) ([]verify.VerifierOption, error) {
	if entity == nil {
		return nil, errors.New("bundle is empty")
	}
	if b, ok := entity.(*bundle.Bundle); ok && (b == nil || b.Bundle == nil) {
		return nil, errors.New("bundle is empty")
	}
	tlogEntries, err := entity.TlogEntries()
	if err != nil {
		return nil, fmt.Errorf("extract bundle transparency log entries: %w", err)
	}
	timestamps, err := entity.Timestamps()
	if err != nil {
		return nil, fmt.Errorf("extract bundle RFC 3161 timestamps: %w", err)
	}
	hasTlog := len(tlogEntries) > 0
	hasTSA := len(timestamps) > 0
	if !hasTlog && !hasTSA {
		return nil, errors.New("bundle has neither transparency log entries nor RFC 3161 timestamps")
	}
	return verifierOptionsForFlags(hasTlog, hasTSA), nil
}

func buildVerificationPolicy(opts BundleOptions) (verify.PolicyBuilder, error) {
	digestBytes, err := decodeSHA256DigestBytes(opts.ExpectedDigest)
	if err != nil {
		return verify.PolicyBuilder{}, err
	}
	certID, err := cachedCertificateIdentity(opts.ExpectedIssuer, opts.ExpectedSignerWorkflow, opts.ExpectedSourceRef)
	if err != nil {
		return verify.PolicyBuilder{}, fmt.Errorf("build certificate identity policy: %w", err)
	}
	return verify.NewPolicy(
		verify.WithArtifactDigest("sha256", digestBytes),
		verify.WithCertificateIdentity(certID),
	), nil
}

func cachedCertificateIdentity(expectedIssuer, expectedSignerWorkflow, expectedSourceRef string) (verify.CertificateIdentity, error) {
	key := certIdentityKey{
		issuer:         expectedIssuer,
		signerWorkflow: expectedSignerWorkflow,
		sourceRef:      expectedSourceRef,
	}
	certIdentityCacheMu.RLock()
	if cached, ok := certIdentityCache[key]; ok {
		certIdentityCacheMu.RUnlock()
		return cached, nil
	}
	certIdentityCacheMu.RUnlock()

	wantPrefix := githubHTTPSPrefix + strings.TrimPrefix(expectedSignerWorkflow, "/") + "@"
	sanRegex := "(?i)^" + regexp.QuoteMeta(wantPrefix)
	if expectedSourceRef != "" {
		sanRegex = "(?i)^" + regexp.QuoteMeta(wantPrefix+expectedSourceRef) + "$"
	}
	certID, err := verify.NewShortCertificateIdentity(expectedIssuer, "", "", sanRegex)
	if err != nil {
		return verify.CertificateIdentity{}, err
	}

	certIdentityCacheMu.Lock()
	if len(certIdentityCache) >= maxCertIdentityEntries {
		clear(certIdentityCache)
	}
	certIdentityCache[key] = certID
	certIdentityCacheMu.Unlock()
	return certID, nil
}

func decodeSHA256DigestBytes(digest string) ([]byte, error) {
	trimmed := strings.TrimSpace(digest)
	if len(trimmed) != sha256DigestFullLen || !strings.EqualFold(trimmed[:len(sha256DigestPrefix)], sha256DigestPrefix) {
		return nil, fmt.Errorf("invalid expected sha256 digest %q", digest)
	}
	out := make([]byte, 32)
	hexPart := trimmed[len(sha256DigestPrefix):]
	for i := range 32 {
		hi, okHi := hexNibble(hexPart[i*2])
		lo, okLo := hexNibble(hexPart[i*2+1])
		if !okHi || !okLo {
			return nil, fmt.Errorf("invalid expected sha256 digest %q", digest)
		}
		out[i] = (hi << 4) | lo
	}
	return out, nil
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func extractVerifiedInTotoPayload(b *bundle.Bundle) ([]byte, error) {
	if b == nil || b.Bundle == nil {
		return nil, errors.New("bundle is empty")
	}
	dsseEnv := b.GetDsseEnvelope()
	if dsseEnv == nil || dsseEnv.GetPayload() == nil {
		return nil, errors.New("bundle missing DSSE envelope")
	}
	if dsseEnv.GetPayloadType() != inTotoPayloadType {
		return nil, fmt.Errorf("unexpected DSSE payloadType %q", dsseEnv.GetPayloadType())
	}
	return dsseEnv.GetPayload(), nil
}
