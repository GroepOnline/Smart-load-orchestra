package release

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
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

type sigstoreBundle struct {
	MediaType            string               `json:"mediaType"`
	VerificationMaterial verificationMaterial `json:"verificationMaterial"`
	DSSEEnvelope         dsseEnvelope         `json:"dsseEnvelope"`
}

type verificationMaterial struct {
	Certificate          *x509CertBytes `json:"certificate,omitempty"`
	X509CertificateChain *struct {
		Certificates []x509CertBytes `json:"certificates"`
	} `json:"x509CertificateChain,omitempty"`
	TlogEntries []struct {
		IntegratedTime json.RawMessage `json:"integratedTime"`
	} `json:"tlogEntries,omitempty"`
}

type x509CertBytes struct {
	RawBytes string `json:"rawBytes"`
}

type dsseEnvelope struct {
	PayloadType string `json:"payloadType"`
	Payload     string `json:"payload"`
	Signatures  []struct {
		KeyID string `json:"keyid,omitempty"`
		Sig   string `json:"sig"`
	} `json:"signatures"`
}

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

type trustedRootJSON struct {
	CertificateAuthorities []struct {
		CertChain struct {
			Certificates []x509CertBytes `json:"certificates"`
		} `json:"certChain"`
	} `json:"certificateAuthorities"`
}

func resolveTrustedRootPools(ctx context.Context, cfg AttestationConfig) (*x509.CertPool, *x509.CertPool, error) {
	if cfg.TrustedRootPool != nil {
		return cfg.TrustedRootPool, cfg.TrustedRootIntermediates, nil
	}
	if cfg.TrustedRootFile != "" {
		raw, err := os.ReadFile(cfg.TrustedRootFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read trusted root file %q: %w", cfg.TrustedRootFile, err)
		}
		return parseTrustedRootMaterial(raw)
	}
	return loadTrustedRootFromGH(ctx)
}

func loadTrustedRootFromGH(ctx context.Context) (*x509.CertPool, *x509.CertPool, error) {
	cmd := exec.CommandContext(ctx, "gh", "attestation", "trusted-root")
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, nil, fmt.Errorf("gh attestation trusted-root failed: %s", strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, nil, fmt.Errorf("gh attestation trusted-root failed: %w", err)
	}
	return parseTrustedRootMaterial(out)
}

func parseTrustedRootMaterial(raw []byte) (*x509.CertPool, *x509.CertPool, error) {
	if roots, intermediates, err := parseTrustedRootJSON(raw); err == nil {
		return roots, intermediates, nil
	}
	roots := x509.NewCertPool()
	rest := raw
	count := 0
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("parse PEM certificate: %w", err)
		}
		roots.AddCert(cert)
		count++
	}
	if count == 0 {
		return nil, nil, errors.New("trusted root material contains no valid Sigstore JSON or PEM certificates")
	}
	return roots, nil, nil
}

func parseTrustedRootJSON(raw []byte) (*x509.CertPool, *x509.CertPool, error) {
	var doc trustedRootJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, nil, err
	}
	if len(doc.CertificateAuthorities) == 0 {
		return nil, nil, errors.New("trusted root JSON has no certificateAuthorities")
	}
	roots := x509.NewCertPool()
	intermediates := x509.NewCertPool()
	rootCount := 0
	for _, ca := range doc.CertificateAuthorities {
		certs := ca.CertChain.Certificates
		if len(certs) == 0 {
			continue
		}
		for i, c := range certs {
			der, err := decodeBase64Flexible(c.RawBytes)
			if err != nil {
				continue
			}
			parsed, err := x509.ParseCertificate(der)
			if err != nil {
				continue
			}
			if i == len(certs)-1 {
				roots.AddCert(parsed)
				rootCount++
			} else {
				intermediates.AddCert(parsed)
			}
		}
	}
	if rootCount == 0 {
		return nil, nil, errors.New("trusted root JSON contained no parseable root certificates")
	}
	return roots, intermediates, nil
}

func verifyAttestationBundleWithInvocation(
	bundle sigstoreBundle,
	expectedRepo string,
	expectedSignerWorkflow string,
	expectedDigest string,
	expectedSourceSHA string,
	expectedSourceRef string,
	requireInvocationIdentity bool,
	roots *x509.CertPool,
	intermediates *x509.CertPool,
) (VerifiedBuildInvocation, error) {
	if roots == nil {
		return VerifiedBuildInvocation{}, errors.New("trusted root pool is required for cryptographic verification")
	}
	leaf, bundleIntermediates, err := extractBundleCertificates(bundle.VerificationMaterial)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	signingTime, err := extractBundleSigningTime(bundle.VerificationMaterial)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	if err := verifyCertificateChain(leaf, bundleIntermediates, roots, intermediates, signingTime); err != nil {
		return VerifiedBuildInvocation{}, err
	}
	if err := verifyFulcioIdentity(leaf, expectedRepo, expectedSignerWorkflow, expectedSourceSHA, expectedSourceRef); err != nil {
		return VerifiedBuildInvocation{}, err
	}
	payloadBytes, err := verifyDSSEEnvelopeSignature(bundle.DSSEEnvelope, leaf)
	if err != nil {
		return VerifiedBuildInvocation{}, err
	}
	certInvocationURI := strings.TrimSpace(findFulcioExtension(leaf.Extensions, oidFulcioRunInvocationURIV2))
	return verifySLSAStatementWithInvocation(
		payloadBytes, expectedRepo, expectedDigest, expectedSourceSHA,
		certInvocationURI, requireInvocationIdentity,
	)
}

func extractBundleCertificates(vm verificationMaterial) (*x509.Certificate, []*x509.Certificate, error) {
	var rawChain []string
	if vm.Certificate != nil && vm.Certificate.RawBytes != "" {
		rawChain = append(rawChain, vm.Certificate.RawBytes)
	}
	if vm.X509CertificateChain != nil {
		for _, c := range vm.X509CertificateChain.Certificates {
			if c.RawBytes != "" {
				rawChain = append(rawChain, c.RawBytes)
			}
		}
	}
	if len(rawChain) == 0 {
		return nil, nil, errors.New("bundle missing signing certificate")
	}
	var parsed []*x509.Certificate
	for i, raw := range rawChain {
		der, err := decodeBase64Flexible(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("decode certificate[%d]: %w", i, err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, nil, fmt.Errorf("parse certificate[%d]: %w", i, err)
		}
		parsed = append(parsed, cert)
	}
	return parsed[0], parsed[1:], nil
}

func extractBundleSigningTime(vm verificationMaterial) (time.Time, error) {
	for _, entry := range vm.TlogEntries {
		ts, ok := parseIntegratedTime(entry.IntegratedTime)
		if ok && ts > 0 {
			return time.Unix(ts, 0).UTC(), nil
		}
	}
	return time.Time{}, errors.New("bundle missing valid transparency log timestamp")
}

func parseIntegratedTime(raw json.RawMessage) (int64, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, false
	}
	trimmed = strings.Trim(trimmed, `"`)
	val, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, false
	}
	return val, true
}

func verifyCertificateChain(
	leaf *x509.Certificate,
	bundleIntermediates []*x509.Certificate,
	roots *x509.CertPool,
	rootIntermediates *x509.CertPool,
	signingTime time.Time,
) error {
	if signingTime.Before(leaf.NotBefore) || signingTime.After(leaf.NotAfter) {
		return fmt.Errorf("signing timestamp %s outside certificate validity [%s, %s]",
			signingTime.Format(time.RFC3339), leaf.NotBefore.Format(time.RFC3339), leaf.NotAfter.Format(time.RFC3339))
	}
	interPool := rootIntermediates
	if len(bundleIntermediates) > 0 {
		if interPool != nil {
			interPool = interPool.Clone()
		} else {
			interPool = x509.NewCertPool()
		}
		for _, c := range bundleIntermediates {
			interPool.AddCert(c)
		}
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: interPool,
		CurrentTime:   signingTime,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
	})
	if err != nil {
		return fmt.Errorf("certificate chain verification failed: %w", err)
	}
	return nil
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
		if srcDigest := findFulcioExtension(leaf.Extensions, oidFulcioSourceRepoDigestV2); srcDigest != "" && !strings.EqualFold(srcDigest, expectedSourceSHA) {
			return fmt.Errorf("certificate source repository digest %q does not match expected %s", srcDigest, expectedSourceSHA)
		}
		if signerDigest := findFulcioExtension(leaf.Extensions, oidFulcioBuildSignerDigestV2); signerDigest != "" && !strings.EqualFold(signerDigest, expectedSourceSHA) {
			return fmt.Errorf("certificate build signer digest %q does not match expected %s", signerDigest, expectedSourceSHA)
		}
	}
	if expectedSourceRef != "" {
		if srcRef := findFulcioExtension(leaf.Extensions, oidFulcioSourceRepoRefV2); srcRef != "" && !strings.EqualFold(srcRef, expectedSourceRef) {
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

func verifyDSSEEnvelopeSignature(env dsseEnvelope, leaf *x509.Certificate) ([]byte, error) {
	if env.PayloadType != inTotoPayloadType {
		return nil, fmt.Errorf("unexpected DSSE payloadType %q", env.PayloadType)
	}
	if env.Payload == "" {
		return nil, errors.New("DSSE envelope payload is empty")
	}
	payloadBytes, err := decodeBase64Flexible(env.Payload)
	if err != nil {
		return nil, fmt.Errorf("decode DSSE payload: %w", err)
	}
	if len(env.Signatures) == 0 {
		return nil, errors.New("DSSE envelope has no signatures")
	}
	pae := dssePAE(env.PayloadType, payloadBytes)
	for _, sigEntry := range env.Signatures {
		sigBytes, err := decodeBase64Flexible(sigEntry.Sig)
		if err != nil || len(sigBytes) == 0 {
			continue
		}
		if verifyPublicKeySignature(leaf.PublicKey, pae, sigBytes) {
			return payloadBytes, nil
		}
	}
	return nil, errors.New("DSSE envelope signature verification failed")
}

func dssePAE(payloadType string, payload []byte) []byte {
	prefix := fmt.Sprintf("DSSEv1 %d %s %d ", len(payloadType), payloadType, len(payload))
	out := make([]byte, 0, len(prefix)+len(payload))
	out = append(out, prefix...)
	out = append(out, payload...)
	return out
}

func verifyPublicKeySignature(pub crypto.PublicKey, msg, sig []byte) bool {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		var digest []byte
		switch k.Curve.Params().BitSize {
		case 384:
			h := sha512.Sum384(msg)
			digest = h[:]
		case 521:
			h := sha512.Sum512(msg)
			digest = h[:]
		default:
			h := sha256.Sum256(msg)
			digest = h[:]
		}
		return ecdsa.VerifyASN1(k, digest, sig)
	case ed25519.PublicKey:
		return ed25519.Verify(k, msg, sig)
	case *rsa.PublicKey:
		h := sha256.Sum256(msg)
		if rsa.VerifyPKCS1v15(k, crypto.SHA256, h[:], sig) == nil {
			return true
		}
		return rsa.VerifyPSS(k, crypto.SHA256, h[:], sig, nil) == nil
	default:
		return false
	}
}

func decodeBase64Flexible(encoded string) ([]byte, error) {
	if decoded, err := base64.StdEncoding.DecodeString(encoded); err == nil {
		return decoded, nil
	}
	return base64.RawStdEncoding.DecodeString(encoded)
}
