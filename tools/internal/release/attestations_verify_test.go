package release

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"testing"
	"time"
)

func TestVerifyPublicKeySignatureAlgorithms(t *testing.T) {
	t.Parallel()
	msg := []byte("sigstore-dsse-pae-payload")

	// ECDSA P-256
	p256Key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-256: %v", err)
	}
	h256 := sha256.Sum256(msg)
	p256Sig, err := ecdsa.SignASN1(rand.Reader, p256Key, h256[:])
	if err != nil {
		t.Fatalf("sign P-256: %v", err)
	}
	if !verifyPublicKeySignature(&p256Key.PublicKey, msg, p256Sig) {
		t.Fatal("P-256 signature failed verification")
	}

	// ECDSA P-384
	p384Key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-384: %v", err)
	}
	h384 := sha512.Sum384(msg)
	p384Sig, err := ecdsa.SignASN1(rand.Reader, p384Key, h384[:])
	if err != nil {
		t.Fatalf("sign P-384: %v", err)
	}
	if !verifyPublicKeySignature(&p384Key.PublicKey, msg, p384Sig) {
		t.Fatal("P-384 signature failed verification")
	}

	// ECDSA P-521
	p521Key, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-521: %v", err)
	}
	h521 := sha512.Sum512(msg)
	p521Sig, err := ecdsa.SignASN1(rand.Reader, p521Key, h521[:])
	if err != nil {
		t.Fatalf("sign P-521: %v", err)
	}
	if !verifyPublicKeySignature(&p521Key.PublicKey, msg, p521Sig) {
		t.Fatal("P-521 signature failed verification")
	}

	// Ed25519
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519: %v", err)
	}
	edSig := ed25519.Sign(edPriv, msg)
	if !verifyPublicKeySignature(edPub, msg, edSig) {
		t.Fatal("Ed25519 signature failed verification")
	}

	// RSA PKCS1v15 and PSS
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA: %v", err)
	}
	pkcsSig, err := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, h256[:])
	if err != nil {
		t.Fatalf("sign RSA PKCS1v15: %v", err)
	}
	if !verifyPublicKeySignature(&rsaKey.PublicKey, msg, pkcsSig) {
		t.Fatal("RSA PKCS1v15 signature failed verification")
	}
	pssSig, err := rsa.SignPSS(rand.Reader, rsaKey, crypto.SHA256, h256[:], nil)
	if err != nil {
		t.Fatalf("sign RSA PSS: %v", err)
	}
	if !verifyPublicKeySignature(&rsaKey.PublicKey, msg, pssSig) {
		t.Fatal("RSA PSS signature failed verification")
	}

	// Unsupported key type
	if verifyPublicKeySignature("unsupported-key", msg, p256Sig) {
		t.Fatal("unsupported key type must fail verification")
	}
}

func TestVerifyCertificateChainAndBundleHelpers(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)

	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate root key: %v", err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Root"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTmpl, rootTmpl, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("create root cert: %v", err)
	}
	rootCert, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatalf("parse root cert: %v", err)
	}

	interKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate intermediate key: %v", err)
	}
	interTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "Test Intermediate"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(12 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	interDER, err := x509.CreateCertificate(rand.Reader, interTmpl, rootCert, &interKey.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("create intermediate cert: %v", err)
	}
	interCert, err := x509.ParseCertificate(interDER)
	if err != nil {
		t.Fatalf("parse intermediate cert: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "Test Leaf"},
		NotBefore:    now.Add(-10 * time.Minute),
		NotAfter:     now.Add(10 * time.Minute),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, interCert, &leafKey.PublicKey, interKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafCert, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("parse leaf cert: %v", err)
	}

	roots := x509.NewCertPool()
	roots.AddCert(rootCert)

	// Signing time outside validity window.
	if err := verifyCertificateChain(leafCert, []*x509.Certificate{interCert}, roots, nil, now.Add(-time.Hour)); err == nil {
		t.Fatal("expected error when signingTime is before leaf.NotBefore")
	}
	if err := verifyCertificateChain(leafCert, []*x509.Certificate{interCert}, roots, nil, now.Add(time.Hour)); err == nil {
		t.Fatal("expected error when signingTime is after leaf.NotAfter")
	}

	// Bundle intermediate with nil rootIntermediates.
	if err := verifyCertificateChain(leafCert, []*x509.Certificate{interCert}, roots, nil, now); err != nil {
		t.Fatalf("expected valid chain with nil rootIntermediates, got %v", err)
	}

	// Bundle intermediate with non-nil rootIntermediates (exercises Clone path).
	if err := verifyCertificateChain(leafCert, []*x509.Certificate{interCert}, roots, x509.NewCertPool(), now); err != nil {
		t.Fatalf("expected valid chain with non-nil rootIntermediates, got %v", err)
	}

	// Missing intermediate fails chain verification.
	if err := verifyCertificateChain(leafCert, nil, roots, nil, now); err == nil {
		t.Fatal("expected chain verification error without intermediate")
	}
}

func TestAttestationVerifyHelpers(t *testing.T) {
	t.Parallel()

	// matchesExpectedRepo v1 fallback and missing extension.
	v1Leaf := &x509.Certificate{
		Extensions: []pkix.Extension{
			{Id: oidFulcioWorkflowRepoV1, Value: []byte("GroepOnline/Smart-load-orchestra")},
		},
	}
	if !matchesExpectedRepo(v1Leaf, "GroepOnline/Smart-load-orchestra") {
		t.Fatal("expected v1 workflow repo extension fallback to match")
	}
	if matchesExpectedRepo(&x509.Certificate{}, "GroepOnline/Smart-load-orchestra") {
		t.Fatal("expected empty extensions to fail matchesExpectedRepo")
	}

	// decodeFulcioExtensionString raw bytes fallback.
	if got := decodeFulcioExtensionString([]byte("plain-raw-string")); got != "plain-raw-string" {
		t.Fatalf("decodeFulcioExtensionString fallback: got %q", got)
	}

	// decodeBase64Flexible unpadded RawStdEncoding.
	unpadded := base64.RawStdEncoding.EncodeToString([]byte("hello!"))
	decoded, err := decodeBase64Flexible(unpadded)
	if err != nil || string(decoded) != "hello!" {
		t.Fatalf("decodeBase64Flexible unpadded: got %q err=%v", string(decoded), err)
	}

	// parseIntegratedTime edge cases.
	if _, ok := parseIntegratedTime(nil); ok {
		t.Fatal("expected nil integratedTime to fail")
	}
	if _, ok := parseIntegratedTime(json.RawMessage(`null`)); ok {
		t.Fatal("expected null integratedTime to fail")
	}
	if _, ok := parseIntegratedTime(json.RawMessage(`"not-a-number"`)); ok {
		t.Fatal("expected invalid integratedTime to fail")
	}
	if ts, ok := parseIntegratedTime(json.RawMessage(`"1700000000"`)); !ok || ts != 1700000000 {
		t.Fatalf("expected quoted int to parse, got %d ok=%v", ts, ok)
	}

	// extractBundleSigningTime missing timestamp.
	if _, err := extractBundleSigningTime(verificationMaterial{}); err == nil {
		t.Fatal("expected error for missing tlog entries")
	}

	// extractBundleCertificates error paths.
	if _, _, err := extractBundleCertificates(verificationMaterial{}); err == nil {
		t.Fatal("expected error for empty verification material")
	}
	if _, _, err := extractBundleCertificates(verificationMaterial{Certificate: &x509CertBytes{RawBytes: "%%%invalid"}}); err == nil {
		t.Fatal("expected error for invalid base64 cert")
	}
	if _, _, err := extractBundleCertificates(verificationMaterial{Certificate: &x509CertBytes{RawBytes: base64.StdEncoding.EncodeToString([]byte("not-der"))}}); err == nil {
		t.Fatal("expected error for invalid DER cert")
	}

	// verifyDSSEEnvelopeSignature error paths.
	leaf := &x509.Certificate{}
	if _, err := verifyDSSEEnvelopeSignature(dsseEnvelope{PayloadType: "wrong"}, leaf); err == nil {
		t.Fatal("expected error for wrong payloadType")
	}
	if _, err := verifyDSSEEnvelopeSignature(dsseEnvelope{PayloadType: inTotoPayloadType}, leaf); err == nil {
		t.Fatal("expected error for empty payload")
	}
	if _, err := verifyDSSEEnvelopeSignature(dsseEnvelope{PayloadType: inTotoPayloadType, Payload: "%%%"}, leaf); err == nil {
		t.Fatal("expected error for invalid base64 payload")
	}
	if _, err := verifyDSSEEnvelopeSignature(dsseEnvelope{
		PayloadType: inTotoPayloadType,
		Payload:     base64.StdEncoding.EncodeToString([]byte("{}")),
	}, leaf); err == nil {
		t.Fatal("expected error for missing signatures")
	}
	if _, err := verifyDSSEEnvelopeSignature(dsseEnvelope{
		PayloadType: inTotoPayloadType,
		Payload:     base64.StdEncoding.EncodeToString([]byte("{}")),
		Signatures: []struct {
			KeyID string `json:"keyid,omitempty"`
			Sig   string `json:"sig"`
		}{{Sig: "%%%"}, {Sig: base64.StdEncoding.EncodeToString([]byte("bad"))}},
	}, leaf); err == nil {
		t.Fatal("expected error for invalid signatures")
	}
}
