package sigstoreverify

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/digitorus/timestamp"
)

func TestVerifyOfflineBundleWithTSACertificateAndFileTrustedRoot(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Second)

	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Fulcio Root"},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(48 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTmpl, rootTmpl, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	rootCert, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatal(err)
	}

	tsaRootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tsaRootTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "TSA Root"},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(48 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
	}
	tsaRootDER, err := x509.CreateCertificate(rand.Reader, tsaRootTmpl, tsaRootTmpl, &tsaRootKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatal(err)
	}
	tsaRootCert, err := x509.ParseCertificate(tsaRootDER)
	if err != nil {
		t.Fatal(err)
	}

	tsaLeafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ekuTS, _ := asn1.Marshal([]asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 8}})
	tsaLeafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "TSA Leaf"},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(48 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageTimeStamping},
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 37}, Critical: true, Value: ekuTS}},
	}
	tsaLeafDER, err := x509.CreateCertificate(rand.Reader, tsaLeafTmpl, tsaRootCert, &tsaLeafKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatal(err)
	}
	tsaLeafCert, err := x509.ParseCertificate(tsaLeafDER)
	if err != nil {
		t.Fatal(err)
	}

	validStart := now.Add(-24 * time.Hour).Format(time.RFC3339)
	trDoc := map[string]any{
		"mediaType": "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs":     []map[string]any{},
		"ctlogs":    []map[string]any{},
		"certificateAuthorities": []map[string]any{{
			"subject":   map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":       "https://fulcio.sigstore.dev",
			"certChain": map[string]any{"certificates": []map[string]any{{"rawBytes": base64.StdEncoding.EncodeToString(rootDER)}}},
			"validFor":  map[string]any{"start": validStart},
		}},
		"timestampAuthorities": []map[string]any{{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore-tsa"},
			"uri":     "https://timestamp.example.test",
			"certChain": map[string]any{"certificates": []map[string]any{
				{"rawBytes": base64.StdEncoding.EncodeToString(tsaLeafDER)},
				{"rawBytes": base64.StdEncoding.EncodeToString(tsaRootDER)},
			}},
			"validFor": map[string]any{"start": validStart},
		}},
	}
	trRaw, _ := json.Marshal(trDoc)
	trFile := filepath.Join(t.TempDir(), "trusted_root.json")
	if err := os.WriteFile(trFile, trRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	trusted, err := LoadTrustedRootFile(trFile)
	if err != nil {
		t.Fatalf("LoadTrustedRootFile: %v", err)
	}

	const (
		digest   = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		issuer   = "https://token.actions.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	signerURI, _ := url.Parse("https://github.com/" + workflow + "@refs/heads/main")
	utf8 := func(s string) []byte { b, _ := asn1.MarshalWithParams(s, "utf8"); return b }
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(10), NotBefore: now.Add(-5 * time.Minute), NotAfter: now.Add(5 * time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
		URIs: []*url.URL{signerURI},
		ExtraExtensions: []pkix.Extension{
			{Id: OIDFulcioIssuerV2, Value: utf8(issuer)},
			{Id: OIDFulcioSourceRepoURIV2, Value: utf8("https://github.com/" + repo)},
			{Id: OIDFulcioBuildSignerURIV2, Value: utf8(signerURI.String())},
		},
	}
	leafDER, _ := x509.CreateCertificate(rand.Reader, leafTmpl, rootCert, &leafKey.PublicKey, rootKey)

	stmt, _ := json.Marshal(map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": "https://slsa.dev/provenance/v1",
		"subject":       []map[string]any{{"name": "runner", "digest": map[string]string{"sha256": strings.TrimPrefix(digest, "sha256:")}}},
		"predicate":     map[string]any{},
	})
	const payloadType = "application/vnd.in-toto+json"
	pae := fmt.Sprintf("DSSEv1 %d %s %d %s", len(payloadType), payloadType, len(stmt), string(stmt))
	paeHash := sha256.Sum256([]byte(pae))
	sigBytes, _ := ecdsa.SignASN1(rand.Reader, leafKey, paeHash[:])
	tsq, _ := timestamp.CreateRequest(bytes.NewReader(sigBytes), &timestamp.RequestOptions{Hash: crypto.SHA256})
	tsReq, _ := timestamp.ParseRequest(tsq)
	tsr, _ := (&timestamp.Timestamp{
		HashAlgorithm: tsReq.HashAlgorithm, HashedMessage: tsReq.HashedMessage,
		Time: now, Policy: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 2}, ExtraExtensions: tsReq.Extensions,
	}).CreateResponseWithOpts(tsaLeafCert, tsaLeafKey, crypto.SHA256)

	bundle, _ := json.Marshal(map[string]any{
		"mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
		"verificationMaterial": map[string]any{
			"certificate":               map[string]any{"rawBytes": base64.StdEncoding.EncodeToString(leafDER)},
			"timestampVerificationData": map[string]any{"rfc3161Timestamps": []map[string]any{{"signedTimestamp": base64.StdEncoding.EncodeToString(tsr)}}},
		},
		"dsseEnvelope": map[string]any{
			"payloadType": payloadType,
			"payload":     base64.StdEncoding.EncodeToString(stmt),
			"signatures":  []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}},
		},
	})

	verified, err := VerifyOfflineBundle(bundle, BundleOptions{
		TrustedMaterial:        trusted,
		ExpectedDigest:         digest,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
	})
	if err != nil {
		t.Fatalf("VerifyOfflineBundle: %v", err)
	}
	if verified.Leaf == nil || len(verified.Payload) == 0 || verified.VerifiedTime.IsZero() {
		t.Fatalf("unexpected verified result: %+v", verified)
	}

	// Wrong repo must fail closed.
	if _, err := VerifyOfflineBundle(bundle, BundleOptions{
		TrustedMaterial: trusted,
		ExpectedDigest:  digest,
		ExpectedIssuer:  issuer,
		ExpectedRepo:    "OtherOrg/OtherRepo",
	}); err == nil {
		t.Fatal("expected repo mismatch to fail")
	}
}
