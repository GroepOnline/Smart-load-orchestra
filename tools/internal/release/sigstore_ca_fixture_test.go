package release

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/sigstore/sigstore-go/pkg/root"
)

type testAttestationCA struct {
	rootCert      *x509.Certificate
	rootDER       []byte
	interCert     *x509.Certificate
	interDER      []byte
	signerCert    *x509.Certificate
	signerKey     *ecdsa.PrivateKey
	rekorKey      *ecdsa.PrivateKey
	rekorPubDER   []byte
	rekorLogID    []byte
	rekorLogIDHex string
	tsaRootCert   *x509.Certificate
	tsaRootDER    []byte
	tsaLeafCert   *x509.Certificate
	tsaLeafDER    []byte
	tsaLeafKey    *ecdsa.PrivateKey
	trusted       root.TrustedMaterial
}

func newTestAttestationCA(t *testing.T) *testAttestationCA {
	t.Helper()
	return newTestSigstoreCA(t, "Test Fulcio", false)
}

func newTestIntermediateCA(t *testing.T, cnPrefix string) *testAttestationCA {
	t.Helper()
	return newTestSigstoreCA(t, cnPrefix, true)
}

func newTestSigstoreCA(t *testing.T, cnPrefix string, withIntermediate bool) *testAttestationCA {
	t.Helper()
	now := time.Now().UTC()

	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate root key: %v", err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cnPrefix + " Root CA", Organization: []string{"sigstore.dev"}},
		NotBefore:             now.Add(-2 * time.Hour),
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

	ca := &testAttestationCA{
		rootCert:   rootCert,
		rootDER:    rootDER,
		signerCert: rootCert,
		signerKey:  rootKey,
	}

	if withIntermediate {
		interKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate intermediate key: %v", err)
		}
		interTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(2),
			Subject:               pkix.Name{CommonName: cnPrefix + " Intermediate CA", Organization: []string{"sigstore.dev"}},
			NotBefore:             now.Add(-2 * time.Hour),
			NotAfter:              now.Add(12 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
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
		ca.interCert = interCert
		ca.interDER = interDER
		ca.signerCert = interCert
		ca.signerKey = interKey
	}

	rekorKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate rekor key: %v", err)
	}
	rekorPubDER, err := x509.MarshalPKIXPublicKey(&rekorKey.PublicKey)
	if err != nil {
		t.Fatalf("marshal rekor public key: %v", err)
	}
	rekorHash := sha256.Sum256(rekorPubDER)
	ca.rekorKey = rekorKey
	ca.rekorPubDER = rekorPubDER
	ca.rekorLogID = rekorHash[:]
	ca.rekorLogIDHex = hex.EncodeToString(rekorHash[:])

	initTestTSA(t, ca, cnPrefix, now)

	tm, err := parseTrustedRootMaterial(ca.trustedRootJSON(t, "https://fulcio.sigstore.dev", true, true))
	if err != nil {
		t.Fatalf("parse generated test trusted root: %v", err)
	}
	ca.trusted = tm
	return ca
}

func initTestTSA(t *testing.T, ca *testAttestationCA, cnPrefix string, now time.Time) {
	t.Helper()
	tsaRootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate tsa root key: %v", err)
	}
	tsaRootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(10),
		Subject:               pkix.Name{CommonName: cnPrefix + " TSA Root", Organization: []string{"sigstore.dev"}},
		NotBefore:             now.Add(-2 * time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	tsaRootDER, err := x509.CreateCertificate(rand.Reader, tsaRootTmpl, tsaRootTmpl, &tsaRootKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatalf("create tsa root cert: %v", err)
	}
	tsaRootCert, err := x509.ParseCertificate(tsaRootDER)
	if err != nil {
		t.Fatalf("parse tsa root cert: %v", err)
	}

	tsaLeafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate tsa leaf key: %v", err)
	}
	ekuTimestamping, err := asn1.Marshal([]asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 8}})
	if err != nil {
		t.Fatalf("marshal tsa EKU: %v", err)
	}
	tsaLeafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(11),
		Subject:      pkix.Name{CommonName: cnPrefix + " TSA Leaf", Organization: []string{"sigstore.dev"}},
		NotBefore:    now.Add(-2 * time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageTimeStamping},
		ExtraExtensions: []pkix.Extension{
			{
				Id:       asn1.ObjectIdentifier{2, 5, 29, 37},
				Critical: true,
				Value:    ekuTimestamping,
			},
		},
	}
	tsaLeafDER, err := x509.CreateCertificate(rand.Reader, tsaLeafTmpl, tsaRootCert, &tsaLeafKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatalf("create tsa leaf cert: %v", err)
	}
	tsaLeafCert, err := x509.ParseCertificate(tsaLeafDER)
	if err != nil {
		t.Fatalf("parse tsa leaf cert: %v", err)
	}

	ca.tsaRootCert = tsaRootCert
	ca.tsaRootDER = tsaRootDER
	ca.tsaLeafCert = tsaLeafCert
	ca.tsaLeafDER = tsaLeafDER
	ca.tsaLeafKey = tsaLeafKey
}

func (ca *testAttestationCA) certChainDER() [][]byte {
	if len(ca.interDER) > 0 {
		return [][]byte{ca.interDER, ca.rootDER}
	}
	return [][]byte{ca.rootDER}
}

func (ca *testAttestationCA) trustedRootJSON(t *testing.T, fulcioURI string, includeRekor, includeTSA bool) []byte {
	t.Helper()
	validStart := time.Now().UTC().Add(-24 * time.Hour).Format(time.RFC3339)

	certs := make([]map[string]any, 0, 2)
	for _, der := range ca.certChainDER() {
		certs = append(certs, map[string]any{
			"rawBytes": base64.StdEncoding.EncodeToString(der),
		})
	}
	cas := []map[string]any{
		{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":     fulcioURI,
			"certChain": map[string]any{
				"certificates": certs,
			},
			"validFor": map[string]any{"start": validStart},
		},
	}

	tlogs := []map[string]any{}
	if includeRekor {
		tlogs = append(tlogs, map[string]any{
			"baseUrl":       "https://rekor.localhost",
			"hashAlgorithm": "SHA2_256",
			"publicKey": map[string]any{
				"rawBytes":   base64.StdEncoding.EncodeToString(ca.rekorPubDER),
				"keyDetails": "PKIX_ECDSA_P256_SHA_256",
				"validFor":   map[string]any{"start": validStart},
			},
			"logId": map[string]any{
				"keyId": base64.StdEncoding.EncodeToString(ca.rekorLogID),
			},
		})
	}

	tsas := []map[string]any{}
	if includeTSA {
		tsas = append(tsas, map[string]any{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore-tsa"},
			"uri":     "https://timestamp.githubapp.com/api/v1/timestamp",
			"certChain": map[string]any{
				"certificates": []map[string]any{
					{"rawBytes": base64.StdEncoding.EncodeToString(ca.tsaLeafDER)},
					{"rawBytes": base64.StdEncoding.EncodeToString(ca.tsaRootDER)},
				},
			},
			"validFor": map[string]any{"start": validStart},
		})
	}

	doc := map[string]any{
		"mediaType":              "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs":                  tlogs,
		"certificateAuthorities": cas,
		"ctlogs":                 []map[string]any{},
		"timestampAuthorities":   tsas,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal trusted root object: %v", err)
	}
	return raw
}
