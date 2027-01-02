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
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cyberphone/json-canonicalization/go/src/webpki.org/jsoncanonicalizer"
	"github.com/digitorus/timestamp"
	"github.com/sigstore/sigstore-go/pkg/root"
)

type testSigstoreFixture struct {
	now              time.Time
	trustedRootJSON  []byte
	trustedRootND    []byte
	trustedRootArray []byte
	trustedMaterial  root.TrustedMaterial
	tsaBundleJSON    json.RawMessage
	rekorBundleJSON  json.RawMessage
	bothBundleJSON   json.RawMessage
	leafCert         *x509.Certificate
	opts             BundleOptions
	rootCert         *x509.Certificate
	rootKey          *ecdsa.PrivateKey
	tsaLeafCert      *x509.Certificate
	tsaLeafKey       *ecdsa.PrivateKey
	rekorKey         *ecdsa.PrivateKey
	rekorLogID       []byte
	rekorOrigin      string
}

func newTestSigstoreFixture(tb testing.TB) *testSigstoreFixture {
	tb.Helper()
	now := time.Now().UTC().Truncate(time.Second)

	rootKey, rootCert, rootDER := testCreateCA(tb, "Bench Fulcio Root", 1, now)
	tsaRootKey, tsaRootCert, tsaRootDER := testCreateCA(tb, "Bench TSA Root", 2, now)
	tsaLeafKey, tsaLeafCert, tsaLeafDER := testCreateTSALeaf(tb, tsaRootCert, tsaRootKey, now)

	rekorKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	rekorPubDER, err := x509.MarshalPKIXPublicKey(&rekorKey.PublicKey)
	if err != nil {
		tb.Fatal(err)
	}
	rekorLogIDHash := sha256.Sum256(rekorPubDER)
	rekorLogID := rekorLogIDHash[:]

	validStart := now.Add(-24 * time.Hour).Format(time.RFC3339)
	trDoc := map[string]any{
		"mediaType": "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs": []map[string]any{{
			"baseUrl":       "https://rekor.bench.test",
			"hashAlgorithm": "SHA2_256",
			"publicKey": map[string]any{
				"rawBytes":   base64.StdEncoding.EncodeToString(rekorPubDER),
				"keyDetails": "PKIX_ECDSA_P256_SHA_256",
				"validFor":   map[string]any{"start": validStart},
			},
			"logId": map[string]any{"keyId": base64.StdEncoding.EncodeToString(rekorLogID)},
		}},
		"ctlogs": []map[string]any{},
		"certificateAuthorities": []map[string]any{{
			"subject":   map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":       "https://fulcio.bench.test",
			"certChain": map[string]any{"certificates": []map[string]any{{"rawBytes": base64.StdEncoding.EncodeToString(rootDER)}}},
			"validFor":  map[string]any{"start": validStart},
		}},
		"timestampAuthorities": []map[string]any{{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore-tsa"},
			"uri":     "https://timestamp.bench.test",
			"certChain": map[string]any{"certificates": []map[string]any{
				{"rawBytes": base64.StdEncoding.EncodeToString(tsaLeafDER)},
				{"rawBytes": base64.StdEncoding.EncodeToString(tsaRootDER)},
			}},
			"validFor": map[string]any{"start": validStart},
		}},
	}
	trRaw, err := json.Marshal(trDoc)
	if err != nil {
		tb.Fatal(err)
	}
	trND := append(append(append([]byte{}, trRaw...), '\n'), trRaw...)
	trArr, err := json.Marshal([]json.RawMessage{trRaw, trRaw})
	if err != nil {
		tb.Fatal(err)
	}
	tm, err := ParseTrustedRootJSON(trRaw)
	if err != nil {
		tb.Fatalf("ParseTrustedRootJSON: %v", err)
	}

	const (
		digest   = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		issuer   = "https://token.actions.githubusercontent.com"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml"
		srcSHA   = "abcdef0123456789abcdef0123456789abcdef01"
		srcRef   = "refs/tags/v0.9.0"
	)

	f := &testSigstoreFixture{
		now:              now,
		trustedRootJSON:  trRaw,
		trustedRootND:    trND,
		trustedRootArray: trArr,
		trustedMaterial:  tm,
		rootCert:         rootCert,
		rootKey:          rootKey,
		tsaLeafCert:      tsaLeafCert,
		tsaLeafKey:       tsaLeafKey,
		rekorKey:         rekorKey,
		rekorLogID:       rekorLogID,
		rekorOrigin:      "rekor.bench.test",
		opts: BundleOptions{
			TrustedMaterial:        tm,
			ExpectedDigest:         digest,
			ExpectedIssuer:         issuer,
			ExpectedRepo:           repo,
			ExpectedSignerWorkflow: workflow,
			ExpectedSourceSHA:      srcSHA,
			ExpectedSourceRef:      srcRef,
		},
	}

	leafCert, tsaBundle, rekorBundle, bothBundle := f.buildBundles(tb, now, f.opts)
	f.leafCert = leafCert
	f.tsaBundleJSON = tsaBundle
	f.rekorBundleJSON = rekorBundle
	f.bothBundleJSON = bothBundle
	return f
}

func testCreateCA(tb testing.TB, cn string, serial int64, now time.Time) (*ecdsa.PrivateKey, *x509.Certificate, []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(48 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		tb.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		tb.Fatal(err)
	}
	return key, cert, der
}

func testCreateTSALeaf(tb testing.TB, rootCert *x509.Certificate, rootKey *ecdsa.PrivateKey, now time.Time) (*ecdsa.PrivateKey, *x509.Certificate, []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	ekuTS, err := asn1.Marshal([]asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 8}})
	if err != nil {
		tb.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "Bench TSA Leaf"},
		NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(48 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageTimeStamping},
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 37}, Critical: true, Value: ekuTS}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, rootCert, &key.PublicKey, rootKey)
	if err != nil {
		tb.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		tb.Fatal(err)
	}
	return key, cert, der
}

func (f *testSigstoreFixture) buildBundles(tb testing.TB, signTime time.Time, opts BundleOptions) (*x509.Certificate, json.RawMessage, json.RawMessage, json.RawMessage) {
	tb.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	signerURI, err := url.Parse("https://github.com/" + opts.ExpectedSignerWorkflow + "@" + opts.ExpectedSourceRef)
	if err != nil {
		tb.Fatal(err)
	}
	utf8ASN1 := func(s string) []byte {
		b, mErr := asn1.MarshalWithParams(s, "utf8")
		if mErr != nil {
			tb.Fatal(mErr)
		}
		return b
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(100),
		NotBefore:    signTime.Add(-5 * time.Minute),
		NotAfter:     signTime.Add(5 * time.Minute),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
		URIs:         []*url.URL{signerURI},
		ExtraExtensions: []pkix.Extension{
			{Id: OIDFulcioIssuerV2, Value: utf8ASN1(opts.ExpectedIssuer)},
			{Id: OIDFulcioSourceRepoURIV2, Value: utf8ASN1("https://github.com/" + opts.ExpectedRepo)},
			{Id: OIDFulcioBuildSignerURIV2, Value: utf8ASN1(signerURI.String())},
			{Id: OIDFulcioSourceRepoDigestV2, Value: utf8ASN1(opts.ExpectedSourceSHA)},
			{Id: OIDFulcioBuildSignerDigestV2, Value: utf8ASN1(opts.ExpectedSourceSHA)},
			{Id: OIDFulcioSourceRepoRefV2, Value: utf8ASN1(opts.ExpectedSourceRef)},
			{Id: OIDFulcioRunInvocationURIV2, Value: utf8ASN1("https://github.com/" + opts.ExpectedRepo + "/actions/runs/987654321")},
		},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, f.rootCert, &leafKey.PublicKey, f.rootKey)
	if err != nil {
		tb.Fatal(err)
	}
	leafCert, err := x509.ParseCertificate(leafDER)
	if err != nil {
		tb.Fatal(err)
	}

	stmt, err := json.Marshal(map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": "https://slsa.dev/provenance/v1",
		"subject":       []map[string]any{{"name": "ghcr.io/groeponline/runner", "digest": map[string]string{"sha256": strings.TrimPrefix(opts.ExpectedDigest, "sha256:")}}},
		"predicate":     map[string]any{"buildType": "https://slsa.dev/github-actions-workflow/v1"},
	})
	if err != nil {
		tb.Fatal(err)
	}
	pae := fmt.Sprintf("DSSEv1 %d %s %d %s", len(inTotoPayloadType), inTotoPayloadType, len(stmt), string(stmt))
	paeHash := sha256.Sum256([]byte(pae))
	sigBytes, err := ecdsa.SignASN1(rand.Reader, leafKey, paeHash[:])
	if err != nil {
		tb.Fatal(err)
	}

	tsr := f.buildTSR(tb, sigBytes, signTime)
	tlogEntry := f.buildRekorV1Entry(tb, leafDER, stmt, sigBytes, signTime)

	dsseEnv := map[string]any{
		"payloadType": inTotoPayloadType,
		"payload":     base64.StdEncoding.EncodeToString(stmt),
		"signatures":  []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}},
	}
	marshalBundle := func(withTSA, withRekor bool) json.RawMessage {
		vm := map[string]any{
			"certificate": map[string]any{"rawBytes": base64.StdEncoding.EncodeToString(leafDER)},
		}
		if withTSA {
			vm["timestampVerificationData"] = map[string]any{
				"rfc3161Timestamps": []map[string]any{{"signedTimestamp": base64.StdEncoding.EncodeToString(tsr)}},
			}
		}
		if withRekor {
			vm["tlogEntries"] = []map[string]any{tlogEntry}
		}
		raw, mErr := json.Marshal(map[string]any{
			"mediaType":            "application/vnd.dev.sigstore.bundle.v0.3+json",
			"verificationMaterial": vm,
			"dsseEnvelope":         dsseEnv,
		})
		if mErr != nil {
			tb.Fatal(mErr)
		}
		return raw
	}
	return leafCert, marshalBundle(true, false), marshalBundle(false, true), marshalBundle(true, true)
}

func (f *testSigstoreFixture) buildTSR(tb testing.TB, sigBytes []byte, signTime time.Time) []byte {
	tb.Helper()
	tsq, err := timestamp.CreateRequest(bytes.NewReader(sigBytes), &timestamp.RequestOptions{Hash: crypto.SHA256})
	if err != nil {
		tb.Fatal(err)
	}
	tsReq, err := timestamp.ParseRequest(tsq)
	if err != nil {
		tb.Fatal(err)
	}
	tsr, err := (&timestamp.Timestamp{
		HashAlgorithm: tsReq.HashAlgorithm, HashedMessage: tsReq.HashedMessage,
		Time: signTime, Policy: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 2}, ExtraExtensions: tsReq.Extensions,
	}).CreateResponseWithOpts(f.tsaLeafCert, f.tsaLeafKey, crypto.SHA256)
	if err != nil {
		tb.Fatal(err)
	}
	return tsr
}

func (f *testSigstoreFixture) buildRekorV1Entry(tb testing.TB, leafDER, stmt, sigBytes []byte, signTime time.Time) map[string]any {
	tb.Helper()
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	payloadHash := sha256.Sum256(stmt)
	envHash := sha256.Sum256(sigBytes)
	bodyDoc := map[string]any{
		"apiVersion": "0.0.1",
		"kind":       "dsse",
		"spec": map[string]any{
			"envelopeHash": map[string]any{"algorithm": "sha256", "value": hex.EncodeToString(envHash[:])},
			"payloadHash":  map[string]any{"algorithm": "sha256", "value": hex.EncodeToString(payloadHash[:])},
			"signatures": []map[string]any{{
				"signature": base64.StdEncoding.EncodeToString(sigBytes),
				"verifier":  base64.StdEncoding.EncodeToString(leafPEM),
			}},
		},
	}
	canonBody, err := json.Marshal(bodyDoc)
	if err != nil {
		tb.Fatal(err)
	}
	integratedTime := signTime.Unix()
	const (
		logIndex = int64(1)
		treeSize = int64(4)
	)
	setPayload, err := json.Marshal(map[string]any{
		"body":           base64.StdEncoding.EncodeToString(canonBody),
		"integratedTime": integratedTime,
		"logID":          hex.EncodeToString(f.rekorLogID),
		"logIndex":       logIndex,
	})
	if err != nil {
		tb.Fatal(err)
	}
	setCanon, err := jsoncanonicalizer.Transform(setPayload)
	if err != nil {
		tb.Fatal(err)
	}
	setDigest := sha256.Sum256(setCanon)
	setSig, err := ecdsa.SignASN1(rand.Reader, f.rekorKey, setDigest[:])
	if err != nil {
		tb.Fatal(err)
	}

	leafHash := merkleLeafHash(canonBody)
	h0 := sha256.Sum256([]byte("bench-sibling-0"))
	h23 := sha256.Sum256([]byte("bench-sibling-23"))
	h01 := merkleNodeHash(h0[:], leafHash[:])
	rootHash := merkleNodeHash(h01[:], h23[:])

	noteBody := f.rekorOrigin + " - 12345\n" + strconv.FormatInt(treeSize, 10) + "\n" + base64.StdEncoding.EncodeToString(rootHash[:]) + "\n"
	noteDigest := sha256.Sum256([]byte(noteBody))
	noteSig, err := ecdsa.SignASN1(rand.Reader, f.rekorKey, noteDigest[:])
	if err != nil {
		tb.Fatal(err)
	}
	sigPayload := append(append([]byte{}, f.rekorLogID[:4]...), noteSig...)
	checkpointEnv := noteBody + "\n\u2014 " + f.rekorOrigin + " " + base64.StdEncoding.EncodeToString(sigPayload) + "\n"

	return map[string]any{
		"logIndex": strconv.FormatInt(logIndex, 10),
		"logId":    map[string]any{"keyId": base64.StdEncoding.EncodeToString(f.rekorLogID)},
		"kindVersion": map[string]any{
			"kind":    "dsse",
			"version": "0.0.1",
		},
		"integratedTime": strconv.FormatInt(integratedTime, 10),
		"inclusionPromise": map[string]any{
			"signedEntryTimestamp": base64.StdEncoding.EncodeToString(setSig),
		},
		"inclusionProof": map[string]any{
			"logIndex": strconv.FormatInt(logIndex, 10),
			"rootHash": base64.StdEncoding.EncodeToString(rootHash[:]),
			"treeSize": strconv.FormatInt(treeSize, 10),
			"hashes": []string{
				base64.StdEncoding.EncodeToString(h0[:]),
				base64.StdEncoding.EncodeToString(h23[:]),
			},
			"checkpoint": map[string]any{"envelope": checkpointEnv},
		},
		"canonicalizedBody": base64.StdEncoding.EncodeToString(canonBody),
	}
}

func merkleLeafHash(leaf []byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte{0x00})
	_, _ = h.Write(leaf)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func merkleNodeHash(left, right []byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte{0x01})
	_, _ = h.Write(left)
	_, _ = h.Write(right)
	var out [32]byte
	h.Sum(out[:0])
	return out
}
