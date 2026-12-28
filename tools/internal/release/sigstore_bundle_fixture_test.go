package release

import (
	"bytes"
	"context"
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
	"strings"
	"testing"
	"time"

	"github.com/cyberphone/json-canonicalization/go/src/webpki.org/jsoncanonicalizer"
	"github.com/digitorus/timestamp"
	"github.com/sigstore/rekor/pkg/util"
	"github.com/sigstore/sigstore-go/pkg/tlog"
	"github.com/sigstore/sigstore/pkg/signature"
)

type bundleFixtureOpts struct {
	predicateType           string
	subjectDigest           string
	repo                    string
	signerWorkflow          string
	sourceRef               string
	sourceSHA               string
	invocationID            string
	certInvocationURI       string
	issuer                  string
	signingTime             time.Time
	omitSignature           bool
	corruptSig              bool
	tamperPayload           bool
	omitTlog                bool
	useV02CertChain         bool
	includeTSA              bool
	corruptTSA              bool
	tamperIntegratedTime    int64
	omitInclusionPromise    bool
	corruptInclusionPromise bool
	omitInclusionProof      bool
	corruptInclusionProof   bool
	omitSourceRepoDigestV2  bool
	omitBuildSignerDigestV2 bool
	omitSourceRepoRefV2     bool
	rekorSigner             *testAttestationCA
	tsaSigner               *testAttestationCA
}

func (ca *testAttestationCA) makeBundleJSON(t *testing.T, opts bundleFixtureOpts) string {
	t.Helper()
	bundleObj := ca.makeRawBundle(t, opts)
	resp := map[string]any{
		"attestations": []map[string]any{
			{"bundle": bundleObj},
		},
	}
	out, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	return string(out)
}

func (ca *testAttestationCA) makeRawBundleJSON(t *testing.T, opts bundleFixtureOpts) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(ca.makeRawBundle(t, opts))
	if err != nil {
		t.Fatalf("marshal raw bundle: %v", err)
	}
	return raw
}

func (ca *testAttestationCA) makeRawBundle(t *testing.T, opts bundleFixtureOpts) map[string]any {
	t.Helper()
	if opts.predicateType == "" {
		opts.predicateType = slsaProvenanceV1Type
	}
	if opts.repo == "" {
		opts.repo = "GroepOnline/Smart-load-orchestra"
	}
	if opts.signerWorkflow == "" {
		opts.signerWorkflow = opts.repo + "/.github/workflows/release.yml"
	}
	if opts.sourceRef == "" {
		opts.sourceRef = "refs/tags/v0.2.0-m4"
	}
	if opts.sourceSHA == "" {
		opts.sourceSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	}
	if opts.issuer == "" {
		opts.issuer = githubActionsOIDCIssuer
	}
	now := time.Now().UTC().Truncate(time.Second)
	if opts.signingTime.IsZero() {
		opts.signingTime = now
	}

	leafKey, leafDER := ca.createTestLeafCert(t, opts, now)
	rawStmt := marshalTestInTotoStatement(t, opts)
	pae := testDSSEPAE(inTotoPayloadType, rawStmt)
	paeDigest := sha256.Sum256(pae)
	sigBytes, err := ecdsa.SignASN1(rand.Reader, leafKey, paeDigest[:])
	if err != nil {
		t.Fatalf("sign PAE: %v", err)
	}
	if opts.corruptSig && len(sigBytes) > 0 {
		sigBytes[len(sigBytes)-1] ^= 0xff
	}
	payloadToEncode := rawStmt
	if opts.tamperPayload {
		var tampered map[string]any
		_ = json.Unmarshal(rawStmt, &tampered)
		subjectHex := strings.TrimPrefix(opts.subjectDigest, "sha256:")
		tampered["subject"] = []map[string]any{{"name": "tampered", "digest": map[string]string{"sha256": subjectHex}}}
		payloadToEncode, _ = json.Marshal(tampered)
	}

	var sigs []map[string]any
	if !opts.omitSignature {
		sigs = []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}}
	}

	vm := map[string]any{}
	mediaType := "application/vnd.dev.sigstore.bundle.v0.3+json"
	if opts.useV02CertChain {
		mediaType = "application/vnd.dev.sigstore.bundle+json;version=0.2"
		vm["x509CertificateChain"] = map[string]any{
			"certificates": []map[string]any{
				{"rawBytes": base64.StdEncoding.EncodeToString(leafDER)},
			},
		}
	} else {
		vm["certificate"] = map[string]any{
			"rawBytes": base64.StdEncoding.EncodeToString(leafDER),
		}
	}

	if !opts.omitTlog {
		rekorCA := ca
		if opts.rekorSigner != nil {
			rekorCA = opts.rekorSigner
		}
		vm["tlogEntries"] = []map[string]any{
			rekorCA.makeTestRekorEntry(t, leafDER, payloadToEncode, sigBytes, opts),
		}
	}
	if opts.includeTSA {
		tsaCA := ca
		if opts.tsaSigner != nil {
			tsaCA = opts.tsaSigner
		}
		tsr := tsaCA.makeTestRFC3161Timestamp(t, sigBytes, opts.signingTime, opts.corruptTSA)
		vm["timestampVerificationData"] = map[string]any{
			"rfc3161Timestamps": []map[string]any{
				{"signedTimestamp": base64.StdEncoding.EncodeToString(tsr)},
			},
		}
	}

	return map[string]any{
		"mediaType":            mediaType,
		"verificationMaterial": vm,
		"dsseEnvelope": map[string]any{
			"payloadType": inTotoPayloadType,
			"payload":     base64.StdEncoding.EncodeToString(payloadToEncode),
			"signatures":  sigs,
		},
	}
}

func (ca *testAttestationCA) createTestLeafCert(t *testing.T, opts bundleFixtureOpts, now time.Time) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	signerURI, err := url.Parse("https://github.com/" + opts.signerWorkflow + "@" + opts.sourceRef)
	if err != nil {
		t.Fatalf("parse signer URI: %v", err)
	}
	marshalUTF8 := func(s string) []byte {
		b, err := asn1.MarshalWithParams(s, "utf8")
		if err != nil {
			t.Fatalf("asn1 marshal %q: %v", s, err)
		}
		return b
	}
	extraExts := []pkix.Extension{
		{Id: oidFulcioIssuerV2, Value: marshalUTF8(opts.issuer)},
		{Id: oidFulcioSourceRepoURIV2, Value: marshalUTF8("https://github.com/" + opts.repo)},
		{Id: oidFulcioBuildSignerURIV2, Value: marshalUTF8(signerURI.String())},
	}
	if !opts.omitBuildSignerDigestV2 {
		extraExts = append(extraExts, pkix.Extension{
			Id:    oidFulcioBuildSignerDigestV2,
			Value: marshalUTF8(opts.sourceSHA),
		})
	}
	if !opts.omitSourceRepoDigestV2 {
		extraExts = append(extraExts, pkix.Extension{
			Id:    oidFulcioSourceRepoDigestV2,
			Value: marshalUTF8(opts.sourceSHA),
		})
	}
	if !opts.omitSourceRepoRefV2 {
		extraExts = append(extraExts, pkix.Extension{
			Id:    oidFulcioSourceRepoRefV2,
			Value: marshalUTF8(opts.sourceRef),
		})
	}
	if opts.certInvocationURI != "" {
		extraExts = append(extraExts, pkix.Extension{
			Id:    oidFulcioRunInvocationURIV2,
			Value: marshalUTF8(opts.certInvocationURI),
		})
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:    big.NewInt(3),
		NotBefore:       now.Add(-5 * time.Minute),
		NotAfter:        now.Add(5 * time.Minute),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
		URIs:            []*url.URL{signerURI},
		ExtraExtensions: extraExts,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca.signerCert, &leafKey.PublicKey, ca.signerKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	return leafKey, leafDER
}

func marshalTestInTotoStatement(t *testing.T, opts bundleFixtureOpts) []byte {
	t.Helper()
	subjectHex := strings.TrimPrefix(opts.subjectDigest, "sha256:")
	predicate := map[string]any{
		"buildDefinition": map[string]any{
			"resolvedDependencies": []map[string]any{
				{
					"uri":    "git+https://github.com/" + opts.repo + "@" + opts.sourceRef,
					"digest": map[string]string{"gitCommit": opts.sourceSHA},
				},
			},
		},
	}
	if opts.invocationID != "" {
		predicate["runDetails"] = map[string]any{
			"metadata": map[string]any{
				"invocationId": opts.invocationID,
			},
		}
	}
	stmt := map[string]any{
		"_type":         inTotoStatementV1Type,
		"predicateType": opts.predicateType,
		"subject": []map[string]any{
			{
				"name":   "artifact",
				"digest": map[string]string{"sha256": subjectHex},
			},
		},
		"predicate": predicate,
	}
	rawStmt, err := json.Marshal(stmt)
	if err != nil {
		t.Fatalf("marshal statement: %v", err)
	}
	return rawStmt
}

func testDSSEPAE(payloadType string, payload []byte) []byte {
	prefix := fmt.Sprintf("DSSEv1 %d %s %d ", len(payloadType), payloadType, len(payload))
	out := make([]byte, 0, len(prefix)+len(payload))
	out = append(out, prefix...)
	out = append(out, payload...)
	return out
}

func (ca *testAttestationCA) makeTestRekorEntry(
	t *testing.T,
	leafDER, payloadBytes, sigBytes []byte,
	opts bundleFixtureOpts,
) map[string]any {
	t.Helper()
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	payloadHash := sha256.Sum256(payloadBytes)
	envBytes, err := json.Marshal(map[string]any{
		"payloadType": inTotoPayloadType,
		"payload":     base64.StdEncoding.EncodeToString(payloadBytes),
		"signatures":  []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}},
	})
	if err != nil {
		t.Fatalf("marshal dsse envelope for rekor: %v", err)
	}
	envHash := sha256.Sum256(envBytes)

	rekorSpec := map[string]any{
		"apiVersion": "0.0.1",
		"kind":       "dsse",
		"spec": map[string]any{
			"envelopeHash": map[string]any{
				"algorithm": "sha256",
				"value":     hex.EncodeToString(envHash[:]),
			},
			"payloadHash": map[string]any{
				"algorithm": "sha256",
				"value":     hex.EncodeToString(payloadHash[:]),
			},
			"signatures": []map[string]any{
				{
					"signature": base64.StdEncoding.EncodeToString(sigBytes),
					"verifier":  base64.StdEncoding.EncodeToString(leafPEM),
				},
			},
		},
	}
	specJSON, err := json.Marshal(rekorSpec)
	if err != nil {
		t.Fatalf("marshal rekor spec: %v", err)
	}
	bodyBytes, err := jsoncanonicalizer.Transform(specJSON)
	if err != nil {
		t.Fatalf("canonicalize rekor body: %v", err)
	}
	bodyB64 := base64.StdEncoding.EncodeToString(bodyBytes)

	integratedTime := opts.signingTime.Unix()
	const logIndex int64 = 0

	setPayloadJSON, err := json.Marshal(tlog.RekorPayload{
		Body:           bodyB64,
		IntegratedTime: integratedTime,
		LogIndex:       logIndex,
		LogID:          ca.rekorLogIDHex,
	})
	if err != nil {
		t.Fatalf("marshal SET payload: %v", err)
	}
	setCanon, err := jsoncanonicalizer.Transform(setPayloadJSON)
	if err != nil {
		t.Fatalf("canonicalize SET payload: %v", err)
	}
	signer, err := signature.LoadECDSASignerVerifier(ca.rekorKey, crypto.SHA256)
	if err != nil {
		t.Fatalf("load rekor signer: %v", err)
	}
	setSig, err := signer.SignMessage(bytes.NewReader(setCanon))
	if err != nil {
		t.Fatalf("sign Rekor SET: %v", err)
	}
	if opts.corruptInclusionPromise && len(setSig) > 0 {
		setSig[len(setSig)-1] ^= 0xff
	}

	reportedTime := integratedTime
	if opts.tamperIntegratedTime != 0 {
		reportedTime = opts.tamperIntegratedTime
	}

	entry := map[string]any{
		"logIndex": fmt.Sprintf("%d", logIndex),
		"logId": map[string]any{
			"keyId": base64.StdEncoding.EncodeToString(ca.rekorLogID),
		},
		"kindVersion": map[string]any{
			"kind":    "dsse",
			"version": "0.0.1",
		},
		"integratedTime":    fmt.Sprintf("%d", reportedTime),
		"canonicalizedBody": bodyB64,
	}

	if !opts.omitInclusionPromise {
		entry["inclusionPromise"] = map[string]any{
			"signedEntryTimestamp": base64.StdEncoding.EncodeToString(setSig),
		}
	}

	if !opts.omitInclusionProof {
		leafHash := sha256.Sum256(append([]byte{0x00}, bodyBytes...))
		rootHash := leafHash[:]
		if opts.corruptInclusionProof {
			bad := append([]byte(nil), rootHash...)
			bad[0] ^= 0xff
			rootHash = bad
		}
		checkpoint, err := util.CreateAndSignCheckpoint(context.Background(), "rekor.localhost", 123, 1, rootHash, signer)
		if err != nil {
			t.Fatalf("sign checkpoint: %v", err)
		}
		entry["inclusionProof"] = map[string]any{
			"logIndex": "0",
			"rootHash": base64.StdEncoding.EncodeToString(rootHash),
			"treeSize": "1",
			"hashes":   []string{},
			"checkpoint": map[string]any{
				"envelope": string(checkpoint),
			},
		}
	}

	return entry
}

func (ca *testAttestationCA) makeTestRFC3161Timestamp(t *testing.T, sigBytes []byte, tsTime time.Time, corrupt bool) []byte {
	t.Helper()
	tsq, err := timestamp.CreateRequest(bytes.NewReader(sigBytes), &timestamp.RequestOptions{
		Hash: crypto.SHA256,
	})
	if err != nil {
		t.Fatalf("create RFC 3161 request: %v", err)
	}
	req, err := timestamp.ParseRequest(tsq)
	if err != nil {
		t.Fatalf("parse RFC 3161 request: %v", err)
	}
	tmpl := timestamp.Timestamp{
		HashAlgorithm:   req.HashAlgorithm,
		HashedMessage:   req.HashedMessage,
		Time:            tsTime,
		Policy:          asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 2},
		ExtraExtensions: req.Extensions,
	}
	tsr, err := tmpl.CreateResponseWithOpts(ca.tsaLeafCert, ca.tsaLeafKey, crypto.SHA256)
	if err != nil {
		t.Fatalf("create RFC 3161 response: %v", err)
	}
	if corrupt && len(tsr) > 0 {
		tsr[len(tsr)-1] ^= 0xff
	}
	return tsr
}
