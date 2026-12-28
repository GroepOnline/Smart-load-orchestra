package release

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestVerifyAttestationBundleCryptographicProofs(t *testing.T) {
	t.Parallel()

	ca := newTestAttestationCA(t)
	otherCA := newTestAttestationCA(t)

	const (
		repo           = "GroepOnline/Smart-load-orchestra"
		signerWorkflow = "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml"
		digest         = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		sourceSHA      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		sourceRef      = "refs/tags/v0.2.0-m4"
	)

	t.Run("valid Rekor SET and inclusion proof succeeds", func(t *testing.T) {
		t.Parallel()
		raw := ca.makeRawBundleJSON(t, bundleFixtureOpts{
			subjectDigest: digest,
			sourceSHA:     sourceSHA,
			sourceRef:     sourceRef,
		})
		if _, err := verifyAttestationBundleWithInvocation(raw, repo, signerWorkflow, digest, sourceSHA, sourceRef, false, ca.trusted); err != nil {
			t.Fatalf("expected valid Rekor bundle to verify, got %v", err)
		}
	})

	t.Run("valid RFC 3161 TSA-only bundle without Rekor succeeds", func(t *testing.T) {
		t.Parallel()
		raw := ca.makeRawBundleJSON(t, bundleFixtureOpts{
			subjectDigest: digest,
			sourceSHA:     sourceSHA,
			sourceRef:     sourceRef,
			omitTlog:      true,
			includeTSA:    true,
		})
		if _, err := verifyAttestationBundleWithInvocation(raw, repo, signerWorkflow, digest, sourceSHA, sourceRef, false, ca.trusted); err != nil {
			t.Fatalf("expected valid TSA-only bundle to verify, got %v", err)
		}
	})

	t.Run("valid bundle with both Rekor and RFC 3161 TSA succeeds", func(t *testing.T) {
		t.Parallel()
		raw := ca.makeRawBundleJSON(t, bundleFixtureOpts{
			subjectDigest: digest,
			sourceSHA:     sourceSHA,
			sourceRef:     sourceRef,
			includeTSA:    true,
		})
		if _, err := verifyAttestationBundleWithInvocation(raw, repo, signerWorkflow, digest, sourceSHA, sourceRef, false, ca.trusted); err != nil {
			t.Fatalf("expected valid Rekor+TSA bundle to verify, got %v", err)
		}
	})

	negCases := []struct {
		name      string
		opts      bundleFixtureOpts
		sourceSHA string
		sourceRef string
	}{
		{
			name: "tampered integratedTime rejected",
			opts: bundleFixtureOpts{
				subjectDigest:        digest,
				sourceSHA:            sourceSHA,
				sourceRef:            sourceRef,
				tamperIntegratedTime: time.Now().UTC().Add(30 * time.Second).Unix(),
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "missing Rekor SET without TSA rejected",
			opts: bundleFixtureOpts{
				subjectDigest:        digest,
				sourceSHA:            sourceSHA,
				sourceRef:            sourceRef,
				omitInclusionPromise: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "corrupted Rekor SET rejected",
			opts: bundleFixtureOpts{
				subjectDigest:           digest,
				sourceSHA:               sourceSHA,
				sourceRef:               sourceRef,
				corruptInclusionPromise: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "missing Merkle inclusion proof in v0.3 bundle rejected",
			opts: bundleFixtureOpts{
				subjectDigest:      digest,
				sourceSHA:          sourceSHA,
				sourceRef:          sourceRef,
				omitInclusionProof: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "corrupted Merkle inclusion proof rootHash rejected",
			opts: bundleFixtureOpts{
				subjectDigest:         digest,
				sourceSHA:             sourceSHA,
				sourceRef:             sourceRef,
				corruptInclusionProof: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "Rekor entry signed by untrusted log key rejected",
			opts: bundleFixtureOpts{
				subjectDigest: digest,
				sourceSHA:     sourceSHA,
				sourceRef:     sourceRef,
				rekorSigner:   otherCA,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "corrupted RFC 3161 TSA timestamp rejected",
			opts: bundleFixtureOpts{
				subjectDigest: digest,
				sourceSHA:     sourceSHA,
				sourceRef:     sourceRef,
				omitTlog:      true,
				includeTSA:    true,
				corruptTSA:    true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "RFC 3161 TSA timestamp signed by untrusted TSA rejected",
			opts: bundleFixtureOpts{
				subjectDigest: digest,
				sourceSHA:     sourceSHA,
				sourceRef:     sourceRef,
				omitTlog:      true,
				includeTSA:    true,
				tsaSigner:     otherCA,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "corrupted TSA alongside valid Rekor entry rejected",
			opts: bundleFixtureOpts{
				subjectDigest: digest,
				sourceSHA:     sourceSHA,
				sourceRef:     sourceRef,
				includeTSA:    true,
				corruptTSA:    true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "bundle with neither Rekor nor TSA rejected",
			opts: bundleFixtureOpts{
				subjectDigest: digest,
				sourceSHA:     sourceSHA,
				sourceRef:     sourceRef,
				omitTlog:      true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "absent Fulcio V2 sourceRepoDigest OID rejected when expectedSourceSHA set",
			opts: bundleFixtureOpts{
				subjectDigest:          digest,
				sourceSHA:              sourceSHA,
				sourceRef:              sourceRef,
				omitSourceRepoDigestV2: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "absent Fulcio V2 buildSignerDigest OID rejected when expectedSourceSHA set",
			opts: bundleFixtureOpts{
				subjectDigest:           digest,
				sourceSHA:               sourceSHA,
				sourceRef:               sourceRef,
				omitBuildSignerDigestV2: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
		{
			name: "absent Fulcio V2 sourceRepoRef OID rejected when expectedSourceRef set",
			opts: bundleFixtureOpts{
				subjectDigest:       digest,
				sourceSHA:           sourceSHA,
				sourceRef:           sourceRef,
				omitSourceRepoRefV2: true,
			},
			sourceSHA: sourceSHA,
			sourceRef: sourceRef,
		},
	}

	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := ca.makeRawBundleJSON(t, tc.opts)
			if _, err := verifyAttestationBundleWithInvocation(raw, repo, signerWorkflow, digest, tc.sourceSHA, tc.sourceRef, false, ca.trusted); err == nil {
				t.Fatalf("case %q: expected verification error, got nil", tc.name)
			}
		})
	}
}

func TestAttestationVerifyHelpers(t *testing.T) {
	t.Parallel()

	ca := newTestAttestationCA(t)
	const (
		repo   = "GroepOnline/Smart-load-orchestra"
		wf     = "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml"
		digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	)

	// Nil trusted material, empty bundle, malformed bundle JSON, invalid digest.
	if _, err := verifyAttestationBundleWithInvocation(json.RawMessage(`{}`), repo, wf, digest, "", "", false, nil); err == nil || !strings.Contains(err.Error(), "trusted material is required") {
		t.Fatalf("expected nil trusted material error, got %v", err)
	}
	if _, err := verifyAttestationBundleWithInvocation(nil, repo, wf, digest, "", "", false, ca.trusted); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected empty bundle error, got %v", err)
	}
	if _, err := verifyAttestationBundleWithInvocation(json.RawMessage(`{bad`), repo, wf, digest, "", "", false, ca.trusted); err == nil {
		t.Fatal("expected parse error for malformed bundle JSON")
	}
	if _, err := decodeSHA256DigestBytes("md5:1234"); err == nil {
		t.Fatal("expected invalid digest error")
	}

	// matchesExpectedRepo v1 fallback and missing extension.
	v1Leaf := &x509.Certificate{
		Extensions: []pkix.Extension{
			{Id: oidFulcioWorkflowRepoV1, Value: []byte(repo)},
		},
	}
	if !matchesExpectedRepo(v1Leaf, repo) {
		t.Fatal("expected v1 workflow repo extension fallback to match")
	}
	if matchesExpectedRepo(&x509.Certificate{}, repo) {
		t.Fatal("expected empty extensions to fail matchesExpectedRepo")
	}

	// decodeFulcioExtensionString raw bytes fallback.
	if got := decodeFulcioExtensionString([]byte("plain-raw-string")); got != "plain-raw-string" {
		t.Fatalf("decodeFulcioExtensionString fallback: got %q", got)
	}
}
