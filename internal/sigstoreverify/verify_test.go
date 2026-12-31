package sigstoreverify

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/sigstore/sigstore-go/pkg/bundle"
)

func TestIsValidSHA256DigestAndDecode(t *testing.T) {
	t.Parallel()
	valid := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if !IsValidSHA256Digest(valid) {
		t.Fatalf("expected %q to be valid", valid)
	}
	b, err := decodeSHA256DigestBytes(valid)
	if err != nil || len(b) != 32 {
		t.Fatalf("decodeSHA256DigestBytes(%q) = (%d bytes, %v)", valid, len(b), err)
	}
	for _, bad := range []string{"", "md5:1234", "sha256:short", "sha256:ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ"} {
		if IsValidSHA256Digest(bad) {
			t.Fatalf("expected %q to be invalid", bad)
		}
		if _, err := decodeSHA256DigestBytes(bad); err == nil {
			t.Fatalf("expected decode error for %q", bad)
		}
	}
}

func TestParseTrustedRootJSONErrorsAndLoadFile(t *testing.T) {
	t.Parallel()
	if _, err := ParseTrustedRootJSON(nil); err == nil {
		t.Fatal("expected empty trusted root error")
	}
	if _, err := ParseTrustedRootJSON([]byte("-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----")); err == nil {
		t.Fatal("expected bare PEM error")
	}
	if _, err := ParseTrustedRootJSON([]byte("[]")); err == nil {
		t.Fatal("expected empty array error")
	}
	if _, err := ParseTrustedRootJSON([]byte(`[{"mediaType":"invalid"}]`)); err == nil {
		t.Fatal("expected invalid array element error")
	}
	if _, err := ParseTrustedRootJSON([]byte("{not-json")); err == nil {
		t.Fatal("expected malformed JSON error")
	}
	if _, err := ParseTrustedRootJSON([]byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1"}`)); err == nil {
		t.Fatal("expected missing CA error")
	}
	if _, err := LoadTrustedRootFile(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("expected missing file error")
	}
	emptyFile := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(emptyFile, []byte("   "), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadTrustedRootFile(emptyFile); err == nil {
		t.Fatal("expected empty trusted root file error")
	}
}

func TestFulcioExtensionHelpersAndBundleInputGuards(t *testing.T) {
	t.Parallel()
	const repo = "GroepOnline/Smart-load-orchestra"
	v1Leaf := &x509.Certificate{
		Extensions: []pkix.Extension{
			{Id: OIDFulcioWorkflowRepoV1, Value: []byte(repo)},
		},
	}
	if !matchesExpectedRepo(v1Leaf, repo) {
		t.Fatal("expected v1 workflow repo extension fallback to match")
	}
	if matchesExpectedRepo(&x509.Certificate{}, repo) {
		t.Fatal("expected empty extensions to fail matchesExpectedRepo")
	}
	if got := decodeFulcioExtensionString([]byte("plain-raw-string")); got != "plain-raw-string" {
		t.Fatalf("decodeFulcioExtensionString fallback = %q", got)
	}
	if got := FindFulcioExtension(nil, OIDFulcioIssuerV2); got != "" {
		t.Fatalf("FindFulcioExtension(nil) = %q, want empty", got)
	}
	if _, err := VerifyOfflineBundle(nil, BundleOptions{}); err == nil {
		t.Fatal("expected nil trusted material error")
	}
	if _, err := VerifyOfflineBundle(json.RawMessage(`{}`), BundleOptions{}); err == nil {
		t.Fatal("expected missing trusted material error")
	}
}

func TestBuildVerificationPolicyAndHelpers(t *testing.T) {
	t.Parallel()
	if got := earliestVerifiedTimestamp(nil); !got.IsZero() {
		t.Fatalf("earliestVerifiedTimestamp(nil) = %v, want zero", got)
	}
	if _, err := buildVerifierOptions(&bundle.Bundle{}); err == nil {
		t.Fatal("expected error for empty bundle verifier options")
	}
	if _, err := extractVerifiedInTotoPayload(&bundle.Bundle{}); err == nil {
		t.Fatal("expected error for empty bundle DSSE envelope")
	}
	if _, err := buildVerificationPolicy(BundleOptions{ExpectedDigest: "bad"}); err == nil {
		t.Fatal("expected invalid digest error")
	}
	baseOpts := BundleOptions{
		ExpectedDigest:         "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ExpectedIssuer:         "https://token.actions.githubusercontent.com",
		ExpectedSignerWorkflow: "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml",
	}
	if _, err := buildVerificationPolicy(baseOpts); err != nil {
		t.Fatalf("buildVerificationPolicy without ref failed: %v", err)
	}
	baseOpts.ExpectedSourceRef = "refs/tags/v0.2.0"
	if _, err := buildVerificationPolicy(baseOpts); err != nil {
		t.Fatalf("buildVerificationPolicy with ref failed: %v", err)
	}
}

func TestVerifyFulcioIdentityAndSourceSHA(t *testing.T) {
	t.Parallel()
	const (
		issuer   = "https://token.actions.githubusercontent.com"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/release.yml"
		sha      = "0123456789abcdef0123456789abcdef01234567"
		ref      = "refs/tags/v0.2.0"
	)
	opts := BundleOptions{
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		ExpectedSourceSHA:      sha,
		ExpectedSourceRef:      ref,
	}
	parsedURI, err := url.Parse("https://github.com/" + workflow + "@" + ref)
	if err != nil {
		t.Fatal(err)
	}
	otherURI, err := url.Parse("https://github.com/other/repo/.github/workflows/ci.yml@refs/heads/main")
	if err != nil {
		t.Fatal(err)
	}

	if err := verifyFulcioIdentity(&x509.Certificate{}, opts); err == nil {
		t.Fatal("expected issuer mismatch error")
	}

	leaf := &x509.Certificate{
		Extensions: []pkix.Extension{
			{Id: OIDFulcioIssuerV2, Value: []byte(issuer)},
		},
	}
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected repo mismatch error")
	}

	leaf.Extensions = append(leaf.Extensions, pkix.Extension{
		Id:    OIDFulcioSourceRepoURIV2,
		Value: []byte("https://github.com/" + repo + "/"),
	})
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected signer workflow mismatch error")
	}

	if matchesExpectedSignerWorkflow(&x509.Certificate{URIs: []*url.URL{otherURI}}, workflow, "") {
		t.Fatal("expected unmatched SAN URI to return false")
	}
	if !matchesExpectedSignerWorkflow(&x509.Certificate{URIs: []*url.URL{parsedURI}}, workflow, "") {
		t.Fatal("expected matching SAN URI prefix to return true")
	}

	leaf.URIs = []*url.URL{parsedURI}
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected missing source repo digest error")
	}

	leaf.Extensions = append(leaf.Extensions, pkix.Extension{
		Id:    OIDFulcioSourceRepoDigestV2,
		Value: []byte("deadbeef"),
	})
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected mismatched source repo digest error")
	}

	leaf.Extensions[len(leaf.Extensions)-1].Value = []byte(sha)
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected missing build signer digest error")
	}

	leaf.Extensions = append(leaf.Extensions, pkix.Extension{
		Id:    OIDFulcioBuildSignerDigestV2,
		Value: []byte("deadbeef"),
	})
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected mismatched build signer digest error")
	}

	leaf.Extensions[len(leaf.Extensions)-1].Value = []byte(sha)
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected missing source repo ref error")
	}

	leaf.Extensions = append(leaf.Extensions, pkix.Extension{
		Id:    OIDFulcioSourceRepoRefV2,
		Value: []byte("refs/heads/main"),
	})
	if err := verifyFulcioIdentity(leaf, opts); err == nil {
		t.Fatal("expected mismatched source repo ref error")
	}

	leaf.Extensions[len(leaf.Extensions)-1].Value = []byte(ref)
	leaf.Extensions = append(leaf.Extensions, pkix.Extension{
		Id:    OIDFulcioBuildSignerURIV2,
		Value: []byte("https://github.com/" + workflow + "@" + ref),
	})
	if err := verifyFulcioIdentity(leaf, opts); err != nil {
		t.Fatalf("expected valid Fulcio identity, got: %v", err)
	}
}
