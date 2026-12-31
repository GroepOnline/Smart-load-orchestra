package sigstoreverify

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/verify"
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
	derIssuer, err := asn1.Marshal("https://token.actions.githubusercontent.com")
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeFulcioExtensionString(derIssuer); got != "https://token.actions.githubusercontent.com" {
		t.Fatalf("decodeFulcioExtensionString(DER) = %q", got)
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
	t1 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(-2 * time.Hour)
	res := &verify.VerificationResult{
		VerifiedTimestamps: []verify.TimestampVerificationResult{
			{Timestamp: time.Time{}},
			{Timestamp: t1},
			{Timestamp: t2},
		},
	}
	if got := earliestVerifiedTimestamp(res); !got.Equal(t2) {
		t.Fatalf("earliestVerifiedTimestamp = %v, want %v", got, t2)
	}
	if _, err := buildVerifierOptions(nil); err == nil {
		t.Fatal("expected error for nil bundle verifier options")
	}
	if _, err := buildVerifierOptions(&bundle.Bundle{}); err == nil {
		t.Fatal("expected error for empty bundle verifier options")
	}
	if _, err := extractVerifiedInTotoPayload(nil); err == nil {
		t.Fatal("expected error for nil bundle DSSE envelope")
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

func mustDERExtension(t *testing.T, oid asn1.ObjectIdentifier, val string) pkix.Extension {
	t.Helper()
	raw, err := asn1.Marshal(val)
	if err != nil {
		t.Fatalf("asn1.Marshal(%q): %v", val, err)
	}
	return pkix.Extension{Id: oid, Value: raw}
}

func TestVerifyFulcioIdentityMatrix(t *testing.T) {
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
	goodURI, err := url.Parse("https://github.com/" + workflow + "@" + ref)
	if err != nil {
		t.Fatal(err)
	}
	otherURI, err := url.Parse("https://github.com/other/repo/.github/workflows/ci.yml@refs/heads/main")
	if err != nil {
		t.Fatal(err)
	}
	baseCert := func() *x509.Certificate {
		return &x509.Certificate{
			Extensions: []pkix.Extension{
				mustDERExtension(t, OIDFulcioIssuerV2, issuer),
				mustDERExtension(t, OIDFulcioSourceRepoURIV2, "https://github.com/"+repo+"/"),
				mustDERExtension(t, OIDFulcioBuildSignerURIV2, "https://github.com/"+workflow+"@"+ref),
				mustDERExtension(t, OIDFulcioSourceRepoDigestV2, sha),
				mustDERExtension(t, OIDFulcioBuildSignerDigestV2, sha),
				mustDERExtension(t, OIDFulcioSourceRepoRefV2, ref),
			},
		}
	}
	setExt := func(c *x509.Certificate, oid asn1.ObjectIdentifier, val string) {
		for i := range c.Extensions {
			if c.Extensions[i].Id.Equal(oid) {
				c.Extensions[i].Value = []byte(val)
				return
			}
		}
	}
	dropExt := func(c *x509.Certificate, oid asn1.ObjectIdentifier) {
		kept := c.Extensions[:0]
		for _, ext := range c.Extensions {
			if !ext.Id.Equal(oid) {
				kept = append(kept, ext)
			}
		}
		c.Extensions = kept
	}

	cases := []struct {
		name    string
		mutate  func(*x509.Certificate)
		wantErr string
	}{
		{name: "exact_good_der", mutate: func(*x509.Certificate) {}},
		{name: "incorrect_issuer", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioIssuerV2, "https://evil.example") }, wantErr: "unexpected OIDC issuer"},
		{name: "incorrect_repo", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioSourceRepoURIV2, "https://github.com/other/repo") }, wantErr: "repository identity"},
		{name: "incorrect_signer", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioBuildSignerURIV2, otherURI.String()) }, wantErr: "signer workflow"},
		{name: "missing_source_sha", mutate: func(c *x509.Certificate) { dropExt(c, OIDFulcioSourceRepoDigestV2) }, wantErr: "source repository digest"},
		{name: "mismatched_source_sha", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioSourceRepoDigestV2, "deadbeef") }, wantErr: "source repository digest"},
		{name: "missing_signer_sha", mutate: func(c *x509.Certificate) { dropExt(c, OIDFulcioBuildSignerDigestV2) }, wantErr: "build signer digest"},
		{name: "mismatched_signer_sha", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioBuildSignerDigestV2, "deadbeef") }, wantErr: "build signer digest"},
		{name: "missing_source_ref", mutate: func(c *x509.Certificate) { dropExt(c, OIDFulcioSourceRepoRefV2) }, wantErr: "source repository ref"},
		{name: "mismatched_source_ref", mutate: func(c *x509.Certificate) { setExt(c, OIDFulcioSourceRepoRefV2, "refs/heads/main") }, wantErr: "source repository ref"},
		{
			name: "san_fallback_when_v2_signer_absent",
			mutate: func(c *x509.Certificate) {
				dropExt(c, OIDFulcioBuildSignerURIV2)
				c.URIs = []*url.URL{goodURI}
			},
		},
		{
			name: "contradictory_v2_signer_rejects_despite_matching_san",
			mutate: func(c *x509.Certificate) {
				setExt(c, OIDFulcioBuildSignerURIV2, otherURI.String())
				c.URIs = []*url.URL{goodURI}
			},
			wantErr: "signer workflow",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cert := baseCert()
			tc.mutate(cert)
			err := verifyFulcioIdentity(cert, opts)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("verifyFulcioIdentity unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("verifyFulcioIdentity error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}

	if matchesExpectedSignerWorkflow(&x509.Certificate{URIs: []*url.URL{otherURI}}, workflow, "") {
		t.Fatal("expected unmatched SAN URI to return false")
	}
	if !matchesExpectedSignerWorkflow(&x509.Certificate{URIs: []*url.URL{goodURI}}, workflow, "") {
		t.Fatal("expected matching SAN URI prefix to return true")
	}
}
