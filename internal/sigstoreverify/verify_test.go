package sigstoreverify

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
