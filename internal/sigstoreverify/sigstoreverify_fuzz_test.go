package sigstoreverify

import (
	"bytes"
	"encoding/asn1"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func FuzzParseTrustedRootJSON(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("{}"))
	f.Add([]byte("[]"))
	f.Add([]byte("[{},{}]"))
	f.Add([]byte("{}\n{}"))
	f.Add([]byte("\xef\xbb\xbf{}"))
	f.Add([]byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1"}`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = ParseTrustedRootJSON(data)
	})
}

func FuzzVerifyOfflineBundle(f *testing.F) {
	fix := newTestSigstoreFixture(f)
	f.Add([]byte(fix.tsaBundleJSON))
	f.Add([]byte(fix.rekorBundleJSON))
	f.Add([]byte("{}"))
	f.Add([]byte(`{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json"}`))

	f.Fuzz(func(_ *testing.T, raw []byte) {
		_, _ = VerifyOfflineBundle(json.RawMessage(raw), fix.opts)
	})
}

func FuzzDecodeFulcioExtensionString(f *testing.F) {
	f.Add([]byte("plain-string"))
	if b, err := asn1.MarshalWithParams("https://token.actions.githubusercontent.com", "utf8"); err == nil {
		f.Add(b)
	}
	if b, err := asn1.MarshalWithParams(strings.Repeat("x", 150), "utf8"); err == nil {
		f.Add(b)
	}
	f.Add([]byte{asn1.TagUTF8String, 0x02, 0xFF, 0xFE})
	f.Add([]byte{asn1.TagPrintableString, 0x03, 'a', 'b', 'c'})
	f.Add([]byte{asn1.TagIA5String, 0x03, 'a', 'b', 'c'})

	f.Fuzz(func(t *testing.T, raw []byte) {
		got := decodeFulcioExtensionString(raw)
		var s string
		want := string(raw)
		if rest, err := asn1.Unmarshal(raw, &s); err == nil && len(rest) == 0 {
			want = s
		}
		if got != want {
			t.Fatalf("decodeFulcioExtensionString(%x) = %q, want %q", raw, got, want)
		}
	})
}

func FuzzIsValidSHA256Digest(f *testing.F) {
	f.Add("sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	f.Add("SHA256:0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF")
	f.Add("sha256:short")
	f.Add("")

	f.Fuzz(func(t *testing.T, digest string) {
		gotValid := IsValidSHA256Digest(digest)
		wantValid := strings.HasPrefix(digest, "sha256:") && len(digest) == 71
		if wantValid {
			for _, c := range digest[7:] {
				if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
					wantValid = false
					break
				}
			}
		}
		if gotValid != wantValid {
			t.Fatalf("IsValidSHA256Digest(%q) = %v, want %v", digest, gotValid, wantValid)
		}

		gotBytes, gotErr := decodeSHA256DigestBytes(digest)
		norm := strings.ToLower(strings.TrimSpace(digest))
		var wantBytes []byte
		var wantErr bool
		if !IsValidSHA256Digest(norm) {
			wantErr = true
		} else {
			b, err := hex.DecodeString(strings.TrimPrefix(norm, "sha256:"))
			if err != nil {
				wantErr = true
			} else {
				wantBytes = b
			}
		}
		if (gotErr != nil) != wantErr {
			t.Fatalf("decodeSHA256DigestBytes(%q) err=%v, wantErr=%v", digest, gotErr, wantErr)
		}
		if !wantErr && !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("decodeSHA256DigestBytes(%q) = %x, want %x", digest, gotBytes, wantBytes)
		}
	})
}
