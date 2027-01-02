package sigstoreverify

import (
	"bytes"
	"encoding/asn1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sigstore/sigstore-go/pkg/root"
)

func TestVerifyOfflineBundleRekorTSAAndConcurrentParity(t *testing.T) {
	t.Parallel()
	f := newTestSigstoreFixture(t)

	for _, tc := range []struct {
		name   string
		bundle json.RawMessage
	}{
		{name: "tsa_only", bundle: f.tsaBundleJSON},
		{name: "rekor_only", bundle: f.rekorBundleJSON},
		{name: "rekor_and_tsa", bundle: f.bothBundleJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := VerifyOfflineBundle(tc.bundle, f.opts)
			if err != nil {
				t.Fatalf("VerifyOfflineBundle(%s): %v", tc.name, err)
			}
			if got.Leaf == nil || len(got.Payload) == 0 || got.VerifiedTime.IsZero() {
				t.Fatalf("unexpected verified bundle: %+v", got)
			}
			if !strings.Contains(got.InvocationURI, "/actions/runs/987654321") {
				t.Fatalf("InvocationURI = %q, want run suffix", got.InvocationURI)
			}
		})
	}

	// Verify concurrent reuse of indexedTrustedMaterial & certIdentityCache.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			raw := f.rekorBundleJSON
			if idx%2 == 1 {
				raw = f.bothBundleJSON
			}
			if _, err := VerifyOfflineBundle(raw, f.opts); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent VerifyOfflineBundle failed: %v", err)
	}

	// Verify non-indexed root.TrustedMaterial fallback path matches.
	rawTR, err := root.NewTrustedRootFromJSON(f.trustedRootJSON)
	if err != nil {
		t.Fatalf("NewTrustedRootFromJSON: %v", err)
	}
	fallbackOpts := f.opts
	fallbackOpts.TrustedMaterial = root.TrustedMaterialCollection{rawTR}
	if _, err := VerifyOfflineBundle(f.bothBundleJSON, fallbackOpts); err != nil {
		t.Fatalf("fallback TrustedMaterialCollection failed: %v", err)
	}
}

func TestParseTrustedRootJSONFormatAndErrorParity(t *testing.T) {
	t.Parallel()
	f := newTestSigstoreFixture(t)

	bomSingle := append(append([]byte{0xEF, 0xBB, 0xBF}, ' '), f.trustedRootJSON...)
	singleArr, err := json.Marshal([]json.RawMessage{f.trustedRootJSON})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "single_with_bom", raw: bomSingle},
		{name: "ndjson_multi", raw: f.trustedRootND},
		{name: "array_single", raw: singleArr},
		{name: "array_multi", raw: f.trustedRootArray},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tm, err := ParseTrustedRootJSON(tc.raw)
			if err != nil {
				t.Fatalf("ParseTrustedRootJSON(%s): %v", tc.name, err)
			}
			opts := f.opts
			opts.TrustedMaterial = tm
			if _, err := VerifyOfflineBundle(f.bothBundleJSON, opts); err != nil {
				t.Fatalf("VerifyOfflineBundle with %s trusted root: %v", tc.name, err)
			}
		})
	}

	pemHeader := "-----" + "BEGIN CERTIFICATE" + "-----\nZmFrZQ=="
	for _, tc := range []struct {
		name    string
		raw     []byte
		wantErr string
	}{
		{name: "empty", raw: []byte("  \n\t "), wantErr: "empty"},
		{name: "bare_pem", raw: []byte(pemHeader), wantErr: "bare PEM"},
		{name: "trailing_comma_array", raw: []byte("[{},]"), wantErr: "decode Sigstore trusted root JSON"},
		{name: "malformed_ndjson", raw: []byte("{}{bad"), wantErr: "decode Sigstore trusted root JSON"},
		{name: "non_object_scalar", raw: []byte("123"), wantErr: "parse Sigstore trusted root document[0]"},
		{name: "empty_array", raw: []byte("[]"), wantErr: "contains no documents"},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseTrustedRootJSON(tc.raw)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseTrustedRootJSON(%s) err = %v, want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestVerifyOfflineBundleFailClosedSecurityParity(t *testing.T) {
	t.Parallel()
	f := newTestSigstoreFixture(t)

	tamperJSON := func(src json.RawMessage, mutate func(map[string]any)) json.RawMessage {
		var m map[string]any
		if err := json.Unmarshal(src, &m); err != nil {
			t.Fatal(err)
		}
		mutate(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	tamperedSig := tamperJSON(f.tsaBundleJSON, func(m map[string]any) {
		env := m["dsseEnvelope"].(map[string]any)
		sigs := env["signatures"].([]any)
		sigMap := sigs[0].(map[string]any)
		rawSig, _ := base64.StdEncoding.DecodeString(sigMap["sig"].(string))
		rawSig[len(rawSig)-1] ^= 0xFF
		sigMap["sig"] = base64.StdEncoding.EncodeToString(rawSig)
	})

	tamperedCheckpoint := tamperJSON(f.rekorBundleJSON, func(m map[string]any) {
		vm := m["verificationMaterial"].(map[string]any)
		entry := vm["tlogEntries"].([]any)[0].(map[string]any)
		ip := entry["inclusionProof"].(map[string]any)
		cp := ip["checkpoint"].(map[string]any)
		cp["envelope"] = strings.Replace(cp["envelope"].(string), "\n4\n", "\n5\n", 1)
	})

	tamperedProofHash := tamperJSON(f.rekorBundleJSON, func(m map[string]any) {
		vm := m["verificationMaterial"].(map[string]any)
		entry := vm["tlogEntries"].([]any)[0].(map[string]any)
		ip := entry["inclusionProof"].(map[string]any)
		hashes := ip["hashes"].([]any)
		h, _ := base64.StdEncoding.DecodeString(hashes[0].(string))
		h[0] ^= 0x01
		hashes[0] = base64.StdEncoding.EncodeToString(h)
	})

	tamperedTSA := tamperJSON(f.tsaBundleJSON, func(m map[string]any) {
		vm := m["verificationMaterial"].(map[string]any)
		tsData := vm["timestampVerificationData"].(map[string]any)
		tsList := tsData["rfc3161Timestamps"].([]any)
		tsMap := tsList[0].(map[string]any)
		rawTS, _ := base64.StdEncoding.DecodeString(tsMap["signedTimestamp"].(string))
		rawTS[len(rawTS)-1] ^= 0xFF
		tsMap["signedTimestamp"] = base64.StdEncoding.EncodeToString(rawTS)
	})

	wrongPayloadType := tamperJSON(f.tsaBundleJSON, func(m map[string]any) {
		env := m["dsseEnvelope"].(map[string]any)
		env["payloadType"] = "application/json"
	})

	_, expiredBundle, _, _ := f.buildBundles(t, f.now.Add(-72*time.Hour), f.opts)

	cases := []struct {
		name   string
		bundle json.RawMessage
		mutate func(*BundleOptions)
	}{
		{name: "empty_bundle", bundle: nil},
		{name: "malformed_json", bundle: json.RawMessage(`{bad`)},
		{name: "missing_issuer", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedIssuer = "  " }},
		{name: "wrong_issuer", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedIssuer = "https://evil.example" }},
		{name: "wrong_repo", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedRepo = "Evil/Repo" }},
		{name: "wrong_workflow", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedSignerWorkflow = "Evil/Repo/.github/workflows/ci.yml" }},
		{name: "wrong_digest", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedDigest = "sha256:" + strings.Repeat("f", 64) }},
		{name: "wrong_source_sha", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedSourceSHA = strings.Repeat("0", 40) }},
		{name: "wrong_source_ref", bundle: f.tsaBundleJSON, mutate: func(o *BundleOptions) { o.ExpectedSourceRef = "refs/tags/v9.9.9" }},
		{name: "tampered_signature", bundle: tamperedSig},
		{name: "tampered_rekor_checkpoint", bundle: tamperedCheckpoint},
		{name: "tampered_rekor_proof_hash", bundle: tamperedProofHash},
		{name: "tampered_tsa_token", bundle: tamperedTSA},
		{name: "wrong_dsse_payload_type", bundle: wrongPayloadType},
		{name: "expired_certificate", bundle: expiredBundle},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := f.opts
			if tc.mutate != nil {
				tc.mutate(&opts)
			}
			if _, err := VerifyOfflineBundle(tc.bundle, opts); err == nil {
				t.Fatalf("expected fail-closed rejection for %s", tc.name)
			}
		})
	}
}

func TestDecodeFulcioExtensionStringAndDigestParity(t *testing.T) {
	t.Parallel()
	long150 := strings.Repeat("a", 150)
	long300 := strings.Repeat("b", 300)

	samples := [][]byte{
		nil,
		{},
		[]byte("raw-unwrapped-value"),
		{asn1.TagUTF8String, 0x02, 0xFF, 0xFE},
		{asn1.TagIA5String, 0x02, 'a', 0x80},
		{asn1.TagPrintableString, 0x02, 'a', '!'},
	}
	for _, s := range []string{"", "https://token.actions.githubusercontent.com", long150, long300} {
		b, err := asn1.MarshalWithParams(s, "utf8")
		if err != nil {
			t.Fatal(err)
		}
		samples = append(samples, b)
	}
	for _, tagParam := range []string{"ia5", "printable"} {
		b, err := asn1.MarshalWithParams("https://example.test/ok", tagParam)
		if err == nil {
			samples = append(samples, b)
		}
	}

	for i, raw := range samples {
		got := decodeFulcioExtensionString(raw)
		want := referenceDecodeFulcioExtensionString(raw)
		if got != want {
			t.Fatalf("sample[%d]: decodeFulcioExtensionString = %q, want %q", i, got, want)
		}
	}

	// Verify uppercase/whitespace decodeSHA256DigestBytes parity.
	upper := "  SHA256:" + strings.Repeat("AbCdEf01", 8) + " \n"
	gotBytes, err := decodeSHA256DigestBytes(upper)
	if err != nil {
		t.Fatalf("decodeSHA256DigestBytes(upper): %v", err)
	}
	wantBytes, _ := hex.DecodeString(strings.Repeat("abcdef01", 8))
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("decodeSHA256DigestBytes mismatch: got %x, want %x", gotBytes, wantBytes)
	}
	if IsValidSHA256Digest(upper) {
		t.Fatal("IsValidSHA256Digest must require canonical lowercase sha256:<64-hex>")
	}
}

func referenceDecodeFulcioExtensionString(raw []byte) string {
	var s string
	if rest, err := asn1.Unmarshal(raw, &s); err == nil && len(rest) == 0 {
		return s
	}
	return string(raw)
}
