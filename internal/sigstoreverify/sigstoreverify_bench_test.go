package sigstoreverify

import "testing"

func BenchmarkParseTrustedRootJSONSingle(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tm, err := ParseTrustedRootJSON(f.trustedRootJSON)
		if err != nil || tm == nil {
			b.Fatalf("ParseTrustedRootJSON: %v", err)
		}
	}
}

func BenchmarkParseTrustedRootJSONNDJSON(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tm, err := ParseTrustedRootJSON(f.trustedRootND)
		if err != nil || tm == nil {
			b.Fatalf("ParseTrustedRootJSON(NDJSON): %v", err)
		}
	}
}

func BenchmarkParseTrustedRootJSONArray(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tm, err := ParseTrustedRootJSON(f.trustedRootArray)
		if err != nil || tm == nil {
			b.Fatalf("ParseTrustedRootJSON(Array): %v", err)
		}
	}
}

func BenchmarkVerifyOfflineBundleTSA(b *testing.B) {
	f := newTestSigstoreFixture(b)
	if _, err := VerifyOfflineBundle(f.tsaBundleJSON, f.opts); err != nil {
		b.Fatalf("warmup VerifyOfflineBundle(TSA): %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := VerifyOfflineBundle(f.tsaBundleJSON, f.opts); err != nil {
			b.Fatalf("VerifyOfflineBundle(TSA): %v", err)
		}
	}
}

func BenchmarkVerifyOfflineBundleRekor(b *testing.B) {
	f := newTestSigstoreFixture(b)
	if _, err := VerifyOfflineBundle(f.rekorBundleJSON, f.opts); err != nil {
		b.Fatalf("warmup VerifyOfflineBundle(Rekor): %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := VerifyOfflineBundle(f.rekorBundleJSON, f.opts); err != nil {
			b.Fatalf("VerifyOfflineBundle(Rekor): %v", err)
		}
	}
}

func BenchmarkVerifyOfflineBundleRekorAndTSA(b *testing.B) {
	f := newTestSigstoreFixture(b)
	if _, err := VerifyOfflineBundle(f.bothBundleJSON, f.opts); err != nil {
		b.Fatalf("warmup VerifyOfflineBundle(Rekor+TSA): %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := VerifyOfflineBundle(f.bothBundleJSON, f.opts); err != nil {
			b.Fatalf("VerifyOfflineBundle(Rekor+TSA): %v", err)
		}
	}
}

func BenchmarkVerifyFulcioIdentity(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := verifyFulcioIdentity(f.leafCert, f.opts); err != nil {
			b.Fatalf("verifyFulcioIdentity: %v", err)
		}
	}
}

func BenchmarkFindFulcioExtension(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if got := FindFulcioExtension(f.leafCert.Extensions, OIDFulcioRunInvocationURIV2); got == "" {
			b.Fatal("empty invocation URI")
		}
	}
}

func BenchmarkBuildVerificationPolicy(b *testing.B) {
	f := newTestSigstoreFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := buildVerificationPolicy(f.opts); err != nil {
			b.Fatalf("buildVerificationPolicy: %v", err)
		}
	}
}

func BenchmarkIsValidSHA256Digest(b *testing.B) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	b.ReportAllocs()
	for range b.N {
		if !IsValidSHA256Digest(digest) {
			b.Fatal("expected valid digest")
		}
	}
}

func BenchmarkDecodeSHA256DigestBytes(b *testing.B) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	b.ReportAllocs()
	for range b.N {
		out, err := decodeSHA256DigestBytes(digest)
		if err != nil || len(out) != 32 {
			b.Fatalf("decodeSHA256DigestBytes: %v", err)
		}
	}
}
