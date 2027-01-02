package storage

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func benchSyntheticCreds(exp time.Time) aws.Credentials {
	return aws.Credentials{
		AccessKeyID:     strings.Join([]string{"ASIA", "BENCH", "000000000001"}, ""),
		SecretAccessKey: strings.Join([]string{"bench", "-", "secret", "-", "material", "+/0123456789="}, ""),
		SessionToken:    strings.Join([]string{"FwoGZXIvYXdz", "EBYaD", "BenchSessionToken+With/Special=Chars", strings.Repeat("AbCdEf0123456789+/", 12)}, ""),
		CanExpire:       true,
		Expires:         exp,
	}
}

func BenchmarkPresignS3URLGet(b *testing.B) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	cfg, err := newS3PresignConfig("https://s3.local:9000", "chef-artifacts", "eu-west-1", 5*time.Minute, true)
	if err != nil {
		b.Fatal(err)
	}
	creds := benchSyntheticCreds(now.Add(time.Hour))
	dateStamp := now.Format(sigV4DateFormat)
	signingKey := deriveS3SigningKey(creds.SecretAccessKey, dateStamp, cfg.region)
	resolvedKey := "trusted/tenant-alpha/gocache/v1/action/0123456789abcdef0123456789abcdef"

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		u, _, err := presignS3URLWithConditions(cfg, creds, "", "", dateStamp, signingKey, resolvedKey, http.MethodGet, now, PutConditions{})
		if err != nil || u == "" {
			b.Fatalf("presign failed: %v", err)
		}
	}
}

func BenchmarkPresignS3URLPutWithConditions(b *testing.B) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	cfg, err := newS3PresignConfig("https://s3.local:9000", "chef-artifacts", "eu-west-1", 5*time.Minute, true)
	if err != nil {
		b.Fatal(err)
	}
	creds := benchSyntheticCreds(now.Add(time.Hour))
	dateStamp := now.Format(sigV4DateFormat)
	signingKey := deriveS3SigningKey(creds.SecretAccessKey, dateStamp, cfg.region)
	resolvedKey := "untrusted/tenant-alpha/logs/build-20261229-artifact.tar.gz"
	sum := sha256.Sum256([]byte("benchmark-artifact-payload"))
	cond := PutConditions{
		SHA256Hex:        hex.EncodeToString(sum[:]),
		ContentLength:    4096,
		HasContentLength: true,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		u, hdrs, err := presignS3URLWithConditions(cfg, creds, "", "", dateStamp, signingKey, resolvedKey, http.MethodPut, now, cond)
		if err != nil || u == "" || len(hdrs) != 2 {
			b.Fatalf("presign failed: %v", err)
		}
	}
}

func BenchmarkPresignS3URLMidnightMiss(b *testing.B) {
	now := time.Date(2026, 12, 30, 0, 0, 10, 0, time.UTC)
	cfg, err := newS3PresignConfig("https://s3.local:9000", "chef-artifacts", "eu-west-1", 5*time.Minute, true)
	if err != nil {
		b.Fatal(err)
	}
	creds := benchSyntheticCreds(now.Add(time.Hour))
	staleDate := "20261229"
	staleKey := deriveS3SigningKey(creds.SecretAccessKey, staleDate, cfg.region)
	resolvedKey := "trusted/tenant-alpha/dist/release-v1.2.3.tar.gz"

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		u, _, err := presignS3URLWithConditions(cfg, creds, "", "", staleDate, staleKey, resolvedKey, http.MethodPut, now, PutConditions{})
		if err != nil || u == "" {
			b.Fatalf("presign failed: %v", err)
		}
	}
}

func BenchmarkAppendEscapedS3URI_Clean(b *testing.B) {
	input := "trusted/tenant-alpha/gocache/v1/action/0123456789abcdef0123456789abcdef.tar.gz"
	var buf [256]byte

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := appendEscapedS3URI(buf[:0], input, false)
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

func BenchmarkAppendEscapedS3URI_Special(b *testing.B) {
	input := "special/a b+c%20d~e_f-g.h/café&x=1?y#z/out[0] (final).tar.gz"
	var buf [256]byte

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := appendEscapedS3URI(buf[:0], input, false)
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
}

func BenchmarkDeriveS3SigningKey(b *testing.B) {
	secret := strings.Join([]string{"bench", "-", "secret", "-", "derive", "-", "key", "0123456789"}, "")
	dateStamp := "20261229"
	region := "eu-west-1"

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		k := deriveS3SigningKey(secret, dateStamp, region)
		if k[0] == 0 && k[1] == 0 && k[2] == 0 && k[3] == 0 {
			b.Fatal("unexpected zero key")
		}
	}
}

func BenchmarkBuildS3ObjectURL(b *testing.B) {
	cfg, err := newS3PresignConfig("https://s3.local:9000", "chef-artifacts", "eu-west-1", 5*time.Minute, true)
	if err != nil {
		b.Fatal(err)
	}
	resolvedKey := "trusted/tenant-alpha/gocache/v1/action/0123456789abcdef0123456789abcdef"

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		u := buildS3ObjectURL(cfg, resolvedKey)
		if len(u) == 0 {
			b.Fatal("empty url")
		}
	}
}

func BenchmarkGuardResolve(b *testing.B) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "cache/trusted", Untrusted: "cache/untrusted"})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resolved, err := guard.Resolve(ScopeTrusted, "tnt_01JTESTTENANT0001", "gocache/v1/action/0123456789abcdef0123456789abcdef")
		if err != nil || resolved == "" {
			b.Fatalf("Resolve failed: %v", err)
		}
	}
}

func BenchmarkGuardAuthorize(b *testing.B) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "cache/trusted", Untrusted: "cache/untrusted"})
	if err != nil {
		b.Fatal(err)
	}
	objectKey, err := guard.Resolve(ScopeTrusted, "tnt_01JTESTTENANT0001", "gocache/v1/action/0123456789abcdef0123456789abcdef")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := guard.Authorize(ScopeTrusted, "tnt_01JTESTTENANT0001", objectKey); err != nil {
			b.Fatalf("Authorize failed: %v", err)
		}
	}
}

func BenchmarkValidateObjectPath(b *testing.B) {
	path := "gocache/v1/action/0123456789abcdef/sub-dir/artifact-build-output.tar.gz"

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateObjectPath(path); err != nil {
			b.Fatalf("ValidateObjectPath failed: %v", err)
		}
	}
}

func BenchmarkBuildPrefixSessionPolicy(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		policy, err := BuildPrefixSessionPolicy("chef-artifacts", "cache/trusted/tnt_01JTESTTENANT0001/", "s3:PutObject")
		if err != nil || policy == "" {
			b.Fatalf("BuildPrefixSessionPolicy failed: %v", err)
		}
	}
}

func BenchmarkSanitizeSessionName(b *testing.B) {
	key := stsCacheKey{
		scope:  ScopeUntrusted,
		tenant: "tnt_01JTESTTENANT0001",
		action: "s3:PutObject",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		name := sanitizeSessionName(key)
		if name == "" {
			b.Fatal("empty session name")
		}
	}
}

func BenchmarkParseHeadObjectMetadata(b *testing.B) {
	sum := sha256.Sum256([]byte("head-object-bench-payload"))
	resp := &http.Response{
		Header: http.Header{
			"Content-Length":        {"1048576"},
			"X-Amz-Checksum-Sha256": {base64.StdEncoding.EncodeToString(sum[:])},
		},
		ContentLength: 1048576,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		meta, err := parseHeadObjectMetadata(resp)
		if err != nil || !meta.HasContentLength || meta.SHA256Hex == "" {
			b.Fatalf("parseHeadObjectMetadata failed: %v", err)
		}
	}
}

func BenchmarkCacheFactoryPresignCacheObject(b *testing.B) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	rawCreds, err := json.Marshal(CacheStoreCredentials{
		AccessKeyID:     strings.Join([]string{"AKIA", "CACHE", "BENCH0001"}, ""),
		SecretAccessKey: strings.Join([]string{"cache", "-", "bench", "-", "secret", "-", "material"}, ""),
		Region:          "eu-west-1",
		UsePathStyle:    true,
	})
	if err != nil {
		b.Fatal(err)
	}
	resolver := &stubCacheSecretResolver{
		fn: func(_ context.Context, _ string) ([]byte, error) {
			return rawCreds, nil
		},
	}
	factory, err := NewCachePresignerFactory(CachePresignerFactoryConfig{
		Resolver:         resolver,
		DefaultRegion:    "eu-west-1",
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 64 * 1024,
		Version:          "0.1.0-bench",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		b.Fatal(err)
	}
	spec := CacheStoreSpec{
		ID:          "csh_01JTESTSTORE00000000000001",
		Revision:    1,
		Endpoint:    "https://cache.example.test",
		Bucket:      "go-cache",
		SecretRefID: "sec_01JTESTSECRET0000000000001",
		PresignTTL:  5 * time.Minute,
		Namespaces:  NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}
	ctx := context.Background()

	// Warm factory + STS cache once.
	if _, err := factory.PresignCacheObject(ctx, spec, ScopeTrusted, "tnt_01JTESTTENANT0001", "att_0", "gocache/v1/action/abcd", http.MethodGet, PutConditions{}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := factory.PresignCacheObject(ctx, spec, ScopeTrusted, "tnt_01JTESTTENANT0001", "att_1", "gocache/v1/action/0123456789abcdef", http.MethodGet, PutConditions{})
		if err != nil || res.URL == "" {
			b.Fatalf("PresignCacheObject failed: %v", err)
		}
	}
}
