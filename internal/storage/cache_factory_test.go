package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

type stubCacheSecretResolver struct {
	calls atomic.Int64
	fn    func(ctx context.Context, refID string) ([]byte, error)
}

func (s *stubCacheSecretResolver) ResolveCacheSecret(ctx context.Context, refID string) ([]byte, error) {
	s.calls.Add(1)
	return s.fn(ctx, refID)
}

type cacheStubSTSAssumer struct {
	calls atomic.Int64
	last  STSAssumeRoleInput
}

func (s *cacheStubSTSAssumer) AssumeRole(_ context.Context, in STSAssumeRoleInput) (aws.Credentials, error) {
	s.calls.Add(1)
	s.last = in
	return aws.Credentials{
		AccessKeyID:     "ASIATESTTEMPKEY",
		SecretAccessKey: "temp-secret-key",
		SessionToken:    "temp-session-token",
		CanExpire:       true,
		Expires:         time.Date(2026, 12, 31, 1, 0, 0, 0, time.UTC),
	}, nil
}

func TestCachePresignerFactoryDirectAndRevisionInvalidation(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	resolver := &stubCacheSecretResolver{
		fn: func(_ context.Context, refID string) ([]byte, error) {
			return json.Marshal(CacheStoreCredentials{
				AccessKeyID:     "AKIA-" + refID,
				SecretAccessKey: "secret-key-material",
				Region:          "auto",
				UsePathStyle:    true,
			})
		},
	}
	factory, err := NewCachePresignerFactory(CachePresignerFactoryConfig{
		Resolver:         resolver,
		DefaultRegion:    "us-east-1",
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 64 * 1024,
		Version:          "0.1.0-test",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCachePresignerFactory: %v", err)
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
	url1, err := factory.PresignCacheObject(context.Background(), spec, ScopeTrusted, "tenant-a", "att_1", "gocache/v1/action/abcd", http.MethodGet, PutConditions{})
	if err != nil {
		t.Fatalf("PresignCacheObject trusted: %v", err)
	}
	if !strings.HasPrefix(url1.Key, "trusted/tenant-a/") {
		t.Fatalf("expected trusted prefix, got %q", url1.Key)
	}
	if !strings.Contains(url1.URL, "X-Amz-Signature=") {
		t.Fatalf("expected SigV4 signed URL, got %q", url1.URL)
	}

	// Same revision, settings, and secret payload should reuse cached presigner instance.
	p1, err := factory.presignerFor(context.Background(), spec)
	if err != nil {
		t.Fatalf("presignerFor 1: %v", err)
	}
	url2, err := factory.PresignCacheObject(context.Background(), spec, ScopeUntrusted, "tenant-a", "att_2", "gocache/v1/action/abcd", http.MethodPut, PutConditions{})
	if err != nil {
		t.Fatalf("PresignCacheObject untrusted: %v", err)
	}
	if !strings.HasPrefix(url2.Key, "untrusted/tenant-a/") {
		t.Fatalf("expected untrusted prefix, got %q", url2.Key)
	}
	if url1.Key == url2.Key {
		t.Fatalf("trusted and untrusted cache keys must be disjoint: %q", url1.Key)
	}
	p2, err := factory.presignerFor(context.Background(), spec)
	if err != nil {
		t.Fatalf("presignerFor 2: %v", err)
	}
	if p1 != p2 {
		t.Fatalf("expected unchanged spec and secret to reuse cached presigner")
	}

	// Bumping revision must invalidate cached presigner.
	spec.Revision = 2
	p3, err := factory.presignerFor(context.Background(), spec)
	if err != nil {
		t.Fatalf("presignerFor rev 2: %v", err)
	}
	if p3 == p2 {
		t.Fatalf("expected revision bump to rebuild cached presigner")
	}

	// Path traversal and invalid tenant must fail closed.
	if _, err := factory.PresignCacheObject(context.Background(), spec, ScopeTrusted, "tenant-a", "att_3", "../other-tenant/secret", http.MethodGet, PutConditions{}); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("expected ErrInvalidPresignInput for traversal, got %v", err)
	}
}

func TestCachePresignerFactoryInvalidatesOnSecretRotationAndSettingEdits(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	var secretVersion atomic.Int64
	secretVersion.Store(1)
	resolver := &stubCacheSecretResolver{
		fn: func(_ context.Context, _ string) ([]byte, error) {
			suffix := "v1"
			if secretVersion.Load() > 1 {
				suffix = "v2"
			}
			return json.Marshal(CacheStoreCredentials{
				AccessKeyID:     "AKIA-" + suffix,
				SecretAccessKey: "secret-" + suffix,
				Region:          "auto",
				UsePathStyle:    true,
			})
		},
	}
	factory, err := NewCachePresignerFactory(CachePresignerFactoryConfig{
		Resolver:         resolver,
		DefaultRegion:    "us-east-1",
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 64 * 1024,
		Version:          "0.1.0-test",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCachePresignerFactory: %v", err)
	}
	base := CacheStoreSpec{
		ID:          "csh_01JTESTSTORE00000000000009",
		Revision:    1,
		Endpoint:    "https://cache-a.example.test",
		Bucket:      "bucket-a",
		SecretRefID: "sec_01JTESTSECRET0000000000009",
		PresignTTL:  5 * time.Minute,
		Namespaces:  NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}

	p0, err := factory.presignerFor(context.Background(), base)
	if err != nil {
		t.Fatalf("presignerFor initial: %v", err)
	}

	// Secret rotation without revision bump must invalidate immediately.
	secretVersion.Store(2)
	pRotated, err := factory.presignerFor(context.Background(), base)
	if err != nil {
		t.Fatalf("presignerFor rotated: %v", err)
	}
	if pRotated == p0 {
		t.Fatal("expected secret rotation without revision bump to invalidate cached presigner")
	}
	uRot, err := factory.PresignCacheObject(context.Background(), base, ScopeTrusted, "t1", "att_1", "gocache/v1/action/abcd", http.MethodGet, PutConditions{})
	if err != nil || !strings.Contains(uRot.URL, "AKIA-v2") {
		t.Fatalf("expected rotated access key in presigned URL, err=%v url=%q", err, uRot.URL)
	}

	// Settings edits without revision bump must also invalidate immediately.
	variants := []struct {
		name   string
		mutate func(*CacheStoreSpec)
	}{
		{"endpoint", func(s *CacheStoreSpec) { s.Endpoint = "https://cache-b.example.test" }},
		{"bucket", func(s *CacheStoreSpec) { s.Bucket = "bucket-b" }},
		{"presign_ttl", func(s *CacheStoreSpec) { s.PresignTTL = 10 * time.Minute }},
		{"namespace_policy", func(s *CacheStoreSpec) { s.Namespaces.Trusted = "prod-trusted/" }},
	}
	prev := pRotated
	cur := base
	for _, tc := range variants {
		tc.mutate(&cur)
		next, err := factory.presignerFor(context.Background(), cur)
		if err != nil {
			t.Fatalf("presignerFor %s: %v", tc.name, err)
		}
		if next == prev {
			t.Fatalf("expected %s change without revision bump to invalidate cached presigner", tc.name)
		}
		prev = next
	}
}

func TestCachePresignerFactorySTSMode(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	assumer := &cacheStubSTSAssumer{}
	resolver := &stubCacheSecretResolver{
		fn: func(_ context.Context, _ string) ([]byte, error) {
			return json.Marshal(CacheStoreCredentials{
				AccessKeyID:     "AKIA-BASE",
				SecretAccessKey: "base-secret",
				Region:          "eu-west-1",
				STSEndpoint:     "https://sts.example.test",
				STSRoleARN:      "arn:aws:iam::123456789012:role/cache-signer",
			})
		},
	}
	factory, err := NewCachePresignerFactory(CachePresignerFactoryConfig{
		Resolver:         resolver,
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 64 * 1024,
		Version:          "0.1.0-test",
		AssumerFactory:   func(_ CacheStoreCredentials) STSAssumer { return assumer },
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCachePresignerFactory: %v", err)
	}
	spec := CacheStoreSpec{
		ID:          "csh_01JTESTSTORE00000000000002",
		Revision:    1,
		Endpoint:    "https://s3.example.test",
		Bucket:      "go-cache",
		SecretRefID: "sec_01JTESTSECRET0000000000002",
		PresignTTL:  5 * time.Minute,
		Namespaces:  NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}
	res, err := factory.PresignCacheObject(context.Background(), spec, ScopeTrusted, "tenant-b", "att_9", "gocache/v1/output/deadbeef", http.MethodPut, PutConditions{})
	if err != nil {
		t.Fatalf("PresignCacheObject STS: %v", err)
	}
	if assumer.calls.Load() != 1 {
		t.Fatalf("expected 1 STS AssumeRole call, got %d", assumer.calls.Load())
	}
	if !strings.Contains(res.URL, "X-Amz-Security-Token=temp-session-token") {
		t.Fatalf("expected STS session token in presigned URL, got %q", res.URL)
	}
}
