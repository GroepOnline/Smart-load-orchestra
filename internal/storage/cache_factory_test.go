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

	// Same revision should reuse cached presigner without re-resolving secret.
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
	if resolver.calls.Load() != 1 {
		t.Fatalf("expected 1 secret resolution for same revision, got %d", resolver.calls.Load())
	}

	// Bumping revision must invalidate cached presigner and re-resolve secret.
	spec.Revision = 2
	if _, err := factory.PresignCacheObject(context.Background(), spec, ScopeTrusted, "tenant-a", "att_3", "gocache/v1/action/ef01", http.MethodGet, PutConditions{}); err != nil {
		t.Fatalf("PresignCacheObject rev 2: %v", err)
	}
	if resolver.calls.Load() != 2 {
		t.Fatalf("expected 2 secret resolutions after revision bump, got %d", resolver.calls.Load())
	}

	// Path traversal and invalid tenant must fail closed.
	if _, err := factory.PresignCacheObject(context.Background(), spec, ScopeTrusted, "tenant-a", "att_3", "../other-tenant/secret", http.MethodGet, PutConditions{}); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("expected ErrInvalidPresignInput for traversal, got %v", err)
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
