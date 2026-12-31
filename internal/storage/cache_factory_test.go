package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type stubCacheCredResolver struct {
	creds    CacheStoreCredentials
	rotation atomic.Int64
	calls    atomic.Int32
	err      error
}

func (s *stubCacheCredResolver) ResolveCacheStoreCredentials(_ context.Context, _ string) (CacheStoreCredentials, int64, error) {
	s.calls.Add(1)
	if s.err != nil {
		return CacheStoreCredentials{}, 0, s.err
	}
	return s.creds, s.rotation.Load(), nil
}

func TestParseCacheStoreCredentials(t *testing.T) {
	t.Parallel()
	creds, err := ParseCacheStoreCredentials([]byte(`{"access_key_id":"AKIA1","secret_access_key":"SECRET1","region":"eu-west-1"}`))
	if err != nil {
		t.Fatalf("ParseCacheStoreCredentials: %v", err)
	}
	if creds.AccessKeyID != "AKIA1" || creds.SecretAccessKey != "SECRET1" || creds.Region != "eu-west-1" {
		t.Fatalf("unexpected creds: %+v", creds)
	}
	if _, err := ParseCacheStoreCredentials([]byte(`{}`)); err == nil {
		t.Fatal("missing credentials must fail")
	}
	if _, err := ParseCacheStoreCredentials([]byte(`not-json`)); err == nil {
		t.Fatal("invalid JSON must fail")
	}
}

func TestCacheStorePresignerFactoryDirectSigV4AndCaching(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	resolver := &stubCacheCredResolver{
		creds: CacheStoreCredentials{
			AccessKeyID:     "AKIAEXAMPLE",
			SecretAccessKey: "SECRETEXAMPLE",
			Region:          "eu-central-1",
		},
	}
	resolver.rotation.Store(1)
	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	factory, err := NewCacheStorePresignerFactory(CacheStoreFactoryConfig{
		Resolver: resolver,
		Clock:    func() time.Time { return fixedNow },
		Version:  "test",
	})
	if err != nil {
		t.Fatalf("NewCacheStorePresignerFactory: %v", err)
	}

	spec := CacheStoreSpec{
		ID:            "csh_01KE5Q86002G7PT7N53C4F5A0S",
		Revision:      1,
		Endpoint:      "https://s3.internal.example",
		Bucket:        "orchestra-cache",
		SecretRef:     "sec_01KE5Q86002G7PT7N53C4F5A0S",
		PresignTTL:    5 * time.Minute,
		PartSizeBytes: 5 * 1024 * 1024,
		Namespaces:    NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	}

	p1, err := factory.ForStore(ctx, spec)
	if err != nil {
		t.Fatalf("ForStore 1: %v", err)
	}
	p2, err := factory.ForStore(ctx, spec)
	if err != nil {
		t.Fatalf("ForStore 2: %v", err)
	}
	if p1 != p2 {
		t.Fatal("expected cached presigner instance for identical revision and rotation")
	}

	// Bumping rotation version invalidates cached presigner.
	resolver.rotation.Store(2)
	p3, err := factory.ForStore(ctx, spec)
	if err != nil {
		t.Fatalf("ForStore after rotation: %v", err)
	}
	if p3 == p1 {
		t.Fatal("expected new presigner instance after secret rotation")
	}

	// Mint GET and PUT URLs for trusted scope.
	items, err := p3.PresignBatch(ctx, ScopeTrusted, "tenant-a", "att_1", []CachePresignItem{
		{Key: "gocache/v1/actions/deadbeef.json", Method: http.MethodGet},
		{Key: "gocache/v1/outputs/cafebabe", Method: http.MethodPut, Conditions: PutConditions{SHA256Hex: strings.Repeat("a", 64), ContentLength: 128, HasContentLength: true}},
	})
	if err != nil {
		t.Fatalf("PresignBatch: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("items=%d, want 2", len(items))
	}
	if !strings.HasPrefix(items[0].StorageKey, "trusted/tenant-a/") {
		t.Fatalf("storage key=%q, want trusted/tenant-a/ prefix", items[0].StorageKey)
	}
	u, err := url.Parse(items[1].URL)
	if err != nil {
		t.Fatalf("parse presigned URL: %v", err)
	}
	if u.Query().Get("X-Amz-Signature") == "" {
		t.Fatalf("missing SigV4 signature in %q", items[1].URL)
	}

	// Disjoint untrusted scope must land under untrusted/ prefix.
	untrustedItems, err := p3.PresignBatch(ctx, ScopeUntrusted, "tenant-a", "att_2", []CachePresignItem{
		{Key: "gocache/v1/actions/deadbeef.json", Method: http.MethodGet},
	})
	if err != nil {
		t.Fatalf("PresignBatch untrusted: %v", err)
	}
	if !strings.HasPrefix(untrustedItems[0].StorageKey, "untrusted/tenant-a/") {
		t.Fatalf("untrusted storage key=%q, want untrusted/tenant-a/", untrustedItems[0].StorageKey)
	}

	// Path traversal must be rejected by Guard.
	if _, err := p3.PresignBatch(ctx, ScopeTrusted, "tenant-a", "att_1", []CachePresignItem{
		{Key: "../untrusted/escape", Method: http.MethodGet},
	}); err == nil {
		t.Fatal("path traversal key must be rejected")
	}

	// Overlapping namespace policy must be rejected.
	badSpec := spec
	badSpec.Revision = 2
	badSpec.Namespaces = NamespacePolicy{Trusted: "shared/", Untrusted: "shared/sub/"}
	if _, err := factory.ForStore(ctx, badSpec); err == nil {
		t.Fatal("overlapping trusted/untrusted namespaces must be rejected")
	}
}

func TestCacheStorePresignerFactorySTSAndErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIAEXAMPLE</AccessKeyId>
      <SecretAccessKey>STSSECRET</SecretAccessKey>
      <SessionToken>STSTOKEN</SessionToken>
      <Expiration>2026-12-31T13:00:00Z</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`))
	}))
	defer stsServer.Close()

	rawCreds, _ := json.Marshal(CacheStoreCredentials{
		AccessKeyID:     "AKIASTS",
		SecretAccessKey: "SECRETSTS",
		STSRoleARN:      "arn:aws:iam::123456789012:role/cache-presigner",
		STSEndpoint:     stsServer.URL,
		Region:          "eu-central-1",
	})
	creds, err := ParseCacheStoreCredentials(rawCreds)
	if err != nil {
		t.Fatalf("ParseCacheStoreCredentials STS: %v", err)
	}
	resolver := &stubCacheCredResolver{creds: creds}
	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	factory, err := NewCacheStorePresignerFactory(CacheStoreFactoryConfig{
		Resolver:         resolver,
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 65536,
		Clock:            func() time.Time { return fixedNow },
		Version:          "test",
	})
	if err != nil {
		t.Fatalf("NewCacheStorePresignerFactory: %v", err)
	}
	p, err := factory.ForStore(ctx, CacheStoreSpec{
		ID:            "csh_01KE5Q86002G7PT7N53C4F5A0S",
		Revision:      1,
		Endpoint:      "https://s3.internal.example",
		Bucket:        "orchestra-cache",
		SecretRef:     "sec_01KE5Q86002G7PT7N53C4F5A0S",
		PresignTTL:    5 * time.Minute,
		PartSizeBytes: 5 * 1024 * 1024,
		Namespaces:    NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	})
	if err != nil {
		t.Fatalf("ForStore STS: %v", err)
	}
	items, err := p.PresignBatch(ctx, ScopeTrusted, "tenant-a", "att_1", []CachePresignItem{
		{Key: "gocache/v1/actions/abcd.json", Method: http.MethodGet},
	})
	if err != nil {
		t.Fatalf("PresignBatch STS: %v", err)
	}
	if !strings.Contains(items[0].URL, "X-Amz-Security-Token=STSTOKEN") {
		t.Fatalf("expected STS session token in presigned URL, got %q", items[0].URL)
	}

	// Resolver error propagates cleanly.
	errFactory, _ := NewCacheStorePresignerFactory(CacheStoreFactoryConfig{
		Resolver: &stubCacheCredResolver{err: errors.New("secret denied")},
		Version:  "test",
	})
	if _, err := errFactory.ForStore(ctx, CacheStoreSpec{
		ID: "csh_1", Endpoint: "https://s3.internal.example", Bucket: "b", SecretRef: "sec_1",
		PresignTTL: time.Minute, Namespaces: NamespacePolicy{Trusted: "t/", Untrusted: "u/"},
	}); err == nil {
		t.Fatal("expected error from failing resolver")
	}
}
