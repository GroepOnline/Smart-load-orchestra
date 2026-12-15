package storage

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func testStaticCreds() aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{
			AccessKeyID:     "TESTKEYID00000000001",
			SecretAccessKey: "test-secret-access-key-value-00000000001",
			Source:          "test",
		}, nil
	})
}

func TestPresignerSignsGetAndPutWithNamespaceIsolation(t *testing.T) {
	fixedNow := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	presigner, err := NewPresigner(PresignerConfig{
		Endpoint:     "https://s3.example.test",
		Bucket:       "artifacts-bucket",
		Region:       "us-east-1",
		Credentials:  testStaticCreds(),
		Namespaces:   NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		UsePathStyle: true,
		Version:      "1.0.0",
		Clock:        func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	for _, method := range []string{http.MethodGet, http.MethodPut} {
		out, err := presigner.Presign(context.Background(), ScopeTrusted, "tenant-a", "job_1/att_1/build/out.tar.gz", method, 2*time.Minute)
		if err != nil {
			t.Fatalf("Presign %s: %v", method, err)
		}
		if out.Key != "trusted/tenant-a/job_1/att_1/build/out.tar.gz" {
			t.Fatalf("key = %q", out.Key)
		}
		if !out.ExpiresAt.Equal(fixedNow.Add(2 * time.Minute)) {
			t.Fatalf("expires_at = %s, want %s", out.ExpiresAt, fixedNow.Add(2*time.Minute))
		}
		parsed, err := url.Parse(out.URL)
		if err != nil {
			t.Fatalf("parse signed URL: %v", err)
		}
		if parsed.Path != "/artifacts-bucket/trusted/tenant-a/job_1/att_1/build/out.tar.gz" {
			t.Fatalf("signed path = %q", parsed.Path)
		}
		q := parsed.Query()
		if q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" || q.Get("X-Amz-Signature") == "" || q.Get("X-Amz-Expires") != "120" {
			t.Fatalf("missing SigV4 query parameters: %s", out.URL)
		}
	}
}

func TestPresignerRejectsInvalidInputsAndTraversal(t *testing.T) {
	presigner, err := NewPresigner(PresignerConfig{
		Endpoint:     "https://s3.example.test",
		Bucket:       "artifacts-bucket",
		Region:       "us-east-1",
		Credentials:  testStaticCreds(),
		Namespaces:   NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		UsePathStyle: true,
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	cases := []struct {
		name   string
		scope  Scope
		tenant string
		key    string
		method string
		ttl    time.Duration
	}{
		{"traversal", ScopeTrusted, "tenant-a", "job_1/att_1/../secret", http.MethodGet, time.Minute},
		{"empty key", ScopeTrusted, "tenant-a", "", http.MethodGet, time.Minute},
		{"nul byte", ScopeTrusted, "tenant-a", "job_1/att_1/a\x00b", http.MethodPut, time.Minute},
		{"control char", ScopeTrusted, "tenant-a", "job_1/att_1/a\nb", http.MethodPut, time.Minute},
		{"invalid method", ScopeTrusted, "tenant-a", "job_1/att_1/out.bin", http.MethodDelete, time.Minute},
		{"non-positive ttl", ScopeTrusted, "tenant-a", "job_1/att_1/out.bin", http.MethodGet, 0},
		{"unknown scope", Scope("other"), "tenant-a", "job_1/att_1/out.bin", http.MethodGet, time.Minute},
		{"bad tenant", ScopeUntrusted, "../other", "job_1/att_1/out.bin", http.MethodGet, time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := presigner.Presign(context.Background(), tc.scope, tc.tenant, tc.key, tc.method, tc.ttl); !errors.Is(err, ErrInvalidPresignInput) {
				t.Fatalf("got err = %v, want ErrInvalidPresignInput", err)
			}
		})
	}
}

func TestNewPresignerValidation(t *testing.T) {
	valid := PresignerConfig{
		Endpoint:    "https://s3.example.test",
		Bucket:      "bucket",
		Region:      "us-east-1",
		Credentials: testStaticCreds(),
		Namespaces:  NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		Version:     "1.0.0",
	}
	cases := []struct {
		name   string
		mutate func(*PresignerConfig)
	}{
		{"bad endpoint", func(c *PresignerConfig) { c.Endpoint = "ftp://example.test" }},
		{"empty bucket", func(c *PresignerConfig) { c.Bucket = "" }},
		{"empty region", func(c *PresignerConfig) { c.Region = "" }},
		{"nil credentials", func(c *PresignerConfig) { c.Credentials = nil }},
		{"empty version", func(c *PresignerConfig) { c.Version = "" }},
		{"overlapping namespaces", func(c *PresignerConfig) { c.Namespaces = NamespacePolicy{Trusted: "shared", Untrusted: "shared/sub"} }},
		{"bad version header", func(c *PresignerConfig) { c.Version = "1.0\r\n" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := NewPresigner(cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

type failingPresignAPI struct {
	err   error
	empty bool
}

func (f failingPresignAPI) PresignGetObject(context.Context, *s3.GetObjectInput, ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	if f.empty {
		return &v4.PresignedHTTPRequest{}, nil
	}
	return nil, f.err
}

func (f failingPresignAPI) PresignPutObject(context.Context, *s3.PutObjectInput, ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	if f.empty {
		return &v4.PresignedHTTPRequest{}, nil
	}
	return nil, f.err
}

func TestPresignerPropagatesBackendErrors(t *testing.T) {
	guard, err := NewGuard(NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"})
	if err != nil {
		t.Fatal(err)
	}
	pErr := newPresignerWithAPI(failingPresignAPI{err: errors.New("boom")}, guard, "b", nil)
	if _, err := pErr.Presign(context.Background(), ScopeTrusted, "t", "k", http.MethodGet, time.Minute); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("got err = %v", err)
	}
	pEmpty := newPresignerWithAPI(failingPresignAPI{empty: true}, guard, "b", nil)
	if _, err := pEmpty.Presign(context.Background(), ScopeTrusted, "t", "k", http.MethodPut, time.Minute); err == nil || !strings.Contains(err.Error(), "empty URL") {
		t.Fatalf("got err = %v", err)
	}
}

func TestParseStaticCredentials(t *testing.T) {
	provider, err := ParseStaticCredentials([]byte(`{"access_key_id":"AKIA1","secret_access_key":"super-secret","session_token":"tok"}`))
	if err != nil {
		t.Fatalf("ParseStaticCredentials: %v", err)
	}
	creds, err := provider.Retrieve(context.Background())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if creds.AccessKeyID != "AKIA1" || creds.SecretAccessKey != "super-secret" || creds.SessionToken != "tok" {
		t.Fatalf("unexpected credentials: %+v", creds)
	}

	for _, raw := range []string{
		"",
		"{",
		`{"access_key_id":"AKIA1","secret_access_key":"secret"} trailing`,
		`{"access_key_id":"AKIA1","unknown":"x"}`,
		`{"access_key_id":"AKIA1"}`,
		`{"secret_access_key":"only-secret-value"}`,
	} {
		_, err := ParseStaticCredentials([]byte(raw))
		if err == nil {
			t.Fatalf("expected error for %q", raw)
		}
		if strings.Contains(err.Error(), "only-secret-value") || strings.Contains(err.Error(), "secret") && strings.Contains(err.Error(), "AKIA1") {
			t.Fatalf("error leaked secret value: %v", err)
		}
	}
}
