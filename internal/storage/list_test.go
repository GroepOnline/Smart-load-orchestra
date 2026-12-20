package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestBuildPrefixSessionPolicyListBucket(t *testing.T) {
	raw, err := BuildPrefixSessionPolicy("chef-artifacts", "untrusted/tenant-a/attempts/att_01/", "s3:ListBucket")
	if err != nil {
		t.Fatalf("BuildPrefixSessionPolicy: %v", err)
	}
	var doc struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect    string                    `json:"Effect"`
			Action    []string                  `json:"Action"`
			Resource  string                    `json:"Resource"`
			Condition map[string]map[string]any `json:"Condition"`
		} `json:"Statement"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal policy: %v", err)
	}
	if len(doc.Statement) != 1 {
		t.Fatalf("statement count = %d, want 1", len(doc.Statement))
	}
	stmt := doc.Statement[0]
	if stmt.Effect != "Allow" || len(stmt.Action) != 1 || stmt.Action[0] != "s3:ListBucket" {
		t.Fatalf("unexpected statement: %+v", stmt)
	}
	if stmt.Resource != "arn:aws:s3:::chef-artifacts" {
		t.Fatalf("Resource = %q, want arn:aws:s3:::chef-artifacts", stmt.Resource)
	}
	like, ok := stmt.Condition["StringLike"]
	if !ok {
		t.Fatalf("missing StringLike condition: %s", raw)
	}
	prefixes, ok := like["s3:prefix"].([]any)
	if !ok || len(prefixes) != 1 || prefixes[0] != "untrusted/tenant-a/attempts/att_01/*" {
		t.Fatalf("unexpected s3:prefix condition: %s", raw)
	}
}

func TestListAttemptObjectsPaginationAndSTSIsolation(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	var seenQueries []string
	var seenTokens []string

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenQueries = append(seenQueries, r.URL.RawQuery)
		seenTokens = append(seenTokens, r.Header.Get("X-Amz-Security-Token"))
		q := r.URL.Query()
		if q.Get("list-type") != "2" {
			t.Errorf("expected list-type=2, got %q", q.Get("list-type"))
		}
		if q.Get("prefix") != "untrusted/tenant-a/attempts/att_01/" {
			t.Errorf("unexpected prefix %q", q.Get("prefix"))
		}
		w.Header().Set("Content-Type", "application/xml")
		switch q.Get("continuation-token") {
		case "":
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>chef-artifacts</Name>
  <Prefix>untrusted/tenant-a/attempts/att_01/</Prefix>
  <MaxKeys>2</MaxKeys>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok-page-2</NextContinuationToken>
  <Contents>
    <Key>untrusted/tenant-a/attempts/att_01/</Key>
    <LastModified>2026-12-20T11:58:00.000Z</LastModified>
    <ETag>"dirmarker"</ETag>
    <Size>0</Size>
  </Contents>
  <Contents>
    <Key>untrusted/tenant-a/attempts/att_01/dist/app.tar.gz</Key>
    <LastModified>2026-12-20T11:59:00.000Z</LastModified>
    <ETag>"abc123"</ETag>
    <Size>4096</Size>
  </Contents>
</ListBucketResult>`)
		case "tok-page-2":
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>chef-artifacts</Name>
  <Prefix>untrusted/tenant-a/attempts/att_01/</Prefix>
  <MaxKeys>2</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>untrusted/tenant-a/attempts/att_01/reports/junit.xml</Key>
    <LastModified>2026-12-20T12:00:00.000Z</LastModified>
    <ETag>"def456"</ETag>
    <Size>512</Size>
  </Contents>
</ListBucketResult>`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer s3Srv.Close()

	var assumeCalls atomic.Int64
	var lastPolicies []string
	var lastSessionNames []string
	assumer := stubSTSAssumer{fn: func(_ context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
		n := assumeCalls.Add(1)
		lastPolicies = append(lastPolicies, input.Policy)
		lastSessionNames = append(lastSessionNames, input.RoleSessionName)
		return aws.Credentials{
			AccessKeyID:     "ASIATEMP",
			SecretAccessKey: "temp-secret",
			SessionToken:    "list-tok-" + string(rune('0'+n)),
			CanExpire:       true,
			Expires:         now.Add(15 * time.Minute),
		}, nil
	}}

	p, err := NewPresigner(PresignerConfig{
		Endpoint:         s3Srv.URL,
		Bucket:           "chef-artifacts",
		Region:           "eu-west-1",
		STSRoleARN:       "arn:aws:iam::123456789012:role/chef-artifact-presigner",
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
		Assumer:          assumer,
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	page1, err := p.ListAttemptObjects(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "", 2)
	if err != nil {
		t.Fatalf("page1: %v", err)
	}
	if len(page1.Items) != 1 {
		t.Fatalf("page1 items = %+v, want 1 item (directory marker skipped)", page1.Items)
	}
	if page1.Items[0].Path != "dist/app.tar.gz" || page1.Items[0].SizeBytes != 4096 || page1.Items[0].ETag != "abc123" {
		t.Fatalf("unexpected page1 item: %+v", page1.Items[0])
	}
	if !page1.Items[0].LastModified.Equal(time.Date(2026, 12, 20, 11, 59, 0, 0, time.UTC)) {
		t.Fatalf("unexpected LastModified: %v", page1.Items[0].LastModified)
	}
	if page1.NextCursor != "tok-page-2" {
		t.Fatalf("page1 NextCursor = %q, want tok-page-2", page1.NextCursor)
	}

	page2, err := p.ListAttemptObjects(context.Background(), ScopeUntrusted, "tenant-a", "att_01", page1.NextCursor, 2)
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if len(page2.Items) != 1 || page2.Items[0].Path != "reports/junit.xml" || page2.Items[0].SizeBytes != 512 || page2.NextCursor != "" {
		t.Fatalf("unexpected page2: %+v", page2)
	}
	// Both pages for the same attempt reuse the attempt-scoped ListBucket STS session.
	if got := assumeCalls.Load(); got != 1 {
		t.Fatalf("AssumeRole calls = %d, want 1", got)
	}
	if !strings.Contains(lastPolicies[0], `"s3:ListBucket"`) || !strings.Contains(lastPolicies[0], `"untrusted/tenant-a/attempts/att_01/*"`) {
		t.Fatalf("unexpected ListBucket policy: %s", lastPolicies[0])
	}
	if lastSessionNames[0] != "chef-untrusted-list-tenant-a-att_01" {
		t.Fatalf("session name = %q", lastSessionNames[0])
	}
	if len(seenTokens) != 2 || seenTokens[0] != "list-tok-1" || seenTokens[1] != "list-tok-1" {
		t.Fatalf("unexpected S3 security tokens: %v", seenTokens)
	}

	// Input validation rejects invalid attemptID and negative maxKeys before STS.
	if _, err := p.ListAttemptObjects(context.Background(), ScopeUntrusted, "tenant-a", "", "", 10); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("empty attemptID err=%v, want ErrInvalidPresignInput", err)
	}
	if _, err := p.ListAttemptObjects(context.Background(), ScopeUntrusted, "tenant-a", "../att_01", "", 10); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("traversal attemptID err=%v, want ErrInvalidPresignInput", err)
	}
	if _, err := p.ListAttemptObjects(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "", -1); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("negative maxKeys err=%v, want ErrInvalidPresignInput", err)
	}
}
