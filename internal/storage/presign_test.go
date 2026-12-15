package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestPresignerSTSSessionPolicyAndGuardIsolation(t *testing.T) {
	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	var lastPolicy string
	var lastRoleARN string
	var lastAuthHeader string

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("unexpected STS method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-storage/") {
			t.Errorf("unexpected STS User-Agent: %q", r.Header.Get("User-Agent"))
		}
		lastAuthHeader = r.Header.Get("Authorization")
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		vals, err := url.ParseQuery(string(raw))
		if err != nil {
			t.Fatal(err)
		}
		if vals.Get("Action") != "AssumeRole" {
			t.Errorf("unexpected STS Action: %q", vals.Get("Action"))
		}
		lastRoleARN = vals.Get("RoleArn")
		lastPolicy = vals.Get("Policy")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.local/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIATEMPKEY123456</AccessKeyId>
      <SecretAccessKey>temp-secret-key</SecretAccessKey>
      <SessionToken>temp-session-token-xyz</SessionToken>
      <Expiration>`+now.Add(15*time.Minute).Format(time.RFC3339)+`</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsSrv.Close()

	presigner, err := NewPresigner(PresignerConfig{
		Endpoint:    "https://s3.local:9000",
		Bucket:      "chef-artifacts",
		Region:      "eu-west-1",
		STSEndpoint: stsSrv.URL,
		STSRoleARN:  "arn:aws:iam::123456789012:role/chef-artifact-presigner",
		BaseCredentials: staticCredentialsProvider{creds: aws.Credentials{
			AccessKeyID:     "AKIABASE",
			SecretAccessKey: "base-secret",
		}},
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	// PUT presign for untrusted tenant-a.
	putRes, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_01", "logs/build.tar.gz", http.MethodPut)
	if err != nil {
		t.Fatalf("Presign PUT: %v", err)
	}
	if putRes.Key != "untrusted/tenant-a/logs/build.tar.gz" {
		t.Fatalf("resolved key=%q", putRes.Key)
	}
	if !strings.Contains(putRes.URL, "X-Amz-Security-Token=temp-session-token-xyz") {
		t.Fatalf("presigned PUT URL missing STS session token: %s", putRes.URL)
	}
	if !strings.Contains(putRes.URL, "/chef-artifacts/untrusted/tenant-a/logs/build.tar.gz") {
		t.Fatalf("presigned PUT URL missing scoped object path: %s", putRes.URL)
	}
	if !strings.HasPrefix(lastAuthHeader, "AWS4-HMAC-SHA256 ") {
		t.Fatalf("STS request not SigV4 signed: %q", lastAuthHeader)
	}
	if lastRoleARN != "arn:aws:iam::123456789012:role/chef-artifact-presigner" {
		t.Fatalf("roleARN=%q", lastRoleARN)
	}
	var policyDoc struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		} `json:"Statement"`
	}
	if err := json.Unmarshal([]byte(lastPolicy), &policyDoc); err != nil {
		t.Fatalf("decode session policy: %v", err)
	}
	if len(policyDoc.Statement) != 1 || policyDoc.Statement[0].Action[0] != "s3:PutObject" ||
		policyDoc.Statement[0].Resource != "arn:aws:s3:::chef-artifacts/untrusted/tenant-a/*" {
		t.Fatalf("unexpected session policy: %s", lastPolicy)
	}

	// GET presign for trusted tenant-b.
	getRes, err := presigner.Presign(context.Background(), ScopeTrusted, "tenant-b", "att_02", "dist/app.bin", http.MethodGet)
	if err != nil {
		t.Fatalf("Presign GET: %v", err)
	}
	if getRes.Key != "trusted/tenant-b/dist/app.bin" {
		t.Fatalf("GET key=%q", getRes.Key)
	}
	if !strings.Contains(lastPolicy, `"s3:GetObject"`) || !strings.Contains(lastPolicy, `"arn:aws:s3:::chef-artifacts/trusted/tenant-b/*"`) {
		t.Fatalf("unexpected GET session policy: %s", lastPolicy)
	}

	// Path traversal must fail closed before STS is called.
	if _, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_03", "../trusted/secret", http.MethodGet); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("traversal err=%v, want ErrInvalidPresignInput", err)
	}
	// Unsupported method must fail closed.
	if _, err := presigner.Presign(context.Background(), ScopeUntrusted, "tenant-a", "att_03", "ok.txt", http.MethodDelete); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("bad method err=%v, want ErrInvalidPresignInput", err)
	}
}

func TestScopeForTrustTierAndPresignerValidation(t *testing.T) {
	if s, err := ScopeForTrustTier("trusted"); err != nil || s != ScopeTrusted {
		t.Fatalf("trusted=%q err=%v", s, err)
	}
	if s, err := ScopeForTrustTier("untrusted"); err != nil || s != ScopeUntrusted {
		t.Fatalf("untrusted=%q err=%v", s, err)
	}
	if _, err := ScopeForTrustTier("unknown"); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("unknown err=%v, want ErrInvalidPresignInput", err)
	}
	if _, err := NewPresigner(PresignerConfig{}); err == nil {
		t.Fatal("expected error for empty PresignerConfig")
	}
}
