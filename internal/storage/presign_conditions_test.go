package storage

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

type staticTestAssumer struct {
	creds aws.Credentials
}

func (a staticTestAssumer) AssumeRole(_ context.Context, _ STSAssumeRoleInput) (aws.Credentials, error) {
	return a.creds, nil
}

func TestPresignWithConditionsBindsContentLengthAndChecksumSHA256(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	p, err := NewPresigner(PresignerConfig{
		Endpoint:         "https://s3.example.test",
		Bucket:           "artifacts",
		Region:           "eu-west-1",
		STSRoleARN:       "arn:aws:iam::123456789012:role/test",
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 4096,
		UsePathStyle:     true,
		Version:          "test",
		Assumer: staticTestAssumer{creds: aws.Credentials{
			AccessKeyID:     "AKIA_TEST",
			SecretAccessKey: "SECRET_TEST",
			SessionToken:    "SESSION_TEST",
			Expires:         now.Add(time.Hour),
		}},
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	payload := []byte("verified-artifact-bytes")
	sum := sha256.Sum256(payload)
	shaHex := hex.EncodeToString(sum[:])
	wantB64 := base64.StdEncoding.EncodeToString(sum[:])

	res, err := p.PresignWithConditions(context.Background(), ScopeTrusted, "tenant-a", "att_1", "dist/out.bin", http.MethodPut, PutConditions{
		SHA256Hex:        shaHex,
		ContentLength:    int64(len(payload)),
		HasContentLength: true,
	})
	if err != nil {
		t.Fatalf("PresignWithConditions: %v", err)
	}
	u, err := url.Parse(res.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	if got := u.Query().Get("X-Amz-SignedHeaders"); got != "content-length;host;x-amz-checksum-sha256" {
		t.Fatalf("X-Amz-SignedHeaders=%q, want content-length;host;x-amz-checksum-sha256", got)
	}
	if res.Headers["Content-Length"] != strconv.Itoa(len(payload)) || res.Headers["x-amz-checksum-sha256"] != wantB64 {
		t.Fatalf("Headers=%v, want Content-Length=%d and x-amz-checksum-sha256=%s", res.Headers, len(payload), wantB64)
	}

	// Invalid SHA-256 or negative Content-Length must fail closed.
	if _, err := p.PresignWithConditions(context.Background(), ScopeTrusted, "tenant-a", "att_1", "dist/out.bin", http.MethodPut, PutConditions{
		SHA256Hex: "not-a-sha256",
	}); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("expected ErrInvalidPresignInput for invalid sha256, got %v", err)
	}
	if _, err := p.PresignWithConditions(context.Background(), ScopeTrusted, "tenant-a", "att_1", "dist/out.bin", http.MethodPut, PutConditions{
		ContentLength:    -1,
		HasContentLength: true,
	}); !errors.Is(err, ErrInvalidPresignInput) {
		t.Fatalf("expected ErrInvalidPresignInput for negative content-length, got %v", err)
	}
}

func TestHeadObjectReturnsObservedMetadataAndNotFound(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	payload := []byte("stored-object-content")
	sum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(sum[:])
	wantB64 := base64.StdEncoding.EncodeToString(sum[:])

	var gotAuth, gotChecksumMode string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		gotChecksumMode = r.Header.Get("x-amz-checksum-mode")
		if r.URL.Path == "/artifacts/trusted/tenant-a/dist/missing.bin" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.Header().Set("x-amz-checksum-sha256", wantB64)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, err := NewPresigner(PresignerConfig{
		Endpoint:         srv.URL,
		Bucket:           "artifacts",
		Region:           "eu-west-1",
		STSRoleARN:       "arn:aws:iam::123456789012:role/test",
		Namespaces:       NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       2 * time.Second,
		MaxResponseBytes: 4096,
		UsePathStyle:     true,
		Version:          "test",
		Assumer: staticTestAssumer{creds: aws.Credentials{
			AccessKeyID:     "AKIA_TEST",
			SecretAccessKey: "SECRET_TEST",
			SessionToken:    "SESSION_TEST",
			Expires:         now.Add(time.Hour),
		}},
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPresigner: %v", err)
	}

	meta, err := p.HeadObject(context.Background(), ScopeTrusted, "tenant-a", "dist/out.bin")
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if !meta.HasContentLength || meta.ContentLength != int64(len(payload)) || meta.SHA256Hex != wantHex {
		t.Fatalf("HeadObject meta=%+v, want len=%d sha=%s", meta, len(payload), wantHex)
	}
	if gotAuth == "" || gotChecksumMode != "ENABLED" {
		t.Fatalf("expected SigV4 Authorization and x-amz-checksum-mode=ENABLED, got auth=%q mode=%q", gotAuth, gotChecksumMode)
	}

	if _, err := p.HeadObject(context.Background(), ScopeTrusted, "tenant-a", "dist/missing.bin"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound for missing object, got %v", err)
	}
}
