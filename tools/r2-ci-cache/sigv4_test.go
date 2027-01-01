package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewR2ClientValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		cfg  r2Config
	}{
		{
			name: "missing endpoint",
			cfg:  r2Config{Bucket: "b", AccessKeyID: "ak", SecretAccessKey: "sk"},
		},
		{
			name: "invalid scheme",
			cfg:  r2Config{Endpoint: "ftp://example.invalid", Bucket: "b", AccessKeyID: "ak", SecretAccessKey: "sk"},
		},
		{
			name: "missing bucket",
			cfg:  r2Config{Endpoint: "https://example.invalid", AccessKeyID: "ak", SecretAccessKey: "sk"},
		},
		{
			name: "missing credentials",
			cfg:  r2Config{Endpoint: "https://example.invalid", Bucket: "b"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := newR2Client(tc.cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestR2ClientSigV4AndCRUD(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	store := map[string][]byte{}
	var seenHeaders []http.Header
	var seenPaths []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenHeaders = append(seenHeaders, r.Header.Clone())
		seenPaths = append(seenPaths, r.URL.Path)
		mu.Unlock()

		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=test-ak/20261231/auto/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("x-amz-date") != "20261231T120000Z" ||
			r.Header.Get("x-amz-content-sha256") != "UNSIGNED-PAYLOAD" ||
			r.Header.Get("User-Agent") != r2UserAgent {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		switch r.Method {
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			store[r.URL.Path] = data
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			mu.Lock()
			_, ok := store[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := store[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	client, err := newR2Client(r2Config{
		Endpoint:        srv.URL,
		Bucket:          "chefgroep-ci-cache",
		AccessKeyID:     "test-ak",
		SecretAccessKey: "test-sk-never-logged",
		HTTPClient:      srv.Client(),
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("newR2Client: %v", err)
	}

	ctx := context.Background()
	key := "smart-load-orchestra/amd64/go-cache/mod-go1.27.5-abc123.tar.gz"

	exists, err := client.HeadObject(ctx, key)
	if err != nil || exists {
		t.Fatalf("HeadObject before put: exists=%v err=%v", exists, err)
	}

	body, found, err := client.GetObject(ctx, key)
	if err != nil || found || body != nil {
		t.Fatalf("GetObject before put: found=%v err=%v", found, err)
	}

	payload := []byte("hello-r2-cache-payload")
	if err := client.PutObject(ctx, key, bytes.NewReader(payload), int64(len(payload)), "application/gzip"); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	exists, err = client.HeadObject(ctx, key)
	if err != nil || !exists {
		t.Fatalf("HeadObject after put: exists=%v err=%v", exists, err)
	}

	body, found, err = client.GetObject(ctx, key)
	if err != nil || !found {
		t.Fatalf("GetObject after put: found=%v err=%v", found, err)
	}
	got, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("GetObject body=%q err=%v, want %q", got, err, payload)
	}

	mu.Lock()
	pathsCopy := append([]string(nil), seenPaths...)
	headersCopy := append([]http.Header(nil), seenHeaders...)
	mu.Unlock()

	if len(pathsCopy) != 5 || pathsCopy[0] != "/chefgroep-ci-cache/"+key {
		t.Fatalf("unexpected paths: %v", pathsCopy)
	}
	if headersCopy[2].Get("Content-Type") != "application/gzip" {
		t.Fatalf("PUT Content-Type=%q, want application/gzip", headersCopy[2].Get("Content-Type"))
	}
}

func TestSignedRequestUsesCanonicalHostForDefaultPorts(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		endpoint string
		wantHost string
	}{
		{endpoint: "https://acct.r2.cloudflarestorage.com:443", wantHost: "acct.r2.cloudflarestorage.com"},
		{endpoint: "http://acct.r2.cloudflarestorage.com:80", wantHost: "acct.r2.cloudflarestorage.com"},
		{endpoint: "https://acct.r2.cloudflarestorage.com:8443", wantHost: "acct.r2.cloudflarestorage.com:8443"},
	}
	for _, tc := range cases {
		client, err := newR2Client(r2Config{
			Endpoint:        tc.endpoint,
			Bucket:          "chefgroep-ci-cache",
			AccessKeyID:     "test-ak",
			SecretAccessKey: "test-sk",
			Now:             func() time.Time { return fixedNow },
		})
		if err != nil {
			t.Fatalf("newR2Client(%s): %v", tc.endpoint, err)
		}
		req, err := client.newSignedRequest(context.Background(), http.MethodGet, "k.tar.gz", nil, 0, "")
		if err != nil {
			t.Fatalf("newSignedRequest(%s): %v", tc.endpoint, err)
		}
		if req.Host != tc.wantHost {
			t.Errorf("endpoint %s: req.Host=%q, want %q", tc.endpoint, req.Host, tc.wantHost)
		}
	}
}

func TestR2ClientHandlesServerErrorsAndEscaping(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client, err := newR2Client(r2Config{
		Endpoint:        srv.URL,
		Bucket:          "chefgroep-ci-cache",
		AccessKeyID:     "test-ak",
		SecretAccessKey: "super-secret-value-xyz",
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("newR2Client: %v", err)
	}

	ctx := context.Background()
	if _, err := client.HeadObject(ctx, "a/b"); err == nil || strings.Contains(err.Error(), "super-secret-value-xyz") {
		t.Fatalf("HeadObject err=%v, want 503 error without secret", err)
	}
	if _, _, err := client.GetObject(ctx, "a/b"); err == nil || strings.Contains(err.Error(), "super-secret-value-xyz") {
		t.Fatalf("GetObject err=%v, want 503 error without secret", err)
	}
	if err := client.PutObject(ctx, "a/b", strings.NewReader("x"), 1, "text/plain"); err == nil || strings.Contains(err.Error(), "super-secret-value-xyz") {
		t.Fatalf("PutObject err=%v, want 503 error without secret", err)
	}
	if _, err := client.HeadObject(ctx, "   "); err == nil {
		t.Fatal("expected error for empty key")
	}

	if got := canonicalSigV4Host("https", "example.com:443", "443"); got != "example.com" {
		t.Errorf("canonicalSigV4Host https:443 = %q", got)
	}
	if got := canonicalSigV4Host("http", "example.com:80", "80"); got != "example.com" {
		t.Errorf("canonicalSigV4Host http:80 = %q", got)
	}
	if got := escapeS3Path("dir/file name+1.tar.gz", false); got != "dir/file%20name%2B1.tar.gz" {
		t.Errorf("escapeS3Path = %q", got)
	}
}
