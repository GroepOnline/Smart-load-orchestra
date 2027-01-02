package keyedcache

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestNodePlaneRPCsAndTransfer(t *testing.T) {
	t.Parallel()

	var calledPath string
	doFn := func(_ context.Context, _ string, path string, _ any, resp any, _ int, _ *int64) error {
		calledPath = path
		switch out := resp.(type) {
		case *ResolveResponse:
			out.Hit = true
			out.MatchedKey = "go-v1"
		case *SaveResponse:
			out.Key = "go-v1"
			out.URL = "https://cache.example/put"
		case *CommitResponse:
			out.Key = "go-v1"
		}
		return nil
	}
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("X-Test") != "1" {
			t.Errorf("missing header X-Test")
		}
		if req.Method == http.MethodGet {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("payload"))}, nil
		}
		return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	plane, transfer := NewNodePlane(doFn, client, time.Second, 1024)

	ctx := context.Background()
	res, err := plane.ResolveKeyedCache(ctx, "att_1", 7, ResolveRequest{Key: "go-v1"})
	if err != nil || !res.Hit || calledPath != "/v1/node/attempts/att_1/cache/keyed/resolve" {
		t.Fatalf("ResolveKeyedCache = %+v, err=%v, path=%q", res, err, calledPath)
	}
	saveResp, err := plane.SaveKeyedCache(ctx, "att_1", 7, SaveRequest{Key: "go-v1"})
	if err != nil || saveResp.URL == "" || calledPath != "/v1/node/attempts/att_1/cache/keyed/save" {
		t.Fatalf("SaveKeyedCache = %+v, err=%v, path=%q", saveResp, err, calledPath)
	}
	commitResp, err := plane.CommitKeyedCache(ctx, "att_1", 7, CommitRequest{Key: "go-v1"})
	if err != nil || commitResp.Key != "go-v1" || calledPath != "/v1/node/attempts/att_1/cache/keyed/commit" {
		t.Fatalf("CommitKeyedCache = %+v, err=%v, path=%q", commitResp, err, calledPath)
	}

	var buf bytes.Buffer
	n, err := transfer.DownloadKeyedCache(ctx, "https://cache.example/get", map[string]string{"X-Test": "1"}, &buf)
	if err != nil || n != 7 || buf.String() != "payload" {
		t.Fatalf("DownloadKeyedCache = (%d, %q), err=%v", n, buf.String(), err)
	}
	if err := transfer.UploadKeyedCache(ctx, "https://cache.example/put", map[string]string{"X-Test": "1"}, strings.NewReader("abc"), 3); err != nil {
		t.Fatalf("UploadKeyedCache: %v", err)
	}
}

func TestNodePlaneErrors(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	errDo := func(context.Context, string, string, any, any, int, *int64) error { return errBoom }
	statusClient := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader("denied"))}, nil
	})
	plane, transfer := NewNodePlane(errDo, statusClient, time.Second, 128)
	ctx := context.Background()

	if _, err := plane.ResolveKeyedCache(ctx, "att_1", 1, ResolveRequest{}); !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom, got %v", err)
	}
	if _, err := plane.SaveKeyedCache(ctx, "att_1", 1, SaveRequest{}); !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom, got %v", err)
	}
	if _, err := plane.CommitKeyedCache(ctx, "att_1", 1, CommitRequest{}); !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom, got %v", err)
	}
	if _, err := transfer.DownloadKeyedCache(ctx, "://bad-url", nil, io.Discard); err == nil {
		t.Fatal("expected bad-url error on download")
	}
	if _, err := transfer.DownloadKeyedCache(ctx, "https://cache.example/get", nil, io.Discard); err == nil {
		t.Fatal("expected HTTP 403 error on download")
	}
	if err := transfer.UploadKeyedCache(ctx, "://bad-url", nil, strings.NewReader("x"), 1); err == nil {
		t.Fatal("expected bad-url error on upload")
	}
	if err := transfer.UploadKeyedCache(ctx, "https://cache.example/put", nil, strings.NewReader("x"), 1); err == nil {
		t.Fatal("expected HTTP 403 error on upload")
	}

	netErrClient := roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errBoom })
	_, netTransfer := NewNodePlane(errDo, netErrClient, time.Second, 128)
	if _, err := netTransfer.DownloadKeyedCache(ctx, "https://cache.example/get", nil, io.Discard); !errors.Is(err, errBoom) {
		t.Fatalf("expected network error on download, got %v", err)
	}
	if err := netTransfer.UploadKeyedCache(ctx, "https://cache.example/put", nil, strings.NewReader("x"), 1); !errors.Is(err, errBoom) {
		t.Fatalf("expected network error on upload, got %v", err)
	}
}

func TestRestoreAndComposeAndPolicyHelpers(t *testing.T) {
	t.Parallel()

	for _, disabled := range []string{"none", "disabled", "off", "bypass"} {
		if !policyDisablesReuse(disabled) {
			t.Fatalf("expected %q to disable reuse", disabled)
		}
	}
	if policyDisablesReuse("shared") {
		t.Fatal("expected shared policy to allow reuse")
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	s := &Session{logger: logger}
	s.logWarn("cache warning", "key", "k1")
	if !strings.Contains(logBuf.String(), "cache warning") {
		t.Fatalf("expected warning in log buffer, got %q", logBuf.String())
	}

	baseCalled := false
	baseFn := func() *domain.AttemptCacheTelemetry {
		baseCalled = true
		return &domain.AttemptCacheTelemetry{Hits: 2}
	}
	composed, err := RestoreAndCompose(context.Background(), Config{
		WorkspaceDir: t.TempDir(),
		CachePolicy:  "disabled",
		HasCache:     true,
		Entries:      []domain.ImpactCacheEntry{{Key: "k1", Paths: []string{"deps"}}},
	}, baseFn)
	if err != nil || composed == nil {
		t.Fatalf("RestoreAndCompose disabled = (%v, %v)", composed != nil, err)
	}
	stats := composed()
	if !baseCalled || stats == nil || stats.Hits != 2 {
		t.Fatalf("composed stats = %+v, baseCalled=%v", stats, baseCalled)
	}

	if ComposeFinalize(nil, nil) != nil {
		t.Fatal("expected nil ComposeFinalize when both args are nil")
	}

	errResolve := errors.New("resolve failed")
	failPlane, failTransfer := NewNodePlane(
		func(context.Context, string, string, any, any, int, *int64) error { return errResolve },
		roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errResolve }),
		time.Second,
		128,
	)
	prov := stubProvider{p: failPlane, tr: failTransfer}

	if _, err := RestoreAndCompose(context.Background(), Config{
		Plane:        prov,
		WorkspaceDir: t.TempDir(),
		HasCache:     true,
		TrustTier:    "trusted",
		Entries:      []domain.ImpactCacheEntry{{Key: "k1", Paths: []string{"deps"}, FailurePolicy: domain.CacheFailurePolicyFail}},
		Logger:       logger,
	}, nil); !errors.Is(err, errResolve) {
		t.Fatalf("expected errResolve with failure_policy=fail, got %v", err)
	}

	ws := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ws, "deps"), 0o750); err != nil {
		t.Fatalf("mkdir deps: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws, "deps", "a.txt"), []byte("data"), 0o600); err != nil {
		t.Fatalf("write deps/a.txt: %v", err)
	}
	warnFin, err := RestoreAndCompose(context.Background(), Config{
		Plane:        prov,
		WorkspaceDir: ws,
		HasCache:     true,
		TrustTier:    "trusted",
		Entries:      []domain.ImpactCacheEntry{{Key: "k1", Paths: []string{"deps"}, FailurePolicy: domain.CacheFailurePolicyWarn}},
		Logger:       logger,
	}, nil)
	if err != nil || warnFin == nil {
		t.Fatalf("RestoreAndCompose warn = (%v, %v)", warnFin != nil, err)
	}
	if warnStats := warnFin(); warnStats == nil || warnStats.RemoteMisses != 1 {
		t.Fatalf("warnFin stats = %+v", warnStats)
	}
	if MergeTelemetry(nil, nil) != nil {
		t.Fatal("expected nil MergeTelemetry(nil, nil)")
	}
	if _, err := newDefaultTransfer(0); err != nil {
		t.Fatalf("newDefaultTransfer(0): %v", err)
	}
}

type stubProvider struct {
	p  Plane
	tr TransferClient
}

func (s stubProvider) KeyedCacheClient() (Plane, TransferClient) { return s.p, s.tr }

func TestExtractArchiveWithDirEntry(t *testing.T) {
	t.Parallel()

	archivePath := filepath.Join(t.TempDir(), "with-dir.tar.gz")
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "nested/dir/", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		t.Fatalf("write dir header: %v", err)
	}
	body := []byte("hello")
	if err := tw.WriteHeader(&tar.Header{Name: "nested/dir/file.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))}); err != nil {
		t.Fatalf("write file header: %v", err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatalf("write file body: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	if err := os.WriteFile(archivePath, raw.Bytes(), 0o600); err != nil {
		t.Fatalf("write archive: %v", err)
	}
	sum := sha256.Sum256(raw.Bytes())
	dstDir := t.TempDir()
	extracted, err := ExtractArchive(context.Background(), dstDir, archivePath, hex.EncodeToString(sum[:]), 16, 4096)
	if err != nil || extracted != 2 {
		t.Fatalf("ExtractArchive = (%d, %v), want (2, nil)", extracted, err)
	}
	got, err := os.ReadFile(filepath.Join(dstDir, "nested", "dir", "file.txt"))
	if err != nil || string(got) != "hello" {
		t.Fatalf("extracted file = (%q, %v)", string(got), err)
	}

	if _, err := ExtractArchive(context.Background(), dstDir, archivePath, "short", 16, 4096); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch on short sha, got %v", err)
	}
	if _, err := ExtractArchive(context.Background(), dstDir, filepath.Join(dstDir, "missing.tar.gz"), strings.Repeat("a", 64), 16, 4096); err == nil {
		t.Fatal("expected error on missing archive")
	}
	badGz := filepath.Join(t.TempDir(), "bad.tar.gz")
	if err := os.WriteFile(badGz, []byte("not-gzip"), 0o600); err != nil {
		t.Fatalf("write badGz: %v", err)
	}
	badSum := sha256.Sum256([]byte("not-gzip"))
	if _, err := ExtractArchive(context.Background(), dstDir, badGz, hex.EncodeToString(badSum[:]), 16, 4096); err == nil {
		t.Fatal("expected gzip header error")
	}
	shaHex, sizeBytes, count, err := CreateArchive(context.Background(), t.TempDir(), []string{"does-not-exist"}, filepath.Join(t.TempDir(), "out.tar.gz"), 0, 0)
	if err != nil || shaHex != "" || sizeBytes != 0 || count != 0 {
		t.Fatalf("CreateArchive empty = (%q, %d, %d, %v), want empty nil", shaHex, sizeBytes, count, err)
	}
}
