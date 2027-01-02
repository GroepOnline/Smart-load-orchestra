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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type testCacheRecord struct {
	Key       string
	ObjectKey string
	SHA256    string
	SizeBytes int64
	CreatedAt time.Time
}

type fakeKeyedCacheBackend struct {
	mu          sync.RWMutex
	objects     map[string][]byte
	records     map[string]testCacheRecord
	saveCalls   int
	commitCalls int
	server      *httptest.Server
}

func newFakeKeyedCacheBackend(t *testing.T) *fakeKeyedCacheBackend {
	t.Helper()
	b := &fakeKeyedCacheBackend{
		objects: make(map[string][]byte),
		records: make(map[string]testCacheRecord),
	}
	b.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			b.mu.Lock()
			b.objects[key] = body
			b.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b.mu.RLock()
			data, ok := b.objects[key]
			b.mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(b.server.Close)
	return b
}

func (b *fakeKeyedCacheBackend) ResolveKeyedCache(_ context.Context, _ string, _ int64, req ResolveRequest) (ResolveResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	exp := time.Now().UTC().Add(5 * time.Minute)
	if rec, ok := b.records[req.Key]; ok {
		return ResolveResponse{
			Hit:        true,
			MatchType:  MatchExact,
			MatchedKey: rec.Key,
			SHA256:     rec.SHA256,
			SizeBytes:  rec.SizeBytes,
			URL:        b.server.URL + "/" + rec.ObjectKey,
			ExpiresAt:  &exp,
		}, nil
	}
	for _, prefix := range req.RestoreKeys {
		var best *testCacheRecord
		for k, rec := range b.records {
			if strings.HasPrefix(k, prefix) {
				r := rec
				if best == nil || r.CreatedAt.After(best.CreatedAt) {
					best = &r
				}
			}
		}
		if best != nil {
			return ResolveResponse{
				Hit:        true,
				MatchType:  "prefix",
				MatchedKey: best.Key,
				SHA256:     best.SHA256,
				SizeBytes:  best.SizeBytes,
				URL:        b.server.URL + "/" + best.ObjectKey,
				ExpiresAt:  &exp,
			}, nil
		}
	}
	return ResolveResponse{Hit: false, MatchType: "miss"}, nil
}

func (b *fakeKeyedCacheBackend) SaveKeyedCache(_ context.Context, _ string, _ int64, req SaveRequest) (SaveResponse, error) {
	b.mu.Lock()
	b.saveCalls++
	b.mu.Unlock()
	objKey := "keyed/v1/" + req.Key + ".tar.gz"
	return SaveResponse{
		Key:       req.Key,
		URL:       b.server.URL + "/" + objKey,
		ExpiresAt: time.Now().UTC().Add(5 * time.Minute),
	}, nil
}

func (b *fakeKeyedCacheBackend) CommitKeyedCache(_ context.Context, _ string, _ int64, req CommitRequest) (CommitResponse, error) {
	objKey := "keyed/v1/" + req.Key + ".tar.gz"
	now := time.Now().UTC()
	b.mu.Lock()
	b.commitCalls++
	b.records[req.Key] = testCacheRecord{
		Key:       req.Key,
		ObjectKey: objKey,
		SHA256:    req.SHA256,
		SizeBytes: req.SizeBytes,
		CreatedAt: now,
	}
	b.mu.Unlock()
	return CommitResponse{
		Key:         req.Key,
		SHA256:      req.SHA256,
		SizeBytes:   req.SizeBytes,
		CommittedAt: now,
	}, nil
}

func TestKeyedCacheRestoreSaveAndConcurrentAttempts(t *testing.T) {
	backend := newFakeKeyedCacheBackend(t)
	entry := domain.ImpactCacheEntry{
		Key:         "Linux-node-lock1",
		RestoreKeys: []string{"Linux-node-"},
		Paths:       []string{"node_modules"},
	}

	// Attempt 1 (trusted, cold miss): restores nothing, populates workspace, saves on FinalizeCache.
	ws1 := t.TempDir()
	sess1, err := Restore(context.Background(), Config{
		Plane: backend, AttemptID: "att_1", FenceToken: 1, WorkspaceDir: ws1,
		CachePolicy: "shared", CacheMode: "read_write", TrustTier: "trusted", HasCache: true,
		Entries: []domain.ImpactCacheEntry{entry}, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("attempt 1 restore: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(ws1, "node_modules", "pkg"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws1, "node_modules", "pkg", "index.js"), []byte("module.exports = 42;\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fin1 := ComposeFinalize(nil, sess1)
	stats1 := fin1()
	if stats1.Misses != 1 || stats1.RemoteMisses != 1 || stats1.RemoteUploadBytes <= 0 {
		t.Fatalf("unexpected cold miss stats: %+v", stats1)
	}

	// Two concurrent attempts for the same repository restore the same remote cache key simultaneously.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ws := t.TempDir()
			sess, err := Restore(context.Background(), Config{
				Plane: backend, AttemptID: "att_warm", FenceToken: int64(idx + 2), WorkspaceDir: ws,
				CachePolicy: "shared", CacheMode: "read_write", TrustTier: "trusted", HasCache: true,
				Entries: []domain.ImpactCacheEntry{entry}, Timeout: 5 * time.Second,
			})
			if err != nil {
				errs <- err
				return
			}
			got, err := os.ReadFile(filepath.Join(ws, "node_modules", "pkg", "index.js"))
			if err != nil {
				errs <- err
				return
			}
			if string(got) != "module.exports = 42;\n" {
				errs <- errors.New("restored content mismatch")
				return
			}
			stats := sess.SaveAll()
			if stats.Hits != 1 || stats.RemoteHits != 1 || stats.RemoteDownloadBytes <= 0 || stats.RemoteUploadBytes != 0 {
				errs <- errors.New("expected exact hit with non-zero download bytes and zero upload bytes")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent warm restore failed: %v", err)
	}
	if backend.saveCalls != 1 || backend.commitCalls != 1 {
		t.Fatalf("expected exact-hit attempts to skip upload, got save=%d commit=%d", backend.saveCalls, backend.commitCalls)
	}

	// Untrusted attempt with prefix fallback restores cache and skips upload on miss.
	wsUntrusted := t.TempDir()
	sessU, err := Restore(context.Background(), Config{
		Plane: backend, AttemptID: "att_u", FenceToken: 5, WorkspaceDir: wsUntrusted,
		CachePolicy: "shared", CacheMode: "read_only", TrustTier: "untrusted", HasCache: true,
		Entries: []domain.ImpactCacheEntry{
			{Key: "Linux-node-pr2", RestoreKeys: []string{"Linux-node-"}, Paths: []string{"node_modules"}},
		},
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("untrusted prefix restore: %v", err)
	}
	statsU := sessU.SaveAll()
	if statsU.Hits != 1 || statsU.RemoteUploadBytes != 0 || backend.saveCalls != 1 {
		t.Fatalf("expected untrusted attempt to restore read-only and skip upload: stats=%+v saves=%d", statsU, backend.saveCalls)
	}
}

func writeCustomTarGz(t *testing.T, path string, entries []struct {
	hdr  tar.Header
	body []byte
}) string {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		hdr := e.hdr
		if hdr.Typeflag == tar.TypeReg {
			hdr.Size = int64(len(e.body))
		}
		if err := tw.WriteHeader(&hdr); err != nil {
			t.Fatalf("write tar header: %v", err)
		}
		if hdr.Typeflag == tar.TypeReg && len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("write tar body: %v", err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func TestKeyedCacheArchiveSecurityGuardrails(t *testing.T) {
	ctx := context.Background()

	// 1. Tampered SHA-256 digest fails closed before extraction.
	ws := t.TempDir()
	archive := filepath.Join(t.TempDir(), "good.tar.gz")
	_ = writeCustomTarGz(t, archive, []struct {
		hdr  tar.Header
		body []byte
	}{{
		hdr:  tar.Header{Name: "node_modules/a.txt", Mode: 0o644, Typeflag: tar.TypeReg},
		body: []byte("ok"),
	}})
	if _, err := ExtractArchive(ctx, ws, archive, strings.Repeat("0", 64), 100, 1024); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected digest mismatch error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "node_modules", "a.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("tampered archive should not extract any files")
	}

	// 2. Traversal, absolute paths, symlinks, and hardlinks are rejected.
	unsafeCases := []struct {
		name string
		hdr  tar.Header
	}{
		{"dotdot", tar.Header{Name: "../escape.txt", Mode: 0o644, Typeflag: tar.TypeReg}},
		{"nested_dotdot", tar.Header{Name: "a/../../escape.txt", Mode: 0o644, Typeflag: tar.TypeReg}},
		{"abs", tar.Header{Name: "/etc/evil", Mode: 0o644, Typeflag: tar.TypeReg}},
		{"symlink", tar.Header{Name: "node_modules/link", Linkname: "/etc/passwd", Mode: 0o777, Typeflag: tar.TypeSymlink}},
		{"hardlink", tar.Header{Name: "node_modules/hard", Linkname: "other", Mode: 0o644, Typeflag: tar.TypeLink}},
	}
	for _, tc := range unsafeCases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), tc.name+".tar.gz")
			sha := writeCustomTarGz(t, p, []struct {
				hdr  tar.Header
				body []byte
			}{{hdr: tc.hdr, body: []byte("x")}})
			if _, err := ExtractArchive(ctx, t.TempDir(), p, sha, 100, 1024); !errors.Is(err, ErrUnsafeEntry) {
				t.Fatalf("expected unsafe entry error for %s, got %v", tc.name, err)
			}
		})
	}

	// 2b. Pre-existing symlink parent, symlink destination, and file-as-parent in workspace are rejected.
	goodArchive := filepath.Join(t.TempDir(), "extract_target.tar.gz")
	goodSHA := writeCustomTarGz(t, goodArchive, []struct {
		hdr  tar.Header
		body []byte
	}{{
		hdr:  tar.Header{Name: "node_modules/a.txt", Mode: 0o644, Typeflag: tar.TypeReg},
		body: []byte("payload"),
	}})
	t.Run("symlink_parent", func(t *testing.T) {
		wsParent := t.TempDir()
		outsideDir := t.TempDir()
		if err := os.Symlink(outsideDir, filepath.Join(wsParent, "node_modules")); err != nil {
			t.Fatal(err)
		}
		if _, err := ExtractArchive(ctx, wsParent, goodArchive, goodSHA, 100, 1024); !errors.Is(err, ErrUnsafeEntry) {
			t.Fatalf("expected unsafe entry error for symlink parent, got %v", err)
		}
	})
	t.Run("symlink_destination", func(t *testing.T) {
		wsDest := t.TempDir()
		outsideFile := filepath.Join(t.TempDir(), "outside.txt")
		if err := os.WriteFile(outsideFile, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(wsDest, "node_modules"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideFile, filepath.Join(wsDest, "node_modules", "a.txt")); err != nil {
			t.Fatal(err)
		}
		if _, err := ExtractArchive(ctx, wsDest, goodArchive, goodSHA, 100, 1024); !errors.Is(err, ErrUnsafeEntry) {
			t.Fatalf("expected unsafe entry error for symlink destination, got %v", err)
		}
	})
	t.Run("non_dir_parent", func(t *testing.T) {
		wsFileParent := t.TempDir()
		if err := os.WriteFile(filepath.Join(wsFileParent, "node_modules"), []byte("file"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ExtractArchive(ctx, wsFileParent, goodArchive, goodSHA, 100, 1024); !errors.Is(err, ErrUnsafeEntry) {
			t.Fatalf("expected unsafe entry error for non-dir parent, got %v", err)
		}
	})

	// 3. Zip-bomb / decompressed size cap blocks extraction.
	bombPath := filepath.Join(t.TempDir(), "bomb.tar.gz")
	bombSHA := writeCustomTarGz(t, bombPath, []struct {
		hdr  tar.Header
		body []byte
	}{{
		hdr:  tar.Header{Name: "node_modules/big.bin", Mode: 0o644, Typeflag: tar.TypeReg},
		body: bytes.Repeat([]byte("A"), 2048),
	}})
	if _, err := ExtractArchive(ctx, t.TempDir(), bombPath, bombSHA, 100, 512); !errors.Is(err, ErrArchiveLimit) {
		t.Fatalf("expected archive limit error for oversized payload, got %v", err)
	}

	// 4. Symlink inside workspace is rejected during archive creation.
	wsSym := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outside, []byte("secret"), 0o600)
	_ = os.MkdirAll(filepath.Join(wsSym, "node_modules"), 0o750)
	if err := os.Symlink(outside, filepath.Join(wsSym, "node_modules", "leak")); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := CreateArchive(ctx, wsSym, []string{"node_modules"}, filepath.Join(t.TempDir(), "out.tar.gz"), 100, 4096); !errors.Is(err, ErrUnsafeEntry) {
		t.Fatalf("expected symlink rejection during archive creation, got %v", err)
	}
}
