package runtime

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memCASServer struct {
	mu      sync.RWMutex
	objects map[string][]byte
	fail    atomic.Bool
	srv     *httptest.Server
}

func newMemCASServer(t *testing.T) *memCASServer {
	t.Helper()
	m := &memCASServer{objects: map[string][]byte{}}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.fail.Load() {
			http.Error(w, "cas unavailable", http.StatusServiceUnavailable)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodGet:
			m.mu.RLock()
			data, ok := m.objects[key]
			m.mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			m.mu.Lock()
			m.objects[key] = body
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *memCASServer) PresignCacheBatch(_ context.Context, _ string, _ int64, req CachePresignBatchRequest) (CachePresignBatchResponse, error) {
	items := make([]PresignedCacheItem, 0, len(req.Items))
	for _, it := range req.Items {
		items = append(items, PresignedCacheItem{
			Key:       it.Key,
			Method:    it.Method,
			URL:       m.srv.URL + "/" + it.Key,
			ExpiresAt: time.Now().Add(5 * time.Minute),
		})
	}
	return CachePresignBatchResponse{CacheStoreID: "csh_test", Items: items}, nil
}

// TestGoCacheProgHelperProcess is invoked as a subprocess by go build via
// GOCACHEPROG when GO_TEST_GOCACHEPROG_SOCKET is set in the environment.
func TestGoCacheProgHelperProcess(t *testing.T) {
	sock := os.Getenv("GO_TEST_GOCACHEPROG_SOCKET")
	if sock == "" {
		return
	}
	if err := RunGoCacheProgClient(context.Background(), sock, os.Stdin, os.Stdout); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func writeSampleGoModule(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/cachetest\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	src := "package main\n\nimport \"fmt\"\n\nfunc main() { fmt.Println(\"cached\") }\n"
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
}

func runGoBuildWithBridge(t *testing.T, srcDir, localCacheDir string, bridge *GoCacheBridge) {
	t.Helper()
	testBin, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	outBin := filepath.Join(t.TempDir(), "sample")
	cmd := exec.Command("go", "build", "-o", outBin, ".")
	cmd.Dir = srcDir
	env := append([]string(nil), os.Environ()...)
	env = setEnvVar(env, "GOCACHE", localCacheDir)
	env = setEnvVar(env, "GO_TEST_GOCACHEPROG_SOCKET", bridge.SocketPath())
	env = setEnvVar(env, "GOCACHEPROG", testBin+" -test.run=^TestGoCacheProgHelperProcess$")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(out))
	}
}

func shortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cgcp-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "s")
}

func TestGoCacheBridgeCrossNodeGoBuildSharing(t *testing.T) {
	cas := newMemCASServer(t)
	srcDir := t.TempDir()
	writeSampleGoModule(t, srcDir)

	// Node A: cold local cache, builds and populates remote CAS.
	localA := filepath.Join(t.TempDir(), "go-build-a")
	bridgeA, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane:          cas,
		AttemptID:      "att_node_a",
		FenceToken:     1,
		LocalDir:       localA,
		SocketPath:     shortSocketPath(t),
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartGoCacheBridge A: %v", err)
	}
	runGoBuildWithBridge(t, srcDir, localA, bridgeA)
	if err := bridgeA.Close(); err != nil {
		t.Fatalf("bridgeA.Close: %v", err)
	}
	statsA := bridgeA.Stats()
	if statsA.RemoteUploadBytes <= 0 {
		t.Fatalf("Node A expected RemoteUploadBytes > 0, got %+v", statsA)
	}

	// Node B: completely separate empty local directory (no shared host disk).
	localB := filepath.Join(t.TempDir(), "go-build-b")
	bridgeB, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane:          cas,
		AttemptID:      "att_node_b",
		FenceToken:     2,
		LocalDir:       localB,
		SocketPath:     shortSocketPath(t),
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartGoCacheBridge B: %v", err)
	}
	runGoBuildWithBridge(t, srcDir, localB, bridgeB)
	if err := bridgeB.Close(); err != nil {
		t.Fatalf("bridgeB.Close: %v", err)
	}
	statsB := bridgeB.Stats()
	if statsB.RemoteHits <= 0 || statsB.RemoteDownloadBytes <= 0 {
		t.Fatalf("Node B expected remote cache hits across nodes, got %+v", statsB)
	}
}

func TestGoCacheBridgeConcurrentEphemeralFallbackSharesRemoteCAS(t *testing.T) {
	cas := newMemCASServer(t)
	cacheMgr, err := NewLocalCacheManager(LocalCacheConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatalf("NewLocalCacheManager: %v", err)
	}

	// Attempt 1 acquires persistent local tier cache and seeds remote CAS.
	lease1, err := cacheMgr.Acquire("trusted", "src_1", "tiered-local", t.TempDir())
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	defer func() { _ = lease1.Release() }()
	if !lease1.Persistent {
		t.Fatal("first acquire expected persistent lease")
	}
	bridge1, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane: cas, AttemptID: "att_1", FenceToken: 1, LocalDir: lease1.GoBuildDir, SocketPath: shortSocketPath(t), RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartGoCacheBridge 1: %v", err)
	}
	actionID := []byte{0xde, 0xad, 0xbe, 0xef}
	outputID := []byte{0xca, 0xfe, 0xba, 0xbe}
	if _, err := bridge1.Put(actionID, outputID, []byte("compiled-artifact")); err != nil {
		t.Fatalf("bridge1.Put: %v", err)
	}
	if err := bridge1.Close(); err != nil {
		t.Fatalf("bridge1.Close: %v", err)
	}

	// Concurrent Attempt 2 falls back to ephemeral local dir (Persistent == false)
	// while Attempt 1 still holds the local tier lock, yet still reads from remote CAS.
	lease2, err := cacheMgr.Acquire("trusted", "src_1", "tiered-local", t.TempDir())
	if err != nil {
		t.Fatalf("Acquire 2: %v", err)
	}
	defer func() { _ = lease2.Release() }()
	if lease2.Persistent {
		t.Fatal("concurrent second acquire expected ephemeral fallback")
	}
	bridge2, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane: cas, AttemptID: "att_2", FenceToken: 2, LocalDir: lease2.GoBuildDir, SocketPath: shortSocketPath(t), RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartGoCacheBridge 2: %v", err)
	}
	defer func() { _ = bridge2.Close() }()

	gotOut, diskPath, size, _, hit := bridge2.Get(context.Background(), actionID)
	if !hit || !bytes.Equal(gotOut, outputID) || size != int64(len("compiled-artifact")) {
		t.Fatalf("ephemeral fallback failed to read remote CAS: hit=%v out=%x size=%d path=%q", hit, gotOut, size, diskPath)
	}
	stats2 := bridge2.Stats()
	if stats2.RemoteHits != 1 {
		t.Fatalf("expected 1 remote hit on ephemeral fallback, got %+v", stats2)
	}
}

func TestGoCacheBridgeFailOpenWhenRemoteUnavailable(t *testing.T) {
	cas := newMemCASServer(t)
	cas.fail.Store(true)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	srcDir := t.TempDir()
	writeSampleGoModule(t, srcDir)

	localDir := filepath.Join(t.TempDir(), "go-build-failopen")
	bridge, err := StartGoCacheBridge(GoCacheBridgeConfig{
		Plane:          cas,
		AttemptID:      "att_failopen",
		FenceToken:     1,
		LocalDir:       localDir,
		SocketPath:     shortSocketPath(t),
		RequestTimeout: 2 * time.Second,
		Logger:         logger,
	})
	if err != nil {
		t.Fatalf("StartGoCacheBridge failopen: %v", err)
	}
	// Build must still succeed via local disk fallback despite remote 503s.
	runGoBuildWithBridge(t, srcDir, localDir, bridge)
	if err := bridge.Close(); err != nil {
		t.Fatalf("bridge.Close: %v", err)
	}
	stats := bridge.Stats()
	if stats.RemoteMisses <= 0 {
		t.Fatalf("expected remote misses recorded on 503, got %+v", stats)
	}
	if !strings.Contains(logBuf.String(), "remote cache") {
		t.Fatalf("expected structured warning log on remote failure, got %q", logBuf.String())
	}
}
