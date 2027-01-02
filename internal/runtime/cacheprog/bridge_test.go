package cacheprog

import (
	"bytes"
	"context"
	"errors"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"
)

// shortSocketDir creates a short temporary directory under /tmp (falling back to
// t.TempDir()) so Unix domain socket paths stay well under Linux's 108-byte
// sun_path limit even when CI sets TMPDIR to a long runner directory.
func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "slo-cp-*")
	if err != nil {
		return t.TempDir()
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type mockRemoteCAS struct {
	server   *httptest.Server
	mu       sync.RWMutex
	objects  map[string][]byte
	failMode atomic.Int32 // 0=ok, 1=503, 2=sleep
	delay    time.Duration
	getCount atomic.Int64
	putCount atomic.Int64
}

func newMockRemoteCAS(t *testing.T) *mockRemoteCAS {
	t.Helper()
	m := &mockRemoteCAS{objects: map[string][]byte{}}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch m.failMode.Load() {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case 2:
			select {
			case <-time.After(m.delay):
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodGet:
			m.getCount.Add(1)
			m.mu.RLock()
			data, ok := m.objects[key]
			m.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodPut:
			m.putCount.Add(1)
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			m.objects[key] = raw
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockRemoteCAS) PresignCacheBatch(_ context.Context, _ string, _ int64, items []CachePresignItem) (CachePresignBatchResponse, error) {
	if m.failMode.Load() == 1 {
		return CachePresignBatchResponse{}, errors.New("simulated presign outage")
	}
	out := make([]PresignedCacheItem, len(items))
	for i, item := range items {
		out[i] = PresignedCacheItem{
			Key:       item.Key,
			Method:    item.Method,
			URL:       m.server.URL + "/" + item.Key,
			ExpiresAt: time.Now().UTC().Add(5 * time.Minute),
		}
	}
	return CachePresignBatchResponse{CacheStoreID: "csh_01JTESTSTORE00000000000001", Items: out}, nil
}

var (
	helperBinOnce sync.Once
	helperBinDir  string
	helperBinPath string
	helperBinErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if helperBinDir != "" {
		_ = os.RemoveAll(helperBinDir)
	}
	os.Exit(code)
}

func buildCacheProgHelperBinary(t *testing.T) string {
	t.Helper()
	helperBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "slo-cacheprog-bin-*")
		if err != nil {
			helperBinErr = err
			return
		}
		helperBinDir = dir
		bin := filepath.Join(dir, "chef-runner-test")
		cmd := exec.Command("go", "build", "-o", bin, "../../../cmd/chef-runner")
		if out, err := cmd.CombinedOutput(); err != nil {
			helperBinErr = errors.New(err.Error() + "\n" + string(out))
			return
		}
		helperBinPath = bin
	})
	if helperBinErr != nil {
		t.Fatalf("build chef-runner binary: %v", helperBinErr)
	}
	return helperBinPath
}

func writeSampleGoModule(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	goMod := "module example.test/cacheprobe\n\ngo 1.24\n"
	probeGo := "package cacheprobe\n\nfunc Value() int { return 42 }\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "probe.go"), []byte(probeGo), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runGoBuildWithBridge(t *testing.T, modDir, runnerBin string, bridge *RemoteCacheBridge, goCacheDir string) {
	t.Helper()
	outBin := filepath.Join(goCacheDir, "sample-bin")
	_ = os.Remove(outBin)
	cmd := exec.Command("go", "build", "-o", outBin, ".")
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(),
		"GOCACHE="+goCacheDir,
		"GOCACHEPROG="+runnerBin+" cacheprog --socket "+bridge.SocketPath(),
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build with GOCACHEPROG failed: %v\n%s", err, string(out))
	}
}

func TestRemoteCacheBridgeCrossNodeGoBuildHitsAndLocalFirst(t *testing.T) {
	cas := newMockRemoteCAS(t)
	runnerBin := buildCacheProgHelperBinary(t)
	modDir := writeSampleGoModule(t)

	// Node A: cold local disk -> populates remote CAS.
	nodeADir := t.TempDir()
	bridgeA, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "a.sock"),
		LocalDir:             nodeADir,
		AttemptID:            "att_node_a",
		FenceToken:           1,
		Plane:                cas,
		RequestTimeout:       5 * time.Second,
		MaxConcurrentUploads: 4,
		UploadQueueSize:      64,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge A: %v", err)
	}
	runGoBuildWithBridge(t, modDir, runnerBin, bridgeA, nodeADir)
	telA := bridgeA.Close(5 * time.Second)
	if telA.RemoteUploadBytes <= 0 || cas.putCount.Load() == 0 {
		t.Fatalf("expected cold build on Node A to upload to remote CAS, got tel=%+v puts=%d", telA, cas.putCount.Load())
	}

	// Node B: fresh empty local disk -> achieves repeatable remote cache hits.
	nodeBDir := t.TempDir()
	bridgeB, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "b.sock"),
		LocalDir:             nodeBDir,
		AttemptID:            "att_node_b",
		FenceToken:           2,
		Plane:                cas,
		RequestTimeout:       5 * time.Second,
		MaxConcurrentUploads: 4,
		UploadQueueSize:      64,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge B: %v", err)
	}
	runGoBuildWithBridge(t, modDir, runnerBin, bridgeB, nodeBDir)
	telB1 := bridgeB.Telemetry()
	if telB1.RemoteHits <= 0 || telB1.RemoteDownloadBytes <= 0 {
		t.Fatalf("expected remote cache hits on fresh Node B, got %+v", telB1)
	}

	// Second build on Node B must hit local disk first without extra remote GETs.
	getsBefore := cas.getCount.Load()
	runGoBuildWithBridge(t, modDir, runnerBin, bridgeB, nodeBDir)
	telB2 := bridgeB.Close(5 * time.Second)
	if telB2.Hits <= telB1.Hits {
		t.Fatalf("expected local-first hits on warm rebuild: before=%d after=%d", telB1.Hits, telB2.Hits)
	}
	if cas.getCount.Load() != getsBefore {
		t.Fatalf("expected local-first lookup to avoid remote GETs on warm rebuild: before=%d after=%d", getsBefore, cas.getCount.Load())
	}
}

func TestRemoteCacheBridgeFailOpenOnOutageAndTimeout(t *testing.T) {
	cas := newMockRemoteCAS(t)
	runnerBin := buildCacheProgHelperBinary(t)
	modDir := writeSampleGoModule(t)

	for _, tc := range []struct {
		name     string
		failMode int32
		delay    time.Duration
		timeout  time.Duration
	}{
		{name: "presign_outage", failMode: 1, timeout: 200 * time.Millisecond},
		{name: "remote_timeout", failMode: 2, delay: 500 * time.Millisecond, timeout: 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cas.failMode.Store(tc.failMode)
			cas.delay = tc.delay
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

			localDir := t.TempDir()
			bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
				SocketPath:           filepath.Join(shortSocketDir(t), "fail.sock"),
				LocalDir:             localDir,
				AttemptID:            "att_failopen",
				FenceToken:           3,
				Plane:                cas,
				RequestTimeout:       tc.timeout,
				MaxConcurrentUploads: 2,
				UploadQueueSize:      16,
				Logger:               logger,
			})
			if err != nil {
				t.Fatalf("StartRemoteCacheBridge: %v", err)
			}
			// Build must still succeed by failing open to local disk.
			runGoBuildWithBridge(t, modDir, runnerBin, bridge, localDir)
			tel := bridge.Close(500 * time.Millisecond)
			if tel.RemoteMisses <= 0 {
				t.Fatalf("expected remote misses during %s, got %+v", tc.name, tel)
			}
			if !strings.Contains(logBuf.String(), "failing open") {
				t.Fatalf("expected warning log about failing open, got %q", logBuf.String())
			}
		})
	}
}

func TestConcurrentAttemptsShareRemoteCASDespiteEphemeralLocalFallback(t *testing.T) {
	cas := newMockRemoteCAS(t)
	runnerBin := buildCacheProgHelperBinary(t)
	modDir := writeSampleGoModule(t)

	cacheMgr, err := cache.NewLocalCacheManager(cache.LocalCacheConfig{Root: t.TempDir(), DefaultQuotaBytes: 512 * 1024 * 1024})
	if err != nil {
		t.Fatalf("NewLocalCacheManager: %v", err)
	}
	ws1, ws2 := shortSocketDir(t), shortSocketDir(t)
	lease1, err := cacheMgr.Acquire("trusted", "src_shared", "shared", ws1)
	if err != nil {
		t.Fatalf("Acquire lease1: %v", err)
	}
	defer func() { _ = lease1.Release() }()
	lease2, err := cacheMgr.Acquire("trusted", "src_shared", "shared", ws2)
	if err != nil {
		t.Fatalf("Acquire lease2: %v", err)
	}
	defer func() { _ = lease2.Release() }()
	if !lease1.Persistent || lease2.Persistent {
		t.Fatalf("expected lease1 persistent=%v lease2 ephemeral=%v", lease1.Persistent, lease2.Persistent)
	}

	// Attempt 1 populates remote CAS.
	bridge1, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(ws1, cacheBridgeSockName),
		LocalDir:             lease1.GoBuildDir,
		AttemptID:            "att_conc_1",
		FenceToken:           1,
		Plane:                cas,
		RequestTimeout:       5 * time.Second,
		MaxConcurrentUploads: 4,
		UploadQueueSize:      64,
	})
	if err != nil {
		t.Fatalf("bridge1: %v", err)
	}
	runGoBuildWithBridge(t, modDir, runnerBin, bridge1, lease1.GoBuildDir)
	_ = bridge1.Close(5 * time.Second)

	// Attempt 2 fell back to ephemeral local disk but still shares remote CAS!
	bridge2, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(ws2, cacheBridgeSockName),
		LocalDir:             lease2.GoBuildDir,
		AttemptID:            "att_conc_2",
		FenceToken:           2,
		Plane:                cas,
		RequestTimeout:       5 * time.Second,
		MaxConcurrentUploads: 4,
		UploadQueueSize:      64,
	})
	if err != nil {
		t.Fatalf("bridge2: %v", err)
	}
	runGoBuildWithBridge(t, modDir, runnerBin, bridge2, lease2.GoBuildDir)
	tel2 := bridge2.Close(5 * time.Second)
	if tel2.RemoteHits <= 0 {
		t.Fatalf("expected ephemeral concurrent attempt to hit shared remote CAS, got %+v", tel2)
	}
}
