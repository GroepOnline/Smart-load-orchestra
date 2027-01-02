package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cacheprog"
)

func shortClientSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cpcli-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func newTestNodeClientForCache(t *testing.T, handler http.HandlerFunc) *NodeClient {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cli, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01JTESTSYSTEM0000000000001",
		Token:            "test-node-bearer-token",
		MaxResponseBytes: 1 << 20,
		RequestTimeout:   5 * time.Second,
		Version:          "0.1.0-test",
	})
	if err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}
	return cli
}

func TestNodeClientPresignCacheBatchValidationAndHTTP(t *testing.T) {
	var gotMethod, gotPath, gotFence, gotIdem string
	var gotBody CachePresignBatchRequest
	var failNext atomic.Bool

	cli := newTestNodeClientForCache(t, func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotFence = r.Header.Get("X-Fence-Token")
		gotIdem = r.Header.Get("Idempotency-Key")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if failNext.Load() {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"type":"about:blank","title":"conflict","status":409,"detail":"fence mismatch"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(CachePresignBatchResponse{
			CacheStoreID: "csh_01JTESTSTORE00000000000001",
			Items: []PresignedCacheItem{{
				Key:       gotBody.Items[0].Key,
				Method:    gotBody.Items[0].Method,
				URL:       "https://cache.example.test/obj",
				ExpiresAt: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC),
			}},
		})
	})

	validItems := []CachePresignItem{{Key: "gocache/v1/action/abcd", Method: http.MethodGet}}
	for _, tc := range []struct {
		name      string
		attemptID string
		fence     int64
		items     []CachePresignItem
	}{
		{name: "bad_attempt_id", attemptID: "../bad", fence: 1, items: validItems},
		{name: "bad_fence", attemptID: "att_1", fence: 0, items: validItems},
		{name: "empty_items", attemptID: "att_1", fence: 1, items: nil},
		{name: "empty_key", attemptID: "att_1", fence: 1, items: []CachePresignItem{{Key: " ", Method: http.MethodGet}}},
		{name: "bad_method", attemptID: "att_1", fence: 1, items: []CachePresignItem{{Key: "k", Method: http.MethodPost}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := cli.PresignCacheBatch(context.Background(), tc.attemptID, tc.fence, tc.items); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	resp, err := cli.PresignCacheBatch(context.Background(), "att_01JTEST", 7, validItems)
	if err != nil {
		t.Fatalf("PresignCacheBatch: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/v1/node/attempts/att_01JTEST/cache/presign" {
		t.Fatalf("unexpected request %s %s", gotMethod, gotPath)
	}
	if gotFence != "7" || gotIdem == "" {
		t.Fatalf("expected fence=7 and non-empty idempotency key, got fence=%q idem=%q", gotFence, gotIdem)
	}
	if resp.CacheStoreID != "csh_01JTESTSTORE00000000000001" || len(resp.Items) != 1 {
		t.Fatalf("unexpected response: %+v", resp)
	}

	failNext.Store(true)
	if _, err := cli.PresignCacheBatch(context.Background(), "att_01JTEST", 7, validItems); err == nil {
		t.Fatalf("expected HTTP 409 error")
	}
}

type stubJobPlaneOnly struct{}

func (stubJobPlaneOnly) GetAttemptJob(context.Context, string) (AttemptJob, error) {
	return AttemptJob{}, nil
}

type stubJobAndCachePlane struct {
	stubJobPlaneOnly
	presign func(context.Context, string, int64, []CachePresignItem) (CachePresignBatchResponse, error)
}

func (s stubJobAndCachePlane) PresignCacheBatch(ctx context.Context, attID string, fence int64, items []CachePresignItem) (CachePresignBatchResponse, error) {
	if s.presign != nil {
		return s.presign(ctx, attID, fence, items)
	}
	return CachePresignBatchResponse{}, nil
}

func TestPrepareAttemptCacheBridgeBranches(t *testing.T) {
	ws := shortClientSocketDir(t)
	att := Attempt{ID: "att_prep", FenceToken: 3}
	cacheCfg := &AttemptCacheConfig{CacheStoreID: "csh_01JTESTSTORE00000000000001", PresignTTLSec: 60, PartSizeBytes: 1024, Mode: "read_write"}

	pOnly := &jobImpactPreparer{plane: stubJobPlaneOnly{}, probeTimeout: time.Second}
	if _, b, extraRO, fin, err := pOnly.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared"}, ws, nil); err != nil || b != nil || len(extraRO) != 0 || fin != nil {
		t.Fatalf("expected nil bridge when job.Cache is nil, got %v %v %v", b, extraRO, err)
	}
	if _, b, _, _, err := pOnly.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "disabled", Cache: cacheCfg}, ws, nil); err != nil || b != nil {
		t.Fatalf("expected nil bridge when policy disables remote cache, got %v %v", b, err)
	}
	if _, b, _, _, err := pOnly.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, ws, nil); err != nil || b != nil {
		t.Fatalf("expected nil bridge when plane lacks presign support, got %v %v", b, err)
	}

	pFull := &jobImpactPreparer{plane: stubJobAndCachePlane{}, probeTimeout: 2 * time.Second}
	env, bridge, extraRO, finalize, err := pFull.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, ws, nil)
	if err != nil || bridge == nil || finalize == nil || len(extraRO) != 2 {
		t.Fatalf("prepareAttemptEnvAndCache failed: bridge=%v extraRO=%v err=%v", bridge, extraRO, err)
	}
	sockPath := bridge.SocketPath()
	if strings.HasPrefix(sockPath, ws+string(filepath.Separator)) || sockPath == ws {
		t.Fatalf("expected cacheprog socket outside workspace %q, got %q", ws, sockPath)
	}
	if extraRO[1] != sockPath {
		t.Fatalf("expected extraRO to bind-mount socket file %q, got %v", sockPath, extraRO)
	}
	foundProg := false
	for _, kv := range env {
		if strings.HasPrefix(kv, cacheprog.GoCacheProgEnvVarName+"=") {
			foundProg = true
		}
	}
	if !foundProg {
		t.Fatalf("expected GOCACHEPROG in env, got %v", env)
	}
	if tel := finalize(); tel == nil {
		t.Fatalf("expected non-nil telemetry from finalize")
	}
	if _, statErr := os.Stat(filepath.Dir(sockPath)); !os.IsNotExist(statErr) {
		t.Fatalf("expected host-managed socket dir %q to be removed on finalize, stat err=%v", filepath.Dir(sockPath), statErr)
	}

	pBadBin := &jobImpactPreparer{
		plane:                  stubJobAndCachePlane{},
		probeTimeout:           time.Second,
		cacheRequestTimeout:    time.Second,
		cacheUploadConcurrency: 2,
		cacheProgBinary:        `bad ' " bin`,
	}
	lease := &CacheLease{GoBuildDir: filepath.Join(ws, "leased-go-build"), GoModDir: filepath.Join(ws, "mod"), XDGDir: filepath.Join(ws, "xdg")}
	if _, _, _, _, err := pBadBin.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, shortClientSocketDir(t), lease); err == nil {
		t.Fatalf("expected error for unquotable CacheProgBinary")
	}
}
