package runtime

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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

func TestRunCacheProgCommandAndClientDrainBranches(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := RunCacheProgCommand([]string{"--help"}, strings.NewReader(""), &stdout, &stderr); code != 0 {
		t.Fatalf("expected --help exit 0, got %d", code)
	}
	stderr.Reset()
	if code := RunCacheProgCommand([]string{"--unknown-flag"}, strings.NewReader(""), &stdout, &stderr); code != 2 {
		t.Fatalf("expected bad flag exit 2, got %d", code)
	}
	stderr.Reset()
	if code := RunCacheProgCommand(nil, strings.NewReader(""), &stdout, &stderr); code != 2 {
		t.Fatalf("expected missing --socket exit 2, got %d", code)
	}
	stderr.Reset()
	if code := RunCacheProgCommand([]string{"--socket", filepath.Join(shortSocketDir(t), "missing.sock")}, strings.NewReader(""), &stdout, &stderr); code != 1 {
		t.Fatalf("expected missing socket exit 1, got %d", code)
	}

	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "cmd.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_cmd",
		FenceToken:           1,
		RequestTimeout:       2 * time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer bridge.Close(time.Second)

	stdout.Reset()
	stderr.Reset()
	in := `{"ID":1,"Command":"close"}` + "\n"
	if code := RunCacheProgCommand([]string{"--socket", bridge.SocketPath()}, strings.NewReader(in), &stdout, &stderr); code != 0 {
		t.Fatalf("expected valid cacheprog exit 0, got %d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"KnownCommands"`) {
		t.Fatalf("expected greeting response on stdout, got %q", stdout.String())
	}

	// Cover drainWindow == 0 path.
	stdout.Reset()
	if err := runCacheProgClient(bridge.SocketPath(), strings.NewReader(in), &stdout, 0); err != nil {
		t.Fatalf("runCacheProgClient zero drainWindow: %v", err)
	}

	// Cover drain timeout path after a completed close exchange while stdin stays open:
	// the exchange succeeded, so runCacheProgClient must exit cleanly without error.
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()
	stdout.Reset()
	go func() {
		_, _ = pw.Write([]byte(in))
	}()
	if err := runCacheProgClient(bridge.SocketPath(), pr, &stdout, 20*time.Millisecond); err != nil {
		t.Fatalf("expected nil after completed close exchange with open stdin, got %v", err)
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

func TestPrepareSandboxCachePolicyAndBridgeHelpers(t *testing.T) {
	for _, tc := range []struct {
		policy string
		want   bool
	}{
		{policy: "none", want: true},
		{policy: "disabled", want: true},
		{policy: "ephemeral", want: true},
		{policy: "off", want: true},
		{policy: "  DISABLED ", want: true},
		{policy: "shared", want: false},
		{policy: "", want: false},
	} {
		if got := cachePolicyDisablesRemoteCache(tc.policy); got != tc.want {
			t.Fatalf("cachePolicyDisablesRemoteCache(%q)=%v, want %v", tc.policy, got, tc.want)
		}
	}

	if _, err := quoteGoArg(`both ' and "`); err == nil {
		t.Fatalf("expected quoteGoArg error for arg with both quotes")
	}
	if _, err := formatGoCacheProg(`bad ' " bin`, "/tmp/s.sock"); err == nil {
		t.Fatalf("expected formatGoCacheProg error for unquotable binary path")
	}

	ws := shortSocketDir(t)
	att := Attempt{ID: "att_prep", FenceToken: 3}
	cacheCfg := &AttemptCacheConfig{CacheStoreID: "csh_01JTESTSTORE00000000000001", PresignTTLSec: 60, PartSizeBytes: 1024, Mode: "read_write"}

	// Nil cache config, disabled policy, and non-presign plane all skip bridge.
	pOnly := &jobImpactPreparer{plane: stubJobPlaneOnly{}, probeTimeout: time.Second}
	if b, prog, bin, err := pOnly.startAttemptCacheBridge(att, AttemptJob{CachePolicy: "shared"}, ws, nil); err != nil || b != nil || prog != "" || bin != "" {
		t.Fatalf("expected nil bridge when job.Cache is nil, got %v %q %q %v", b, prog, bin, err)
	}
	if b, _, _, err := pOnly.startAttemptCacheBridge(att, AttemptJob{CachePolicy: "disabled", Cache: cacheCfg}, ws, nil); err != nil || b != nil {
		t.Fatalf("expected nil bridge when policy disables remote cache, got %v %v", b, err)
	}
	if b, _, _, err := pOnly.startAttemptCacheBridge(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, ws, nil); err != nil || b != nil {
		t.Fatalf("expected nil bridge when plane lacks presign support, got %v %v", b, err)
	}

	// Default binary, nil lease, zero timeout/concurrency -> starts bridge and wires env + finalize.
	pFull := &jobImpactPreparer{plane: stubJobAndCachePlane{}, probeTimeout: 2 * time.Second}
	env, bridge, extraRO, finalize, err := pFull.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, ws, nil)
	if err != nil || bridge == nil || finalize == nil || len(extraRO) != 1 {
		t.Fatalf("prepareAttemptEnvAndCache failed: bridge=%v extraRO=%v err=%v", bridge, extraRO, err)
	}
	foundProg := false
	for _, kv := range env {
		if strings.HasPrefix(kv, goCacheProgEnvVarName+"=") {
			foundProg = true
		}
	}
	if !foundProg {
		t.Fatalf("expected GOCACHEPROG in env, got %v", env)
	}
	if tel := finalize(); tel == nil {
		t.Fatalf("expected non-nil telemetry from finalize")
	}

	// Explicit lease + unquotable binary path triggers formatGoCacheProg error cleanup branch.
	pBadBin := &jobImpactPreparer{
		plane:                  stubJobAndCachePlane{},
		probeTimeout:           time.Second,
		cacheRequestTimeout:    time.Second,
		cacheUploadConcurrency: 2,
		cacheProgBinary:        `bad ' " bin`,
	}
	lease := &CacheLease{GoBuildDir: filepath.Join(ws, "leased-go-build"), GoModDir: filepath.Join(ws, "mod"), XDGDir: filepath.Join(ws, "xdg")}
	if _, _, _, _, err := pBadBin.prepareAttemptEnvAndCache(att, AttemptJob{CachePolicy: "shared", Cache: cacheCfg}, shortSocketDir(t), lease); err == nil {
		t.Fatalf("expected error for unquotable CacheProgBinary")
	}
}

func TestRemoteCacheBridgeConfigValidationAndProtocolEdges(t *testing.T) {
	base := RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "v.sock"),
		LocalDir:             t.TempDir(),
		RequestTimeout:       time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      1,
	}
	for _, tc := range []struct {
		name   string
		mutate func(*RemoteCacheBridgeConfig)
	}{
		{name: "empty_socket", mutate: func(c *RemoteCacheBridgeConfig) { c.SocketPath = "" }},
		{name: "empty_local_dir", mutate: func(c *RemoteCacheBridgeConfig) { c.LocalDir = "" }},
		{name: "zero_timeout", mutate: func(c *RemoteCacheBridgeConfig) { c.RequestTimeout = 0 }},
		{name: "zero_workers", mutate: func(c *RemoteCacheBridgeConfig) { c.MaxConcurrentUploads = 0 }},
		{name: "zero_queue", mutate: func(c *RemoteCacheBridgeConfig) { c.UploadQueueSize = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			if _, err := StartRemoteCacheBridge(context.Background(), cfg); err == nil {
				t.Fatalf("expected config validation error for %s", tc.name)
			}
		})
	}

	bridge, err := StartRemoteCacheBridge(context.Background(), base)
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer bridge.Close(time.Second)

	// Exercise serveConn unknown command, empty get/put IDs, malformed local metadata, and bad PUT body.
	if err := os.WriteFile(filepath.Join(bridge.actDir, "aabb"), []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bridge.actDir, "ccdd"), []byte(`{"output_id":"eeff","size":5}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := bridge.lookupLocal("aabb"); ok {
		t.Fatalf("expected malformed local metadata to miss")
	}
	if _, _, ok := bridge.lookupLocal("ccdd"); ok {
		t.Fatalf("expected missing local object to miss")
	}
	if resp := bridge.hitResponse(1, cacheActionEntry{OutputIDHex: "zz"}, "/tmp/x"); !resp.Miss {
		t.Fatalf("expected invalid hex in hitResponse to return Miss")
	}

	conn, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial unix: %v", err)
	}
	defer func() { _ = conn.Close() }()
	dec := json.NewDecoder(conn)
	enc := json.NewEncoder(conn)
	var greeting cacheProgResponse
	if err := dec.Decode(&greeting); err != nil {
		t.Fatalf("decode greeting: %v", err)
	}
	// Unknown command
	_ = enc.Encode(cacheProgRequest{ID: 1, Command: "bogus"})
	var r1 cacheProgResponse
	if err := dec.Decode(&r1); err != nil || !strings.Contains(r1.Err, "unknown command") {
		t.Fatalf("expected unknown command err, got %+v err=%v", r1, err)
	}
	// Get with empty ActionID
	_ = enc.Encode(cacheProgRequest{ID: 2, Command: cacheProgCmdGet})
	var r2 cacheProgResponse
	if err := dec.Decode(&r2); err != nil || !r2.Miss {
		t.Fatalf("expected empty ActionID get miss, got %+v err=%v", r2, err)
	}
	// Put with empty IDs
	_ = enc.Encode(cacheProgRequest{ID: 3, Command: cacheProgCmdPut})
	var r3 cacheProgResponse
	if err := dec.Decode(&r3); err != nil || r3.Err == "" {
		t.Fatalf("expected empty IDs put error, got %+v err=%v", r3, err)
	}
	// Put with BodySize > 0 followed by malformed JSON body
	_ = enc.Encode(cacheProgRequest{ID: 4, Command: cacheProgCmdPut, ActionID: []byte{1}, OutputID: []byte{2}, BodySize: 4})
	_, _ = conn.Write([]byte("not-json\n"))
	var r4 cacheProgResponse
	if err := dec.Decode(&r4); err != nil || r4.Err == "" {
		t.Fatalf("expected malformed body error, got %+v err=%v", r4, err)
	}
}

func TestCacheUploadPoolConnTrackerAndHexID(t *testing.T) {
	if isValidHexID("") || isValidHexID("abc") || isValidHexID("zzzz") || !isValidHexID("09afAF") {
		t.Fatalf("unexpected isValidHexID results")
	}

	tracker := newCacheConnTracker()
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	if !tracker.add(c1) {
		t.Fatalf("expected add before closeAll to succeed")
	}
	tracker.closeAll()
	if tracker.add(c2) {
		t.Fatalf("expected add after closeAll to fail")
	}

	// Upload pool queue-full warning + drainTimeout expiry + zero drainTimeout branches.
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	started := make(chan struct{})
	release := make(chan struct{})
	pool := newCacheUploadPool(1, 1, func(cacheUploadTask) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
	})
	pool.enqueue(cacheUploadTask{actionHex: "01"}, logger)
	<-started
	pool.enqueue(cacheUploadTask{actionHex: "02"}, logger)
	pool.enqueue(cacheUploadTask{actionHex: "03"}, logger)
	if !strings.Contains(logBuf.String(), "queue full") {
		t.Fatalf("expected queue full warning, got %q", logBuf.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-ctx.Done()
		close(release)
	}()
	pool.closeAndDrain(15*time.Millisecond, cancel)

	poolZero := newCacheUploadPool(1, 1, func(cacheUploadTask) {})
	_, cancelZero := context.WithCancel(context.Background())
	poolZero.closeAndDrain(0, cancelZero)
}

func TestRemoteCacheBridgeFetchAndUploadErrorBranches(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1: // malformed action JSON
			_, _ = w.Write([]byte("{bad"))
		case 2: // oversized object metadata
			_ = json.NewEncoder(w).Encode(cacheActionEntry{OutputIDHex: "aabb", Size: 999999})
		case 3: // valid action, object GET 500
			if strings.Contains(r.URL.Path, "action") {
				_ = json.NewEncoder(w).Encode(cacheActionEntry{OutputIDHex: "aabb", Size: 4})
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		case 4: // valid action, object GET wrong size
			if strings.Contains(r.URL.Path, "action") {
				_ = json.NewEncoder(w).Encode(cacheActionEntry{OutputIDHex: "aabb", Size: 4})
				return
			}
			_, _ = w.Write([]byte("12"))
		case 5: // PUT object 500
			w.WriteHeader(http.StatusInternalServerError)
		case 6: // PUT object 200, PUT action 500
			if strings.Contains(r.URL.Path, "output") {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		case 7: // GET exceeds maxBytes
			_, _ = w.Write([]byte("0123456789abcdef"))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	var presignMode atomic.Int32
	plane := stubJobAndCachePlane{
		presign: func(_ context.Context, _ string, _ int64, items []CachePresignItem) (CachePresignBatchResponse, error) {
			if presignMode.Load() == 1 && strings.Contains(items[0].Key, "output") {
				return CachePresignBatchResponse{}, errors.New("obj presign failed")
			}
			if presignMode.Load() == 2 {
				return CachePresignBatchResponse{Items: []PresignedCacheItem{{Key: items[0].Key, Method: items[0].Method, URL: srv.URL + "/" + items[0].Key}}}, nil
			}
			out := make([]PresignedCacheItem, len(items))
			for i, it := range items {
				out[i] = PresignedCacheItem{
					Key:     it.Key,
					Method:  it.Method,
					URL:     srv.URL + "/" + it.Key,
					Headers: map[string]string{"X-Test": "1", "Content-Length": "999"},
				}
			}
			return CachePresignBatchResponse{CacheStoreID: "csh_01JTESTSTORE00000000000001", Items: out}, nil
		},
	}

	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "err.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_err",
		FenceToken:           1,
		Plane:                plane,
		RequestTimeout:       2 * time.Second,
		TransferTimeout:      2 * time.Second,
		MaxObjectBytes:       128,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer bridge.Close(time.Second)

	actHex := hex.EncodeToString([]byte("act1"))
	for _, m := range []int32{1, 2, 3, 4} {
		mode.Store(m)
		if _, _, ok := bridge.fetchRemote(actHex); ok {
			t.Fatalf("expected fetchRemote mode %d to fail open", m)
		}
	}
	mode.Store(3)
	presignMode.Store(1)
	if _, _, ok := bridge.fetchRemote(actHex); ok {
		t.Fatalf("expected object presign failure to fail open")
	}

	// Direct httpGet / httpPut error & header branches.
	mode.Store(7)
	if _, _, err := bridge.httpGet(context.Background(), PresignedCacheItem{URL: srv.URL + "/big", Headers: map[string]string{"X-A": "b"}}, 4); err == nil {
		t.Fatalf("expected httpGet maxBytes overflow error")
	}
	if _, _, err := bridge.httpGet(context.Background(), PresignedCacheItem{URL: "://bad-url"}, 0); err == nil {
		t.Fatalf("expected httpGet invalid URL error")
	}
	if err := bridge.httpPut(context.Background(), PresignedCacheItem{URL: "://bad-url"}, []byte("x")); err == nil {
		t.Fatalf("expected httpPut invalid URL error")
	}

	// uploadRemote error branches: missing file, short presign batch, object PUT 500, action PUT 500.
	presignMode.Store(0)
	bridge.uploadRemote(cacheUploadTask{actionHex: actHex, outputHex: "aabb", objPath: filepath.Join(t.TempDir(), "missing"), metaBytes: []byte("{}")})
	objFile := filepath.Join(t.TempDir(), "obj")
	if err := os.WriteFile(objFile, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	presignMode.Store(2)
	bridge.uploadRemote(cacheUploadTask{actionHex: actHex, outputHex: "aabb", objPath: objFile, metaBytes: []byte("{}")})
	presignMode.Store(0)
	mode.Store(5)
	bridge.uploadRemote(cacheUploadTask{actionHex: actHex, outputHex: "aabb", objPath: objFile, metaBytes: []byte("{}")})
	mode.Store(6)
	bridge.uploadRemote(cacheUploadTask{actionHex: actHex, outputHex: "aabb", objPath: objFile, metaBytes: []byte("{}")})
}
