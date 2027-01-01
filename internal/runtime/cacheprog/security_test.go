package cacheprog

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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRemoteCacheBridgeRejectsPathTraversalOutputID(t *testing.T) {
	cas := newMockRemoteCAS(t)
	actionID := []byte("0123456789abcdef")
	actionHex := hex.EncodeToString(actionID)
	cas.mu.Lock()
	cas.objects[cacheCASActionPrefix+actionHex] = []byte(`{"output_id":"../../escape","size":4,"time_unix_nano":1}`)
	cas.objects[cacheCASOutputPrefix+"../../escape"] = []byte("pwn!")
	cas.mu.Unlock()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	localDir := t.TempDir()
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "traversal.sock"),
		LocalDir:             localDir,
		AttemptID:            "att_traversal",
		FenceToken:           1,
		Plane:                cas,
		RequestTimeout:       2 * time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
		Logger:               logger,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	resp := bridge.handleGet(cacheProgRequest{ID: 1, Command: cacheProgCmdGet, ActionID: actionID})
	if !resp.Miss {
		t.Fatalf("expected Miss for traversal output_id, got %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(localDir, "escape")); !os.IsNotExist(err) {
		t.Fatalf("traversal file should not exist outside objDir: stat err=%v", err)
	}
	if !strings.Contains(logBuf.String(), "malformed") {
		t.Fatalf("expected malformed metadata warning log, got %q", logBuf.String())
	}
}

func TestRemoteCacheBridgeCloseDoesNotHangWithOpenClient(t *testing.T) {
	sockPath := filepath.Join(shortSocketDir(t), "open-client.sock")
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           sockPath,
		LocalDir:             t.TempDir(),
		AttemptID:            "att_open_client",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}

	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial bridge socket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// Read initial greeting so serveConn is actively blocked in dec.Decode.
	var greeting cacheProgResponse
	if err := json.NewDecoder(conn).Decode(&greeting); err != nil {
		t.Fatalf("decode greeting: %v", err)
	}

	closed := make(chan struct{})
	go func() {
		_ = bridge.Close(100 * time.Millisecond)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("RemoteCacheBridge.Close hung while GOCACHEPROG client kept socket open")
	}
}

func TestStartRemoteCacheBridgeEnforcesSocketDirPermissions(t *testing.T) {
	base := shortSocketDir(t)
	looseDir := filepath.Join(base, "loose")
	if err := os.MkdirAll(looseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(looseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(looseDir, "bridge.sock")
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           sockPath,
		LocalDir:             t.TempDir(),
		AttemptID:            "att_perms",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	dirInfo, err := os.Stat(looseDir)
	if err != nil {
		t.Fatalf("stat socket dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("expected socket parent dir mode 0700, got %04o", perm)
	}
	sockInfo, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := sockInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket mode 0600, got %04o", perm)
	}
}

func TestFormatGoCacheProgQuotesPathsWithSpaces(t *testing.T) {
	got, err := FormatGoCacheProg("/opt/chef runner/bin/chef-runner", "/tmp/ws with space/cacheprog.sock")
	if err != nil {
		t.Fatalf("FormatGoCacheProg: %v", err)
	}
	want := "'/opt/chef runner/bin/chef-runner' cacheprog --socket '/tmp/ws with space/cacheprog.sock'"
	if got != want {
		t.Fatalf("FormatGoCacheProg = %q, want %q", got, want)
	}
	if _, err := FormatGoCacheProg(`/tmp/bad'"path`, "/tmp/s.sock"); err == nil {
		t.Fatal("expected error when path contains both single and double quotes")
	}

	// End-to-end check with real `go build` and a space in the socket path.
	cas := newMockRemoteCAS(t)
	runnerBin := buildCacheProgHelperBinary(t)
	modDir := writeSampleGoModule(t)
	sockDir := filepath.Join(shortSocketDir(t), "dir with space")
	localDir := t.TempDir()
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(sockDir, "cache prog.sock"),
		LocalDir:             localDir,
		AttemptID:            "att_space",
		FenceToken:           1,
		Plane:                cas,
		RequestTimeout:       5 * time.Second,
		MaxConcurrentUploads: 2,
		UploadQueueSize:      32,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(2 * time.Second) }()

	prog, err := FormatGoCacheProg(runnerBin, bridge.SocketPath())
	if err != nil {
		t.Fatalf("FormatGoCacheProg: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", filepath.Join(localDir, "out-bin"), ".")
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(), "GOCACHE="+localDir, "GOCACHEPROG="+prog)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build with space in GOCACHEPROG failed: %v\n%s", err, string(out))
	}
}

func TestRunCacheProgClientReturnsWhenHostClosesWhileStdinOpen(t *testing.T) {
	sockPath := filepath.Join(shortSocketDir(t), "host-close.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		_, _ = conn.Write([]byte("{\"ID\":0,\"KnownCommands\":[\"get\"]}\n"))
		_ = conn.Close()
	}()

	stdinR, stdinW := io.Pipe()
	t.Cleanup(func() { _ = stdinW.Close() })
	var stdout bytes.Buffer

	errCh := make(chan error, 1)
	go func() {
		errCh <- RunCacheProgClient(sockPath, stdinR, &stdout)
	}()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected non-nil error when host closed socket before stdin finished")
		}
		if !strings.Contains(stdout.String(), "KnownCommands") {
			t.Fatalf("expected greeting in stdout, got %q", stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunCacheProgClient hung after host closed socket while stdin remained open")
	}
}

type failingReader struct {
	err error
}

func (f failingReader) Read(_ []byte) (int, error) { return 0, f.err }

type failingWriter struct {
	err error
}

func (f failingWriter) Write(_ []byte) (int, error) { return 0, f.err }

func TestRunCacheProgClientPropagatesStdinErrorOnAllExitPaths(t *testing.T) {
	sockPath := filepath.Join(shortSocketDir(t), "stdin-err.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		for range 2 {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			_, _ = conn.Write([]byte("{\"ID\":0,\"KnownCommands\":[\"get\"]}\n"))
			_ = conn.Close()
		}
	}()

	errStdin := errors.New("injected stdin read failure")
	var stdout bytes.Buffer
	if err := RunCacheProgClient(sockPath, failingReader{err: errStdin}, &stdout); !errors.Is(err, errStdin) {
		t.Fatalf("expected stdin error when host closes cleanly, got %v", err)
	}

	errStdout := errors.New("injected stdout write failure")
	if err := RunCacheProgClient(sockPath, failingReader{err: errStdin}, failingWriter{err: errStdout}); !errors.Is(err, errStdout) || !errors.Is(err, errStdin) {
		t.Fatalf("expected joined stdout and stdin errors, got %v", err)
	}
}

type delayedBodyDoer struct {
	inner       Doer
	actionDelay time.Duration
	objectDelay time.Duration
}

func (d delayedBodyDoer) Do(req *http.Request) (*http.Response, error) {
	delay := d.actionDelay
	if strings.Contains(req.URL.Path, cacheCASOutputPrefix) {
		delay = d.objectDelay
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
	}
	return d.inner.Do(req)
}

func TestRemoteCacheBridgeObjectDownloadGetsDedicatedTimeout(t *testing.T) {
	cas := newMockRemoteCAS(t)
	actionID := []byte("0123456789abcdef")
	outputID := []byte("fedcba9876543210")
	actionHex := hex.EncodeToString(actionID)
	outputHex := hex.EncodeToString(outputID)
	payload := []byte("compiled-object-payload")
	meta, err := json.Marshal(cacheActionEntry{
		OutputIDHex:  outputHex,
		Size:         int64(len(payload)),
		TimeUnixNano: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	cas.mu.Lock()
	cas.objects[cacheCASActionPrefix+actionHex] = meta
	cas.objects[cacheCASOutputPrefix+outputHex] = payload
	cas.mu.Unlock()

	// Metadata GET (60ms) + object GET (110ms) = 170ms > RequestTimeout (90ms),
	// but each request gets its own timeout and object GET uses TransferTimeout (250ms).
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "ded-timeout.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_ded_timeout",
		FenceToken:           1,
		Plane:                cas,
		HTTPClient:           delayedBodyDoer{inner: http.DefaultClient, actionDelay: 60 * time.Millisecond, objectDelay: 110 * time.Millisecond},
		RequestTimeout:       90 * time.Millisecond,
		TransferTimeout:      250 * time.Millisecond,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	resp := bridge.handleGet(cacheProgRequest{ID: 1, Command: cacheProgCmdGet, ActionID: actionID})
	if resp.Miss {
		t.Fatalf("expected cache hit with dedicated object transfer timeout, got Miss")
	}
	got, err := os.ReadFile(resp.DiskPath)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("cached object mismatch: err=%v got=%q want=%q", err, got, payload)
	}
}

func TestRemoteCacheBridgeBoundsRemoteResponseSize(t *testing.T) {
	cas := newMockRemoteCAS(t)
	actionID := []byte("0123456789abcdef")
	outputID := []byte("fedcba9876543210")
	actionHex := hex.EncodeToString(actionID)
	outputHex := hex.EncodeToString(outputID)
	oversized := bytes.Repeat([]byte("A"), 128)
	// Metadata claims 32 bytes, but remote server returns 128 bytes (> MaxObjectBytes=64).
	meta, err := json.Marshal(cacheActionEntry{
		OutputIDHex:  outputHex,
		Size:         32,
		TimeUnixNano: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	cas.mu.Lock()
	cas.objects[cacheCASActionPrefix+actionHex] = meta
	cas.objects[cacheCASOutputPrefix+outputHex] = oversized
	cas.mu.Unlock()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	localDir := t.TempDir()
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "max-bytes.sock"),
		LocalDir:             localDir,
		AttemptID:            "att_max_bytes",
		FenceToken:           1,
		Plane:                cas,
		RequestTimeout:       2 * time.Second,
		MaxObjectBytes:       64,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
		Logger:               logger,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	resp := bridge.handleGet(cacheProgRequest{ID: 1, Command: cacheProgCmdGet, ActionID: actionID})
	if !resp.Miss {
		t.Fatalf("expected Miss when remote object exceeds MaxObjectBytes, got %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(bridge.objDir, outputHex)); !os.IsNotExist(err) {
		t.Fatalf("oversized remote object must not be written locally, stat err=%v", err)
	}
	if !strings.Contains(logBuf.String(), "exceeds 64 bytes") {
		t.Fatalf("expected size-limit warning log, got %q", logBuf.String())
	}
}

func TestRemoteCacheBridgePutWriteFailureDoesNotLeakHostPath(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	localDir := t.TempDir()
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "write-fail.sock"),
		LocalDir:             localDir,
		AttemptID:            "att_write_fail",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
		Logger:               logger,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	actionID := []byte("0123456789abcdef")
	outputID := []byte("fedcba9876543210")
	actionHex := hex.EncodeToString(actionID)
	outputHex := hex.EncodeToString(outputID)

	// 1. Object write failure: remove objDir so writeFileAtomic fails with a path error.
	if err := os.RemoveAll(bridge.objDir); err != nil {
		t.Fatalf("remove objDir: %v", err)
	}
	objResp := bridge.handlePut(cacheProgRequest{
		ID:       1,
		Command:  cacheProgCmdPut,
		ActionID: actionID,
		OutputID: outputID,
	}, []byte("object-payload"))
	if objResp.Err != "cache object write failed" {
		t.Fatalf("expected generic object write error, got %q", objResp.Err)
	}
	if strings.Contains(objResp.Err, localDir) || strings.Contains(objResp.Err, string(filepath.Separator)) {
		t.Fatalf("object write error leaked host path: %q", objResp.Err)
	}
	objLogs := logBuf.String()
	if !strings.Contains(objLogs, "local cache object write failed") || !strings.Contains(objLogs, actionHex) || !strings.Contains(objLogs, outputHex) || !strings.Contains(objLogs, localDir) {
		t.Fatalf("expected internal warning log with full context, got %q", objLogs)
	}

	// 2. Metadata write failure: restore objDir and remove actDir so metadata writeFileAtomic fails.
	if err := os.MkdirAll(bridge.objDir, 0o700); err != nil {
		t.Fatalf("recreate objDir: %v", err)
	}
	if err := os.RemoveAll(bridge.actDir); err != nil {
		t.Fatalf("remove actDir: %v", err)
	}
	logBuf.Reset()
	metaResp := bridge.handlePut(cacheProgRequest{
		ID:       2,
		Command:  cacheProgCmdPut,
		ActionID: actionID,
		OutputID: outputID,
	}, []byte("object-payload"))
	if metaResp.Err != "cache metadata write failed" {
		t.Fatalf("expected generic metadata write error, got %q", metaResp.Err)
	}
	if strings.Contains(metaResp.Err, localDir) || strings.Contains(metaResp.Err, string(filepath.Separator)) {
		t.Fatalf("metadata write error leaked host path: %q", metaResp.Err)
	}
	metaLogs := logBuf.String()
	if !strings.Contains(metaLogs, "local cache metadata write failed") || !strings.Contains(metaLogs, actionHex) || !strings.Contains(metaLogs, outputHex) || !strings.Contains(metaLogs, localDir) {
		t.Fatalf("expected internal warning log with full context, got %q", metaLogs)
	}
}

type signedURLPresignPlane struct {
	baseURL string
}

func (p signedURLPresignPlane) PresignCacheBatch(_ context.Context, _ string, _ int64, items []CachePresignItem) (CachePresignBatchResponse, error) {
	out := make([]PresignedCacheItem, len(items))
	for i, item := range items {
		out[i] = PresignedCacheItem{
			Key:       item.Key,
			Method:    item.Method,
			URL:       p.baseURL + "/" + item.Key + "?X-Amz-Credential=AKIASECRETKEY&X-Amz-Signature=deadbeefsecret999#fragsecret",
			ExpiresAt: time.Now().UTC().Add(5 * time.Minute),
		}
	}
	return CachePresignBatchResponse{CacheStoreID: "csh_01JTESTREDACT0000000000001", Items: out}, nil
}

type urlErrorDoer struct{}

func (urlErrorDoer) Do(req *http.Request) (*http.Response, error) {
	return nil, &url.Error{
		Op:  req.Method,
		URL: req.URL.String(),
		Err: context.DeadlineExceeded,
	}
}

func TestRemoteCacheBridgeRedactsPresignedURLsInLogs(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "redact.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_redact",
		FenceToken:           1,
		Plane:                signedURLPresignPlane{baseURL: "https://cacheuser:cachepass@cas.example.test"},
		HTTPClient:           urlErrorDoer{},
		RequestTimeout:       time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
		Logger:               logger,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}

	actionID := []byte("0123456789abcdef")
	outputID := []byte("fedcba9876543210")

	// Trigger remote GET failure (fetchRemote).
	resp := bridge.handleGet(cacheProgRequest{ID: 1, Command: cacheProgCmdGet, ActionID: actionID})
	if !resp.Miss {
		t.Fatalf("expected Miss on remote GET failure, got %+v", resp)
	}

	// Trigger remote PUT failure (uploadRemote) and drain workers.
	putResp := bridge.handlePut(cacheProgRequest{ID: 2, Command: cacheProgCmdPut, ActionID: actionID, OutputID: outputID}, []byte("payload"))
	if putResp.Err != "" {
		t.Fatalf("expected local put to succeed despite remote upload error, got %q", putResp.Err)
	}
	_ = bridge.Close(2 * time.Second)

	logs := logBuf.String()
	for _, secret := range []string{"AKIASECRETKEY", "deadbeefsecret999", "X-Amz-Signature", "cacheuser:cachepass", "fragsecret", "?"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("cache transfer warning log leaked sensitive URL component %q: %s", secret, logs)
		}
	}
	if !strings.Contains(logs, "https://cas.example.test/gocache/v1/action/") {
		t.Fatalf("expected redacted action URL in logs, got %s", logs)
	}
	if !strings.Contains(logs, "https://cas.example.test/gocache/v1/output/") {
		t.Fatalf("expected redacted output URL in logs, got %s", logs)
	}
}

type trackingPipeReader struct {
	*os.File
	readExited chan struct{}
}

func (r *trackingPipeReader) Read(p []byte) (int, error) {
	n, err := r.File.Read(p)
	if err != nil {
		select {
		case <-r.readExited:
		default:
			close(r.readExited)
		}
	}
	return n, err
}

func TestRunCacheProgClientDoesNotLeakStdinGoroutineOnBridgeClose(t *testing.T) {
	sockPath := filepath.Join(shortSocketDir(t), "no-leak.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		_, _ = conn.Write([]byte("{\"ID\":0,\"KnownCommands\":[\"get\",\"close\"]}\n"))
		_ = conn.Close()
	}()

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	t.Cleanup(func() {
		_ = pr.Close()
		_ = pw.Close()
	})
	tracker := &trackingPipeReader{File: pr, readExited: make(chan struct{})}
	var stdout bytes.Buffer

	err = runCacheProgClient(sockPath, tracker, &stdout, 20*time.Millisecond)
	if err == nil {
		t.Fatal("expected error when host closed socket before close command or stdin EOF")
	}
	select {
	case <-tracker.readExited:
	case <-time.After(time.Second):
		t.Fatal("stdin copy goroutine remained blocked after runCacheProgClient returned")
	}
}

func TestRunCacheProgClientSucceedsAfterCloseExchangeWhenStdinStaysOpen(t *testing.T) {
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "close-open.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_close_open",
		FenceToken:           1,
		RequestTimeout:       2 * time.Second,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	t.Cleanup(func() {
		_ = pr.Close()
		_ = pw.Close()
	})
	tracker := &trackingPipeReader{File: pr, readExited: make(chan struct{})}
	var stdout bytes.Buffer

	// Send a get + close exchange and intentionally keep pw open past the drain window.
	if _, err := pw.Write([]byte(`{"ID":1,"Command":"get","ActionID":"YWJjZA=="}` + "\n" + `{"ID":2,"Command":"close"}` + "\n")); err != nil {
		t.Fatalf("write requests: %v", err)
	}

	if err := runCacheProgClient(bridge.SocketPath(), tracker, &stdout, 20*time.Millisecond); err != nil {
		t.Fatalf("expected successful close exchange with open stdin to return nil, got %v", err)
	}
	select {
	case <-tracker.readExited:
	case <-time.After(time.Second):
		t.Fatal("stdin copy goroutine leaked after successful close exchange with open stdin")
	}
	if !strings.Contains(stdout.String(), `"ID":2`) {
		t.Fatalf("expected close response in stdout, got %q", stdout.String())
	}
}
