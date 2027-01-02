package cacheprog

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	payload := []byte("compiled-object-payload")
	outputSum := sha256.Sum256(payload)
	outputID := outputSum[:]
	actionHex := hex.EncodeToString(actionID)
	outputHex := hex.EncodeToString(outputID)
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
	payload := []byte("object-payload")
	outputSum := sha256.Sum256(payload)
	outputID := outputSum[:]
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
	payload := []byte("payload")
	outputSum := sha256.Sum256(payload)
	outputID := outputSum[:]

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

func TestRemoteCacheBridgeRejectsOversizedHeaderAndBodyFrames(t *testing.T) {
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "bounded.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_bounded",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		MaxObjectBytes:       64,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	dial := func() (net.Conn, *json.Decoder, *json.Encoder) {
		conn, dialErr := net.Dial("unix", bridge.SocketPath())
		if dialErr != nil {
			t.Fatalf("dial unix: %v", dialErr)
		}
		t.Cleanup(func() { _ = conn.Close() })
		dec := json.NewDecoder(conn)
		var greeting cacheProgResponse
		if decErr := dec.Decode(&greeting); decErr != nil {
			t.Fatalf("decode greeting: %v", decErr)
		}
		return conn, dec, json.NewEncoder(conn)
	}

	// 1. Oversized JSON header (> 64 KiB) receives error and disconnects.
	c1, d1, _ := dial()
	prefix := `{"ID":1,"Command":"`
	padLen := int(defaultCacheHeaderMaxBytes) + 1 - len(prefix)
	bigHeader := prefix + strings.Repeat("a", padLen)
	_, _ = c1.Write([]byte(bigHeader))
	var r1 cacheProgResponse
	if err := d1.Decode(&r1); err != nil || !strings.Contains(r1.Err, "exceeds byte limit") {
		t.Fatalf("expected oversized header error response, got resp=%+v err=%v", r1, err)
	}
	if err := d1.Decode(&cacheProgResponse{}); err == nil {
		t.Fatal("expected connection to be closed after oversized header")
	}

	// 1b. Adversarial client streaming far more than header limit is disconnected without unbounded reads.
	c1b, d1b, _ := dial()
	_, _ = c1b.Write([]byte(prefix + strings.Repeat("b", int(defaultCacheHeaderMaxBytes)*4) + `"}`))
	var r1b cacheProgResponse
	if err := d1b.Decode(&r1b); err == nil && r1b.Err == "" {
		t.Fatalf("expected error or disconnect on multi-chunk oversized header, got %+v", r1b)
	}

	// 2. Negative BodySize rejected.
	_, d2, e2 := dial()
	_ = e2.Encode(cacheProgRequest{ID: 2, Command: cacheProgCmdPut, ActionID: []byte{1}, OutputID: make([]byte, sha256.Size), BodySize: -1})
	var r2 cacheProgResponse
	if err := d2.Decode(&r2); err != nil || !strings.Contains(r2.Err, "non-negative") {
		t.Fatalf("expected negative body_size error, got resp=%+v err=%v", r2, err)
	}

	// 3. BodySize > MaxObjectBytes rejected before reading body.
	_, d3, e3 := dial()
	_ = e3.Encode(cacheProgRequest{ID: 3, Command: cacheProgCmdPut, ActionID: []byte{1}, OutputID: make([]byte, sha256.Size), BodySize: 65})
	var r3 cacheProgResponse
	if err := d3.Decode(&r3); err != nil || !strings.Contains(r3.Err, "exceeds limit") {
		t.Fatalf("expected body_size limit error, got resp=%+v err=%v", r3, err)
	}

	// 4. Decoded body length != req.BodySize rejected without writing to disk.
	_, d4, e4 := dial()
	actID := []byte("0123456789abcdef")
	shortBody := []byte("abc")
	sum := sha256.Sum256(shortBody)
	_ = e4.Encode(cacheProgRequest{ID: 4, Command: cacheProgCmdPut, ActionID: actID, OutputID: sum[:], BodySize: 10})
	_ = e4.Encode(shortBody)
	var r4 cacheProgResponse
	if err := d4.Decode(&r4); err != nil || !strings.Contains(r4.Err, "mismatch") {
		t.Fatalf("expected body size mismatch error, got resp=%+v err=%v", r4, err)
	}
	if _, err := os.Stat(filepath.Join(bridge.objDir, hex.EncodeToString(sum[:]))); !os.IsNotExist(err) {
		t.Fatalf("mismatched body must not be written to objDir, stat err=%v", err)
	}
}

func TestRemoteCacheBridgeEnforcesSHA256OnPutFetchAndUpload(t *testing.T) {
	cas := newMockRemoteCAS(t)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "cas-sha.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_cas_sha",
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

	actionID := []byte("0123456789abcdef")
	actionHex := hex.EncodeToString(actionID)
	goodBody := []byte("verified-artifact")
	goodSum := sha256.Sum256(goodBody)
	goodHex := hex.EncodeToString(goodSum[:])

	// 1. handlePut rejects non-32-byte OutputID and digest mismatch without writing to disk.
	if resp := bridge.handlePut(cacheProgRequest{ID: 1, Command: cacheProgCmdPut, ActionID: actionID, OutputID: []byte("short")}, goodBody); resp.Err == "" {
		t.Fatalf("expected error for short OutputID, got %+v", resp)
	}
	if resp := bridge.handlePut(cacheProgRequest{ID: 2, Command: cacheProgCmdPut, ActionID: actionID, OutputID: goodSum[:]}, []byte("tampered-artifact")); resp.Err == "" {
		t.Fatalf("expected error for digest mismatch on put, got %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(bridge.objDir, goodHex)); !os.IsNotExist(err) {
		t.Fatalf("tampered put must not write to objDir, stat err=%v", err)
	}

	// 2. fetchRemoteObject discards tampered remote bytes matching size but failing SHA-256.
	tamperedSameLen := bytes.Repeat([]byte("X"), len(goodBody))
	meta, _ := json.Marshal(cacheActionEntry{OutputIDHex: goodHex, Size: int64(len(tamperedSameLen)), TimeUnixNano: 1})
	cas.mu.Lock()
	cas.objects[cacheCASActionPrefix+actionHex] = meta
	cas.objects[cacheCASOutputPrefix+goodHex] = tamperedSameLen
	cas.mu.Unlock()
	if resp := bridge.handleGet(cacheProgRequest{ID: 3, Command: cacheProgCmdGet, ActionID: actionID}); !resp.Miss {
		t.Fatalf("expected cache miss on remote digest mismatch, got %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(bridge.objDir, goodHex)); !os.IsNotExist(err) {
		t.Fatalf("tampered remote object must not be written to objDir, stat err=%v", err)
	}

	// 3. uploadRemote aborts before presigning when local object digest does not match task.outputHex.
	tamperedPath := filepath.Join(bridge.objDir, "local-tampered")
	if err := os.WriteFile(tamperedPath, tamperedSameLen, 0o600); err != nil {
		t.Fatal(err)
	}
	putsBefore := cas.putCount.Load()
	bridge.uploadRemote(cacheUploadTask{actionHex: actionHex, outputHex: goodHex, objPath: tamperedPath, metaBytes: meta})
	if cas.putCount.Load() != putsBefore {
		t.Fatalf("expected uploadRemote to abort on digest mismatch, puts before=%d after=%d", putsBefore, cas.putCount.Load())
	}
}
