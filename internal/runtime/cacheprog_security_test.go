package runtime

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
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
	got, err := formatGoCacheProg("/opt/chef runner/bin/chef-runner", "/tmp/ws with space/cacheprog.sock")
	if err != nil {
		t.Fatalf("formatGoCacheProg: %v", err)
	}
	want := "'/opt/chef runner/bin/chef-runner' cacheprog --socket '/tmp/ws with space/cacheprog.sock'"
	if got != want {
		t.Fatalf("formatGoCacheProg = %q, want %q", got, want)
	}
	if _, err := formatGoCacheProg(`/tmp/bad'"path`, "/tmp/s.sock"); err == nil {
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

	prog, err := formatGoCacheProg(runnerBin, bridge.SocketPath())
	if err != nil {
		t.Fatalf("formatGoCacheProg: %v", err)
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
		if err != nil {
			t.Fatalf("RunCacheProgClient returned error: %v", err)
		}
		if !strings.Contains(stdout.String(), "KnownCommands") {
			t.Fatalf("expected greeting in stdout, got %q", stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunCacheProgClient hung after host closed socket while stdin remained open")
	}
}
