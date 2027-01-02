package cacheprog

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRemoteCacheBridgeConnectionLimitAndReadDeadline(t *testing.T) {
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "limit.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_limit",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		FrameReadTimeout:     80 * time.Millisecond,
		MaxConcurrentConns:   1,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	// First connection succeeds and reads greeting.
	c1, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer func() { _ = c1.Close() }()
	var greeting cacheProgResponse
	if err := json.NewDecoder(c1).Decode(&greeting); err != nil {
		t.Fatalf("c1 greeting: %v", err)
	}

	// Second concurrent connection is rejected immediately without killing acceptLoop.
	c2, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer func() { _ = c2.Close() }()
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	if err := json.NewDecoder(c2).Decode(&cacheProgResponse{}); err == nil {
		t.Fatal("expected excess concurrent connection to be closed")
	}

	// Keeping c1 idle past FrameReadTimeout causes server to disconnect c1.
	_ = c1.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := c1.Read(buf); err == nil {
		t.Fatal("expected idle connection to be closed after FrameReadTimeout")
	}

	// Once c1 is gone, a new connection is accepted normally.
	c3, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial c3: %v", err)
	}
	defer func() { _ = c3.Close() }()
	if err := json.NewDecoder(c3).Decode(&greeting); err != nil {
		t.Fatalf("expected c3 to succeed after c1 disconnected: %v", err)
	}
}

func TestStartAttemptBridgeReadOnlySkipsRemoteUploadAndIsolatesSocket(t *testing.T) {
	cas := newMockRemoteCAS(t)
	ws := t.TempDir()
	bridge, _, _, err := StartAttemptBridge(AttemptBridgeStartParams{
		CacheConfig:     &AttemptCacheConfig{CacheStoreID: "csh_01JTESTSTORE00000000000001", PresignTTLSec: 60, PartSizeBytes: 1024, Mode: "read_only"},
		CachePolicy:     "shared",
		Plane:           cas,
		CacheProgBinary: "/usr/bin/true",
		Workspace:       ws,
		AttemptID:       "att_ro",
		FenceToken:      1,
		RequestTimeout:  time.Second,
	})
	if err != nil {
		t.Fatalf("StartAttemptBridge: %v", err)
	}

	sockPath := bridge.SocketPath()
	if strings.HasPrefix(sockPath, ws+string(filepath.Separator)) || sockPath == ws {
		t.Fatalf("expected socket outside workspace %q, got %q", ws, sockPath)
	}
	if _, err := os.Stat(filepath.Join(ws, cacheBridgeSockName)); !os.IsNotExist(err) {
		t.Fatalf("workspace must not contain %s, stat err=%v", cacheBridgeSockName, err)
	}

	body := []byte("local-only-build-artifact")
	sum := sha256.Sum256(body)
	resp := bridge.handlePut(cacheProgRequest{
		ID:       1,
		Command:  cacheProgCmdPut,
		ActionID: []byte("0123456789abcdef"),
		OutputID: sum[:],
		BodySize: int64(len(body)),
	}, body)
	if resp.Err != "" || resp.DiskPath == "" {
		t.Fatalf("expected local put to succeed in read_only mode, got %+v", resp)
	}
	tel := bridge.Close(time.Second)
	if cas.putCount.Load() != 0 || tel.RemoteUploadBytes != 0 {
		t.Fatalf("expected read_only mode to skip remote uploads, puts=%d tel=%+v", cas.putCount.Load(), tel)
	}
	if _, err := os.Stat(filepath.Dir(sockPath)); !os.IsNotExist(err) {
		t.Fatalf("expected host-managed socket dir %q to be removed on Close, stat err=%v", filepath.Dir(sockPath), err)
	}
}
