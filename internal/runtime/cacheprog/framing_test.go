package cacheprog

import (
	"bytes"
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

	// Sending a partial JSON frame and stalling past FrameReadTimeout causes
	// the server to disconnect c1 and free the connection slot.
	if _, err := c1.Write([]byte(`{"ID":1,`)); err != nil {
		t.Fatalf("write partial frame on c1: %v", err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := c1.Read(buf); err == nil {
		t.Fatal("expected stalled partial-frame connection to be closed after FrameReadTimeout")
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

func TestRemoteCacheBridgeSurvivesIdleBetweenFrames(t *testing.T) {
	frameTimeout := 40 * time.Millisecond
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "idle-between.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_idle_between",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		FrameReadTimeout:     frameTimeout,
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
	var stdout bytes.Buffer
	errCh := make(chan error, 1)
	go func() {
		errCh <- runCacheProgClient(bridge.SocketPath(), pr, &stdout, 100*time.Millisecond)
	}()

	if _, err := pw.Write([]byte(`{"ID":1,"Command":"get","ActionID":"YWJjZA=="}` + "\n")); err != nil {
		t.Fatalf("write first get: %v", err)
	}
	// Simulate a compile/link pause exceeding FrameReadTimeout between requests.
	pause := time.NewTimer(frameTimeout * 3)
	<-pause.C
	pause.Stop()

	if _, err := pw.Write([]byte(`{"ID":2,"Command":"get","ActionID":"YWJjZA=="}` + "\n" + `{"ID":3,"Command":"close"}` + "\n")); err != nil {
		t.Fatalf("write second get + close: %v", err)
	}
	_ = pw.Close()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected cacheprog client to survive idle gap > FrameReadTimeout, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for runCacheProgClient")
	}
	out := stdout.String()
	for _, want := range []string{`"ID":1`, `"ID":2`, `"ID":3`} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected response %s in stdout, got %q", want, out)
		}
	}
}

func TestRemoteCacheBridgeRejectsStalledPutBodyAndWhitespaceFlood(t *testing.T) {
	bridge, err := StartRemoteCacheBridge(context.Background(), RemoteCacheBridgeConfig{
		SocketPath:           filepath.Join(shortSocketDir(t), "stall-ws.sock"),
		LocalDir:             t.TempDir(),
		AttemptID:            "att_stall_ws",
		FenceToken:           1,
		RequestTimeout:       time.Second,
		FrameReadTimeout:     60 * time.Millisecond,
		MaxConcurrentUploads: 1,
		UploadQueueSize:      4,
	})
	if err != nil {
		t.Fatalf("StartRemoteCacheBridge: %v", err)
	}
	defer func() { _ = bridge.Close(time.Second) }()

	// 1. Stalled PUT body past FrameReadTimeout returns error and disconnects.
	c1, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer func() { _ = c1.Close() }()
	d1 := json.NewDecoder(c1)
	var greeting cacheProgResponse
	if err := d1.Decode(&greeting); err != nil {
		t.Fatalf("c1 greeting: %v", err)
	}
	if err := json.NewEncoder(c1).Encode(cacheProgRequest{
		ID:       1,
		Command:  cacheProgCmdPut,
		ActionID: []byte("0123456789abcdef"),
		OutputID: make([]byte, sha256.Size),
		BodySize: 16,
	}); err != nil {
		t.Fatalf("encode put header: %v", err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(time.Second))
	var r1 cacheProgResponse
	if err := d1.Decode(&r1); err != nil || r1.Err == "" {
		t.Fatalf("expected timeout error response for stalled PUT body, got resp=%+v err=%v", r1, err)
	}

	// 2. Leading whitespace flood exceeding header byte limit is rejected.
	c2, err := net.Dial("unix", bridge.SocketPath())
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer func() { _ = c2.Close() }()
	d2 := json.NewDecoder(c2)
	if err := d2.Decode(&greeting); err != nil {
		t.Fatalf("c2 greeting: %v", err)
	}
	_, _ = c2.Write(bytes.Repeat([]byte(" "), int(defaultCacheHeaderMaxBytes)+1))
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	var r2 cacheProgResponse
	if err := d2.Decode(&r2); err != nil || !strings.Contains(r2.Err, "exceeds byte limit") {
		t.Fatalf("expected oversized whitespace error response, got resp=%+v err=%v", r2, err)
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
