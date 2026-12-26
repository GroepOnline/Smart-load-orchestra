package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

func TestBuildWorkerInvalidWorkerConfigClosesResolver(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-invalid-worker-cfg")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConsumerName = ""
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for empty consumer name in relay worker config")
	}
}

func TestServeRelayReturnsServeErrorOnClosedListener(t *testing.T) {
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-closed-listener")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Shards = []int{0}
	cfg.OutboxPollInterval = 10 * time.Millisecond
	cfg.StreamReadBlock = 10 * time.Millisecond
	cfg.StreamClaimInterval = 50 * time.Millisecond

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	worker, authRes, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = authRes.Close() }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	err = serveRelay(
		context.Background(),
		ln,
		valkeyboot.ReadinessCheck(fakeValkeyConn{pin: noopSlotProvider{}}, time.Second),
		cfg,
		worker,
		logger,
	)
	if err == nil || !strings.Contains(err.Error(), "serve ") {
		t.Fatalf("serveRelay err = %v, want serve listener error", err)
	}
}
