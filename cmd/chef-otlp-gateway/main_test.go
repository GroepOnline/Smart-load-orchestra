package main

import (
	"context"
	"testing"
	"time"
)

func TestRunRequiresListenAddress(t *testing.T) {
	t.Setenv("CHEF_OTLP_GATEWAY_LISTEN_ADDR", "")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("expected error when listen address is unset")
	}
}

func TestRunStartsAndShutsDownGracefully(t *testing.T) {
	t.Setenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN", "test-gateway-token")
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	if err := run(ctx, []string{"--listen", "127.0.0.1:0"}); err != nil {
		t.Fatalf("run: %v", err)
	}
}
