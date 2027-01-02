package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/otlpgateway"
)

func TestServeReturnsListenerError(t *testing.T) {
	gw, err := otlpgateway.New(otlpgateway.Config{
		Auth:   otlpgateway.AuthConfig{BearerTokens: []string{"test-gateway-token"}},
		Client: &http.Client{Timeout: time.Second},
	})
	if err != nil {
		t.Fatalf("otlpgateway.New: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	_ = ln.Close()
	if err := serve(context.Background(), ln, gw); err == nil {
		t.Fatal("expected serve to return error on closed listener")
	}
}

func TestRunVersionFlag(t *testing.T) {
	var out bytes.Buffer
	if err := runWithOutput(context.Background(), []string{"--version"}, &out); err != nil {
		t.Fatalf("runWithOutput(--version): %v", err)
	}
	got := out.String()
	if !strings.HasPrefix(got, "chef-otlp-gateway ") || !strings.Contains(got, "commit=") || !strings.Contains(got, "built=") {
		t.Fatalf("unexpected --version output: %q", got)
	}
}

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

func TestRunErrorPaths(t *testing.T) {
	t.Run("unknown flag", func(t *testing.T) {
		if err := run(context.Background(), []string{"--unknown-flag"}); err == nil {
			t.Fatal("expected error for unknown flag")
		}
	})

	t.Run("invalid env config", func(t *testing.T) {
		t.Setenv("CHEF_OTLP_GATEWAY_LISTEN_ADDR", "127.0.0.1:0")
		t.Setenv("CHEF_OTLP_GATEWAY_QUEUE_SIZE", "not-an-int")
		if err := run(context.Background(), nil); err == nil {
			t.Fatal("expected error for invalid queue size")
		}
	})

	t.Run("missing gateway auth", func(t *testing.T) {
		t.Setenv("CHEF_OTLP_GATEWAY_LISTEN_ADDR", "127.0.0.1:0")
		t.Setenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN", "")
		t.Setenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_ID", "")
		t.Setenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_SECRET", "")
		if err := run(context.Background(), nil); err == nil {
			t.Fatal("expected error when auth credentials are missing")
		}
	})

	t.Run("invalid listen address", func(t *testing.T) {
		t.Setenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN", "test-gateway-token")
		if err := run(context.Background(), []string{"--listen", "127.0.0.1:999999"}); err == nil {
			t.Fatal("expected error for invalid listen port")
		}
	})
}
