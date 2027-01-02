package mobypod

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
)

func TestRunTCPProbeCommand(t *testing.T) {
	t.Parallel()

	t.Run("help exits 0", func(t *testing.T) {
		t.Parallel()
		var stderr bytes.Buffer
		if code := RunTCPProbeCommand([]string{"--help"}, &stderr); code != 0 {
			t.Fatalf("code = %d, want 0", code)
		}
	})

	t.Run("invalid flags exit 2", func(t *testing.T) {
		t.Parallel()
		var stderr bytes.Buffer
		if code := RunTCPProbeCommand([]string{"--addr", ""}, &stderr); code != 2 {
			t.Fatalf("empty addr code = %d, want 2", code)
		}
		if code := RunTCPProbeCommand([]string{"--unknown"}, &stderr); code != 2 {
			t.Fatalf("unknown flag code = %d, want 2", code)
		}
	})

	t.Run("open listener succeeds with exit 0", func(t *testing.T) {
		t.Parallel()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()

		var stderr bytes.Buffer
		code := RunTCPProbeCommand([]string{
			"--addr", ln.Addr().String(),
			"--initial-delay", "1ms",
			"--interval", "5ms",
			"--dial-timeout", "100ms",
			"--timeout", "1s",
		}, &stderr)
		if code != 0 {
			t.Fatalf("code = %d, want 0 (stderr=%q)", code, stderr.String())
		}
	})

	t.Run("closed listener times out with exit 1", func(t *testing.T) {
		t.Parallel()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()

		var stderr bytes.Buffer
		code := RunTCPProbeCommand([]string{
			"--addr", addr,
			"--interval", "5ms",
			"--dial-timeout", "15ms",
			"--timeout", "40ms",
		}, &stderr)
		if code != 1 {
			t.Fatalf("code = %d, want 1", code)
		}
		if !strings.Contains(stderr.String(), "not ready") {
			t.Fatalf("stderr = %q, want not ready message", stderr.String())
		}
	})

	t.Run("canceled context during initial delay exits 1", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var stderr bytes.Buffer
		code := runTCPProbeCommandContext(ctx, []string{
			"--addr", "127.0.0.1:1",
			"--initial-delay", "5s",
			"--interval", "10ms",
			"--dial-timeout", "10ms",
			"--timeout", "10s",
		}, &stderr)
		if code != 1 {
			t.Fatalf("code = %d, want 1", code)
		}
	})
}
