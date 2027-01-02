package mobypod

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const (
	// Class A default polling interval for the in-container TCP readiness probe subcommand.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	defaultTCPProbeInterval = 250 * time.Millisecond

	// Class A default per-attempt TCP dial timeout for the in-container probe subcommand.
	// source: https://pkg.go.dev/net#Dialer
	// checked: 2027-01-01
	defaultTCPProbeDialTimeout = 500 * time.Millisecond

	// Class A default overall timeout for the in-container TCP readiness probe subcommand.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2027-01-01
	defaultTCPProbeTimeout = 30 * time.Second
)

// RunTCPProbeCommand executes a bounded TCP readiness loop inside an ephemeral
// probe container's network namespace. It exits 0 once addr accepts a TCP
// connection, 1 on timeout/cancellation, or 2 on invalid arguments.
func RunTCPProbeCommand(args []string, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return runTCPProbeCommandContext(ctx, args, stderr)
}

func runTCPProbeCommandContext(parentCtx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	if stderr != nil {
		fs.SetOutput(stderr)
	}
	addr := fs.String("addr", "", "target host:port to probe inside the container network namespace")
	initialDelay := fs.Duration("initial-delay", 0, "optional delay before the first TCP dial attempt")
	interval := fs.Duration("interval", defaultTCPProbeInterval, "delay between TCP dial attempts")
	dialTimeout := fs.Duration("dial-timeout", defaultTCPProbeDialTimeout, "per-attempt TCP dial timeout")
	timeout := fs.Duration("timeout", defaultTCPProbeTimeout, "overall readiness timeout")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	target := strings.TrimSpace(*addr)
	if target == "" || *initialDelay < 0 || *interval <= 0 || *dialTimeout <= 0 || *timeout <= 0 {
		writeProbeErr(stderr, "probe: require non-empty --addr, non-negative --initial-delay, and positive --interval/--dial-timeout/--timeout\n")
		return 2
	}
	if err := runTCPProbeLoop(parentCtx, target, *initialDelay, *interval, *dialTimeout, *timeout); err != nil {
		writeProbeErr(stderr, "probe: %v\n", err)
		return 1
	}
	return 0
}

func runTCPProbeLoop(parentCtx context.Context, addr string, initialDelay, interval, dialTimeout, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	if initialDelay > 0 {
		if err := sleepProbeContext(ctx, initialDelay); err != nil {
			return fmt.Errorf("initial delay aborted for %s: %w", addr, err)
		}
	}

	var dialer net.Dialer
	var lastErr error
	for {
		dialCtx, dialCancel := context.WithTimeout(ctx, dialTimeout)
		conn, err := dialer.DialContext(dialCtx, "tcp", addr)
		dialCancel()
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
		if err := sleepProbeContext(ctx, interval); err != nil {
			if lastErr != nil {
				return fmt.Errorf("target %s not ready (%w): %w", addr, lastErr, err)
			}
			return fmt.Errorf("target %s not ready: %w", addr, err)
		}
	}
}

func sleepProbeContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func writeProbeErr(w io.Writer, format string, args ...any) {
	if w != nil {
		_, _ = fmt.Fprintf(w, format, args...)
	}
}
