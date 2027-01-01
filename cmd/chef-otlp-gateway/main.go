// Command chef-otlp-gateway runs the stdlib Go OTLP/HTTP fan-out gateway for
// core ChefGroep services (Smart-load-orchestra, chefgroep-auth,
// chefgroep-status, spoor, and chef-hub).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/otlpgateway"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("chef-otlp-gateway", flag.ContinueOnError)
	listen := flags.String("listen", "", "listen address (env CHEF_OTLP_GATEWAY_LISTEN_ADDR)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	addr := strings.TrimSpace(*listen)
	if addr == "" {
		addr = strings.TrimSpace(os.Getenv("CHEF_OTLP_GATEWAY_LISTEN_ADDR"))
	}
	if addr == "" {
		return fmt.Errorf("chef-otlp-gateway: listen address is required (--listen or CHEF_OTLP_GATEWAY_LISTEN_ADDR)")
	}
	client, err := httpclient.New("otlp-gateway", version)
	if err != nil {
		return fmt.Errorf("chef-otlp-gateway: init http client: %w", err)
	}
	cfg, err := otlpgateway.ConfigFromEnv(client)
	if err != nil {
		return err
	}
	gw, err := otlpgateway.New(cfg)
	if err != nil {
		return err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		_ = gw.Shutdown(context.Background())
		return fmt.Errorf("chef-otlp-gateway: listen %s: %w", addr, err)
	}
	return serve(ctx, ln, gw)
}

func serve(ctx context.Context, ln net.Listener, gw *otlpgateway.Gateway) error {
	srv := &http.Server{
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	var serveErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr = err
		}
	}

	drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(drainCtx)
	_ = gw.Shutdown(drainCtx)
	return serveErr
}
