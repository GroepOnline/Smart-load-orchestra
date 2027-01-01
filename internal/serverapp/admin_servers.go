package serverapp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// servingMetrics opens the opt-in Prometheus metrics admin listener. An empty
// CHEF_METRICS_LISTEN_ADDR keeps /metrics disabled: the public API listener
// never exposes /metrics.
func servingMetrics(ctx context.Context) (net.Listener, error) {
	addr := os.Getenv("CHEF_METRICS_LISTEN_ADDR")
	if addr == "" {
		return nil, nil
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen metrics %s: %w", addr, err)
	}
	return ln, nil
}

type managedServer struct {
	name string
	srv  *http.Server
	errs <-chan error
}

func stopManagedServers(drain context.Context, exited string, waitErr error, servers []managedServer) error {
	errs := []error{waitErr}
	for _, s := range servers {
		if s.srv == nil || s.name == exited {
			continue
		}
		errs = append(errs, stopAdminServer(drain, s.name, s.srv, s.errs))
	}
	return errors.Join(errs...)
}

func waitForServeStop(ctx context.Context, ln net.Listener, cfg serverConfig, serveErr, pprofErr, metricsErr <-chan error) (string, error) {
	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return "api", nil
		}
		return "api", fmt.Errorf("serve %s: %w", ln.Addr(), err)
	case err := <-pprofErr:
		if errors.Is(err, http.ErrServerClosed) {
			return "pprof", nil
		}
		return "pprof", fmt.Errorf("serve pprof %s: %w", cfg.pprofLn.Addr(), err)
	case err := <-metricsErr:
		if errors.Is(err, http.ErrServerClosed) {
			return "metrics", nil
		}
		return "metrics", fmt.Errorf("serve metrics %s: %w", cfg.metricsLn.Addr(), err)
	case <-ctx.Done():
		return "", nil
	}
}

// startProfilerServer runs the opt-in pprof admin surface on its own listener.
// It keeps WriteTimeout unset so long CPU/trace captures are not cut off; the
// read-header and idle timeouts still protect the listener from slow clients.
func startProfilerServer(cfg serverConfig) (*http.Server, <-chan error) {
	if cfg.profiler == nil || cfg.pprofLn == nil {
		return nil, nil
	}
	srv := &http.Server{
		Handler:           cfg.profiler.Handler(),
		ReadHeaderTimeout: cfg.timeouts.readHeader,
		IdleTimeout:       cfg.timeouts.idle,
	}
	errs := make(chan error, 1)
	go func() { errs <- srv.Serve(cfg.pprofLn) }()
	return srv, errs
}

// startMetricsServer runs the opt-in Prometheus /metrics surface on its own
// admin listener so metrics are never exposed on the public API listener.
func startMetricsServer(cfg serverConfig, metrics *observability.Metrics) (*http.Server, <-chan error) {
	if cfg.metricsLn == nil || metrics == nil {
		return nil, nil
	}
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", metrics.Handler())
	srv := &http.Server{
		Handler:           metricsMux,
		ReadHeaderTimeout: cfg.timeouts.readHeader,
		ReadTimeout:       cfg.timeouts.read,
		WriteTimeout:      cfg.timeouts.write,
		IdleTimeout:       cfg.timeouts.idle,
	}
	errs := make(chan error, 1)
	go func() { errs <- srv.Serve(cfg.metricsLn) }()
	return srv, errs
}

func stopAdminServer(drain context.Context, name string, srv *http.Server, errs <-chan error) error {
	if srv == nil {
		return nil
	}
	shutdownErr := srv.Shutdown(drain)
	if shutdownErr != nil {
		_ = srv.Close()
	}
	serveErr := <-errs
	if shutdownErr != nil {
		return fmt.Errorf("shutdown %s: %w", name, shutdownErr)
	}
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("shutdown %s: %w", name, serveErr)
	}
	return nil
}

// drainContext derives a shutdown context: without a configured timeout the
// drain is unbounded (ctx canceled only by the caller); with one it is capped.
func drainContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(parent)
	if timeout <= 0 {
		return base, func() {}
	}
	return context.WithTimeout(base, timeout)
}
