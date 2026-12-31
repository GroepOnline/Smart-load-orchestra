package main

import (
	"context"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type httpTimeouts struct {
	readHeader time.Duration
	read       time.Duration
	write      time.Duration
	idle       time.Duration
}

type serverConfig struct {
	planes       []string
	level        slog.Level
	buckets      []float64
	timeouts     httpTimeouts
	shutdown     time.Duration
	otlp         string
	otlpTimeout  time.Duration
	sentry       observability.ErrorTrackingConfig
	sentryFlush  time.Duration
	contract     offlineContract
	snapshotPush snapshotPushConfig
	valkeyCheck  observability.Check
	handlers     planeHandlers
	profiler     *observability.Profiler
	pprofLn      net.Listener
	metricsLn    net.Listener
}

// serve runs the M0 observability surface until ctx is canceled, then shuts
// down gracefully. All knobs arrive via serverConfig; nothing is hardcoded.
func serve(ctx context.Context, ln net.Listener, cfg serverConfig) error {
	logger := observability.NewLogger(cfg.level, os.Stderr)
	tracker, err := observability.NewErrorTracker(cfg.sentry)
	if err != nil {
		return err
	}
	defer closeErrorTracker(ctx, tracker, cfg.sentryFlush)
	health, err := newServeHealth(cfg)
	if err != nil {
		return err
	}
	metrics := newServeMetrics(cfg, health)

	exporter, err := newOTLPExporter(cfg)
	if err != nil {
		return err
	}
	if exporter != nil {
		defer func() {
			drain, cancel := drainContext(ctx, cfg.shutdown)
			_ = exporter.Shutdown(drain)
			cancel()
		}()
	}

	mux := http.NewServeMux()
	mux.Handle("GET /{$}", observability.NewRootStatusHandler(observability.RootStatusConfig{Health: health, Planes: cfg.planes, Version: version}))
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mountLifecycleWebhook(mux, cfg.handlers)
	if err := mountPlanes(mux, cfg.planes, cfg.handlers); err != nil {
		return err
	}
	if err := wireSnapshotPush(&cfg.handlers, cfg.planes, cfg.snapshotPush); err != nil {
		return err
	}
	workers := startServeMaintenanceWorkers(ctx, logger, cfg.handlers)

	handler := metrics.Instrument(mux)
	handler = observability.LogRequests(logger)(handler)
	if tracker != nil {
		handler = tracker.Middleware()(handler)
	}
	handler = observability.Trace(exporter)(handler)

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.timeouts.readHeader,
		ReadTimeout:       cfg.timeouts.read,
		WriteTimeout:      cfg.timeouts.write,
		IdleTimeout:       cfg.timeouts.idle,
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "chef-server listening", listeningAttrs(ln, cfg, exporter != nil, tracker != nil)...)

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	pprofSrv, pprofErr := startProfilerServer(cfg)
	metricsSrv, metricsErr := startMetricsServer(cfg, metrics)

	exited, waitErr := waitForServeStop(ctx, ln, cfg, serveErr, pprofErr, metricsErr)

	drain, cancel := drainContext(ctx, cfg.shutdown)
	defer cancel()
	stopErr := stopManagedServers(drain, exited, waitErr, []managedServer{
		{name: "api", srv: srv, errs: serveErr},
		{name: "pprof", srv: pprofSrv, errs: pprofErr},
		{name: "metrics", srv: metricsSrv, errs: metricsErr},
	})
	if err := shutdownWorkerGroup(drain, workers, logger, stopErr); err != nil {
		return err
	}
	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "chef-server stopped")
	return nil
}

func closeErrorTracker(ctx context.Context, tracker *observability.ErrorTracker, timeout time.Duration) {
	if tracker == nil {
		return
	}
	drain, cancel := drainContext(ctx, timeout)
	_ = tracker.Flush(drain)
	cancel()
	tracker.Close()
}

func newServeMetrics(cfg serverConfig, health *observability.Health) *observability.Metrics {
	metricsConfig := observability.MetricsConfig{
		Version:         version,
		Planes:          cfg.planes,
		DurationBuckets: cfg.buckets,
		Readiness:       health.CheckAll,
	}
	if cfg.handlers.nodeService != nil {
		metricsConfig.BudgetSettlementCounts = cfg.handlers.nodeService.BudgetSettlementCounts
	}
	if cfg.handlers.dpopMetrics != nil || cfg.handlers.revocationMetrics != nil || cfg.handlers.retentionMetrics != nil || cfg.handlers.eventTriggerConsumer != nil {
		metricsConfig.ExtraExposition = func(ctx context.Context, out *strings.Builder) {
			if cfg.handlers.dpopMetrics != nil {
				cfg.handlers.dpopMetrics.WritePrometheus(ctx, out)
			}
			if cfg.handlers.revocationMetrics != nil {
				cfg.handlers.revocationMetrics.WritePrometheus(ctx, out)
			}
			cfg.handlers.retentionMetrics.WritePrometheus(ctx, out)
			cfg.handlers.eventTriggerConsumer.WriteMetrics(ctx, out)
		}
	}
	return observability.NewMetrics(metricsConfig)
}

func newServeHealth(cfg serverConfig) (*observability.Health, error) {
	checks := []observability.Check{{
		Name: "planes",
		Func: func(context.Context) error { return domain.ValidatePlanes(cfg.planes) },
	}, {
		Name: "bootstrap_config",
		Func: func(context.Context) error { return validateOfflineContract(cfg.contract) },
	}}
	if cfg.valkeyCheck.Name != "" {
		checks = append(checks, cfg.valkeyCheck)
	}
	if cfg.handlers.controlService != nil && cfg.handlers.controlBootstrapCheck != nil {
		checks = append(checks, observability.Check{
			Name: "control_bootstrap",
			Func: cfg.handlers.controlBootstrapCheck,
		})
	}
	if cfg.handlers.revocationSyncer != nil {
		checks = append(checks, observability.Check{
			Name: "revocation_sync",
			Func: func(context.Context) error { return cfg.handlers.revocationSyncer.ReadinessErr() },
		})
	}
	return observability.NewHealth(cfg.planes, checks)
}

func newOTLPExporter(cfg serverConfig) (*observability.Exporter, error) {
	if cfg.otlp == "" {
		return nil, nil
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, err
	}
	envName := strings.TrimSpace(os.Getenv("DD_ENV"))
	if envName == "" {
		envName = strings.TrimSpace(os.Getenv("SENTRY_ENVIRONMENT"))
	}
	if envName == "" {
		envName = strings.TrimSpace(os.Getenv("OTEL_DEPLOYMENT_ENVIRONMENT"))
	}
	return observability.NewExporter(observability.ExporterConfig{
		Endpoint:       cfg.otlp,
		Client:         client,
		ServiceName:    "chef-server",
		ServiceVersion: version,
		Environment:    envName,
		ExportTimeout:  cfg.otlpTimeout,
	})
}

func listeningAttrs(ln net.Listener, cfg serverConfig, otlp bool, sentry bool) []slog.Attr {
	attrs := []slog.Attr{
		slog.String("addr", ln.Addr().String()),
		slog.Any("planes", cfg.planes),
		slog.String("version", version),
		slog.Bool("otlp", otlp),
		slog.Bool("sentry", sentry),
		slog.Bool("snapshot_push", cfg.handlers.snapshotEmitter != nil && cfg.handlers.snapshotEmitter.Enabled()),
	}
	if cfg.pprofLn != nil {
		attrs = append(attrs, slog.String("pprof_addr", cfg.pprofLn.Addr().String()))
	}
	if cfg.metricsLn != nil {
		attrs = append(attrs, slog.String("metrics_addr", cfg.metricsLn.Addr().String()))
	}
	return appendLifecycleWebhookAttrs(attrs, cfg.handlers)
}

// errorTrackingConfig reads the Sentry Class-B/C inputs. Error tracking is
// opt-in: an empty SENTRY_DSN disables it, while a configured DSN requires
// explicit positive HTTP and flush deadlines so a stalled Sentry endpoint
// cannot wedge the process.
func errorTrackingConfig() (observability.ErrorTrackingConfig, time.Duration, error) {
	var cfg observability.ErrorTrackingConfig
	cfg.DSN = strings.TrimSpace(os.Getenv("SENTRY_DSN"))
	cfg.Environment = os.Getenv("SENTRY_ENVIRONMENT")
	cfg.Release = envOr("", "SENTRY_RELEASE")
	if cfg.Release == "" {
		cfg.Release = version
	}
	sampleRate, err := envFloat("SENTRY_SAMPLE_RATE")
	if err != nil {
		return cfg, 0, err
	}
	cfg.SampleRate = sampleRate
	breadcrumbs, err := envInt("SENTRY_MAX_BREADCRUMBS")
	if err != nil {
		return cfg, 0, err
	}
	cfg.MaxBreadcrumbs = breadcrumbs
	cfg.HTTPTimeout, err = valkeyboot.ParseEnvMillis("CHEF_SENTRY_HTTP_TIMEOUT_MS")
	if err != nil {
		return cfg, 0, err
	}
	flush, err := valkeyboot.ParseEnvMillis("CHEF_SENTRY_FLUSH_TIMEOUT_MS")
	if err != nil {
		return cfg, 0, err
	}
	if cfg.DSN != "" {
		if cfg.HTTPTimeout <= 0 {
			return cfg, 0, fmt.Errorf("SENTRY_DSN requires positive CHEF_SENTRY_HTTP_TIMEOUT_MS")
		}
		if flush <= 0 {
			return cfg, 0, fmt.Errorf("SENTRY_DSN requires positive CHEF_SENTRY_FLUSH_TIMEOUT_MS")
		}
	}
	return cfg, flush, nil
}

func envFloat(name string) (float64, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("invalid %s %q: expected a finite number", name, raw)
	}
	return value, nil
}

func envInt(name string) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: expected an integer", name, raw)
	}
	return value, nil
}

func serverTimeouts() (httpTimeouts, error) {
	var out httpTimeouts
	for _, field := range []struct {
		env string
		dst *time.Duration
	}{
		{"CHEF_HTTP_READ_HEADER_TIMEOUT_MS", &out.readHeader},
		{"CHEF_HTTP_READ_TIMEOUT_MS", &out.read},
		{"CHEF_HTTP_WRITE_TIMEOUT_MS", &out.write},
		{"CHEF_HTTP_IDLE_TIMEOUT_MS", &out.idle},
	} {
		d, err := valkeyboot.ParseEnvMillis(field.env)
		if err != nil {
			return out, err
		}
		*field.dst = d
	}
	return out, nil
}

// envBuckets parses a comma-separated list of histogram boundaries (seconds).
func envBuckets(name string) ([]float64, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return nil, nil
	}
	var out []float64
	for part := range strings.SplitSeq(raw, ",") {
		part = strings.TrimSpace(part)
		v, err := strconv.ParseFloat(part, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return nil, fmt.Errorf("invalid %s entry %q: expected positive finite seconds", name, part)
		}
		out = append(out, v)
	}
	return out, nil
}
