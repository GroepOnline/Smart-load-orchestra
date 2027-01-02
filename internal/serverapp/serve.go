package serverapp

import (
	"context"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mobileui"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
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
	readHeader, read, write, idle time.Duration
}

type serverConfig struct {
	planes                             []string
	level                              slog.Level
	buckets                            []float64
	timeouts                           httpTimeouts
	shutdown, otlpTimeout, sentryFlush time.Duration
	otlp                               string
	sentry                             observability.ErrorTrackingConfig
	obsRuntime                         *observability.Runtime
	contract                           offlineContract
	snapshotPush                       snapshotPushConfig
	valkeyCheck                        observability.Check
	handlers                           planeHandlers
	profiler                           *observability.Profiler
	pprofLn, metricsLn                 net.Listener
	mobileUI                           bool
	mobileUIAuth                       mobileui.AuthConfig
}

func resolveServeRuntime(cfg serverConfig) (*observability.Runtime, bool, error) {
	if cfg.obsRuntime != nil {
		return cfg.obsRuntime, false, nil
	}
	rt, err := observability.NewRuntime(observability.RuntimeConfig{
		Component:          "server",
		ServiceName:        "chef-server",
		Version:            version,
		LogLevel:           cfg.level,
		LogWriter:          os.Stderr,
		OTLPEndpoint:       cfg.otlp,
		OTLPTimeout:        cfg.otlpTimeout,
		Sentry:             cfg.sentry,
		SentryFlushTimeout: cfg.sentryFlush,
	})
	return rt, true, err
}

func shutdownObservabilityRuntime(ctx context.Context, rt *observability.Runtime, timeout time.Duration) {
	if rt == nil {
		return
	}
	drain, cancel := drainContext(ctx, timeout)
	_ = rt.Shutdown(drain)
	cancel()
}

// serve runs the M0 observability surface until ctx is canceled, then shuts
// down gracefully. All knobs arrive via serverConfig; nothing is hardcoded.
func serve(ctx context.Context, ln net.Listener, cfg serverConfig) error {
	obsRuntime, ownedObs, err := resolveServeRuntime(cfg)
	if err != nil {
		return err
	}
	if ownedObs {
		defer shutdownObservabilityRuntime(ctx, obsRuntime, cfg.shutdown)
	}
	logger, tracker, exporter := obsRuntime.Logger, obsRuntime.Tracker, obsRuntime.Exporter

	health, err := newServeHealth(cfg)
	if err != nil {
		return err
	}
	metrics := newServeMetrics(cfg, health, exporter)

	mux := http.NewServeMux()
	mux.Handle("GET /{$}", observability.NewRootStatusHandler(observability.RootStatusConfig{Health: health, Planes: cfg.planes, Version: version, MobileUI: cfg.mobileUI}))
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mobileui.Mount(mux, cfg.mobileUI, cfg.mobileUIAuth)
	mountLifecycleWebhook(mux, cfg.handlers)
	if err := mountPlanes(mux, cfg.planes, cfg.handlers); err != nil {
		return err
	}
	if err := wireSnapshotPush(&cfg.handlers, cfg.planes, cfg.snapshotPush); err != nil {
		return err
	}
	workers := startServeMaintenanceWorkers(ctx, logger, tracker, cfg.handlers)

	handler := obsRuntime.WrapHTTP(metrics.Instrument(mux))

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.timeouts.readHeader,
		ReadTimeout:       cfg.timeouts.read,
		WriteTimeout:      cfg.timeouts.write,
		IdleTimeout:       cfg.timeouts.idle,
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "chef-server listening", appendSinkAttrs(listeningAttrs(ln, cfg, exporter != nil, tracker != nil), obsRuntime)...)
	obsRuntime.PostHog.Capture(observability.EventOrchestraStarted, map[string]any{
		"planes":  strings.Join(cfg.planes, ","),
		"version": version,
	})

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
	if stopErr != nil {
		errCtx, _ := tracker.ContextWithWorkerHub(ctx, "chef-server")
		observability.AddBreadcrumb(errCtx, "server", "managed server stop failed", map[string]any{"addr": ln.Addr().String()})
		observability.CaptureError(errCtx, stopErr)
	}
	if err := shutdownWorkerGroup(drain, workers, logger, stopErr); err != nil {
		return err
	}
	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "chef-server stopped")
	return nil
}

func newServeMetrics(cfg serverConfig, health *observability.Health, exporters ...*observability.Exporter) *observability.Metrics {
	var exporter *observability.Exporter
	if len(exporters) > 0 {
		exporter = exporters[0]
	}
	metricsConfig := observability.MetricsConfig{
		Version:         version,
		Planes:          cfg.planes,
		DurationBuckets: cfg.buckets,
		Readiness:       health.CheckAll,
	}
	if cfg.handlers.nodeService != nil {
		metricsConfig.BudgetSettlementCounts = cfg.handlers.nodeService.BudgetSettlementCounts
	}
	if cfg.handlers.dpopMetrics != nil || cfg.handlers.revocationMetrics != nil || cfg.handlers.retentionMetrics != nil || cfg.handlers.workerLeaseMetrics != nil || cfg.handlers.eventTriggerConsumer != nil || exporter != nil {
		metricsConfig.ExtraExposition = func(ctx context.Context, out *strings.Builder) {
			if cfg.handlers.dpopMetrics != nil {
				cfg.handlers.dpopMetrics.WritePrometheus(ctx, out)
			}
			if cfg.handlers.revocationMetrics != nil {
				cfg.handlers.revocationMetrics.WritePrometheus(ctx, out)
			}
			cfg.handlers.retentionMetrics.WritePrometheus(ctx, out)
			cfg.handlers.workerLeaseMetrics.WritePrometheus(ctx, out)
			cfg.handlers.eventTriggerConsumer.WriteMetrics(ctx, out)
			exporter.WriteMetrics(ctx, out)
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

func appendSinkAttrs(attrs []slog.Attr, rt *observability.Runtime) []slog.Attr {
	return append(attrs,
		slog.Bool("otlp_logs", rt != nil && rt.OTLPLogs != nil),
		slog.Bool("datadog_logs", rt != nil && rt.DatadogLogs != nil),
		slog.Bool("posthog", rt != nil && rt.PostHog != nil),
	)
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
