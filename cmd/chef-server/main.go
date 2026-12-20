package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// version is stamped at release time via -ldflags "-X main.version=<v>".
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
	flags := flag.NewFlagSet("chef-server", flag.ContinueOnError)
	planes := flags.String("planes", "control,node,telemetry", "comma-separated planes")
	listen := flags.String("listen", "", "listen address for /healthz, /readyz and plane APIs (env CHEF_LISTEN_ADDR); empty only validates planes and exits")
	configDirFlag := flags.String("config-dir", "", "bootstrap config directory (env CHEF_BOOTSTRAP_CONFIG_DIR)")
	bootstrapWriteFlag := flags.Bool("bootstrap-write", false, "write validated bootstrap config when the control plane has no ConfigRevision (env CHEF_BOOTSTRAP_WRITE)")
	controlConfigFlag := flags.String("control-config", "", "control plane config file (env CHEF_CONTROL_CONFIG)")
	schemaDirFlag := flags.String("schema-dir", "", "domain schema directory (env CHEF_SCHEMA_DIR)")
	level := flags.String("log-level", "", "log level: debug, info, warn or error (env CHEF_LOG_LEVEL)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	planeList, err := parsePlaneList(flags, *planes)
	if err != nil {
		return err
	}

	addr := envOr(*listen, "CHEF_LISTEN_ADDR")
	if addr == "" {
		return nil
	}

	contract, valkeyCheck, valkeyClient, err := servingDependencies(*configDirFlag)
	if err != nil {
		return err
	}
	if valkeyClient != nil {
		defer func() { _ = valkeyClient.Close() }()
	}

	settings, err := runtimeObservabilitySettings(envOr(*level, "CHEF_LOG_LEVEL"))
	if err != nil {
		return err
	}
	logger := observability.NewLogger(settings.level, os.Stderr)

	controlConfigPath := defaultedControlPlaneConfigPath(envOr(*controlConfigFlag, "CHEF_CONTROL_CONFIG"))
	controlCfg, err := loadControlPlaneFile(controlConfigPath)
	if err != nil {
		return err
	}
	controlMigration := &legacyWorkflowConcurrencyMigration{}
	migrationCtx, stopMigration := context.WithCancel(ctx)
	defer stopMigration()
	go controlMigration.run(migrationCtx, controlCfg, valkeyClient.DurabilityPin(), logger)

	listeners, err := openServingListeners(ctx, addr)
	if err != nil {
		return err
	}
	defer listeners.Close()

	bootstrapWrite, err := bootstrapWriteEnabled(*bootstrapWriteFlag)
	if err != nil {
		return err
	}
	bootstrapDir := envOr(*configDirFlag, "CHEF_BOOTSTRAP_CONFIG_DIR")
	if bootstrapDir == "" {
		bootstrapDir = "configs/bootstrap"
	}
	handlers, err := buildPlaneHandlersWithBootstrap(ctx, planeList, controlConfigPath, envOr(*schemaDirFlag, "CHEF_SCHEMA_DIR"), valkeyClient.DurabilityPin(), logger, controlPlaneBootstrapOptions{write: bootstrapWrite, dir: bootstrapDir, contract: contract}, contract)
	if err != nil {
		return err
	}
	defer handlers.Close()
	handlers.controlMigration = controlMigration
	for _, handler := range []*http.Handler{&handlers.control, &handlers.node, &handlers.telemetry} {
		if *handler != nil {
			*handler = controlMigration.wrap(*handler)
		}
	}
	pingValkey := valkeyCheck.Func
	valkeyCheck.Func = func(ctx context.Context) error {
		if err := controlMigration.incompleteErr(); err != nil {
			return err
		}
		return pingValkey(ctx)
	}

	return serve(ctx, listeners.api, serverConfig{
		planes:      planeList,
		handlers:    handlers,
		level:       settings.level,
		buckets:     settings.buckets,
		timeouts:    settings.timeouts,
		shutdown:    settings.shutdown,
		otlp:        settings.otlp,
		otlpTimeout: settings.otlpTimeout,
		sentry:      settings.sentry,
		sentryFlush: settings.sentryFlush,
		contract:    contract,
		valkeyCheck: valkeyCheck,
		profiler:    listeners.profiler,
		pprofLn:     listeners.pprof,
		metricsLn:   listeners.metrics,
	})
}

func bootstrapWriteEnabled(flagValue bool) (bool, error) {
	if flagValue {
		return true, nil
	}
	raw := os.Getenv("CHEF_BOOTSTRAP_WRITE")
	if raw == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid CHEF_BOOTSTRAP_WRITE %q: expected boolean", raw)
	}
	return value, nil
}

type observabilitySettings struct {
	level       slog.Level
	buckets     []float64
	timeouts    httpTimeouts
	shutdown    time.Duration
	otlp        string
	otlpTimeout time.Duration
	sentry      observability.ErrorTrackingConfig
	sentryFlush time.Duration
}

func runtimeObservabilitySettings(levelValue string) (observabilitySettings, error) {
	var settings observabilitySettings
	var err error
	settings.level, err = observability.ParseLevel(levelValue)
	if err != nil {
		return settings, err
	}
	settings.buckets, err = envBuckets("CHEF_METRICS_DURATION_BUCKETS")
	if err != nil {
		return settings, err
	}
	settings.timeouts, err = serverTimeouts()
	if err != nil {
		return settings, err
	}
	settings.shutdown, err = envMillis("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS")
	if err != nil {
		return settings, err
	}
	settings.otlp = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	settings.otlpTimeout, err = envMillis("CHEF_OTLP_EXPORT_TIMEOUT_MS")
	if err != nil {
		return settings, err
	}
	if settings.otlp != "" && settings.otlpTimeout <= 0 {
		return settings, fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT requires positive CHEF_OTLP_EXPORT_TIMEOUT_MS")
	}
	settings.sentry, settings.sentryFlush, err = errorTrackingConfig()
	return settings, err
}

// servingListeners groups the API listener with the opt-in admin listeners
// (pprof and metrics) so run() can own a single close path.
type servingListeners struct {
	api      net.Listener
	profiler *observability.Profiler
	pprof    net.Listener
	metrics  net.Listener
}

// Close releases all listeners; safe to call when admin listeners are disabled.
func (s *servingListeners) Close() {
	_ = s.api.Close()
	if s.pprof != nil {
		_ = s.pprof.Close()
	}
	if s.metrics != nil {
		_ = s.metrics.Close()
	}
}

// openServingListeners opens the public API listener and, when configured,
// the dedicated pprof (CHEF_PPROF_LISTEN_ADDR) and metrics
// (CHEF_METRICS_LISTEN_ADDR) admin listeners.
func openServingListeners(ctx context.Context, addr string) (*servingListeners, error) {
	api, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}
	listeners := &servingListeners{api: api}
	profiler, pprofLn, err := servingProfiler(ctx)
	if err != nil {
		listeners.Close()
		return nil, err
	}
	listeners.profiler, listeners.pprof = profiler, pprofLn
	metricsLn, err := servingMetrics(ctx)
	if err != nil {
		listeners.Close()
		return nil, err
	}
	listeners.metrics = metricsLn
	return listeners, nil
}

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

// servingProfiler builds the opt-in pprof admin listener. An empty
// CHEF_PPROF_LISTEN_ADDR keeps profiling disabled: the public API listener
// never exposes /debug/pprof.
func servingProfiler(ctx context.Context) (*observability.Profiler, net.Listener, error) {
	addr := os.Getenv("CHEF_PPROF_LISTEN_ADDR")
	if addr == "" {
		return nil, nil, nil
	}
	cfg, err := profilerConfig()
	if err != nil {
		return nil, nil, err
	}
	profiler, err := observability.NewProfiler(cfg)
	if err != nil {
		return nil, nil, err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("listen pprof %s: %w", addr, err)
	}
	return profiler, ln, nil
}

// profilerConfig reads the Class-C runtime sampling knobs. Unset variables
// keep the runtime defaults; negative values fail startup.
func profilerConfig() (observability.ProfileConfig, error) {
	var cfg observability.ProfileConfig
	for _, field := range []struct {
		env string
		dst *int
	}{
		{"CHEF_PPROF_MUTEX_FRACTION", &cfg.MutexFraction},
		{"CHEF_PPROF_BLOCK_RATE", &cfg.BlockRate},
		{"CHEF_PPROF_MEM_PROFILE_RATE", &cfg.MemProfileRate},
	} {
		raw := os.Getenv(field.env)
		if raw == "" {
			continue
		}
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 {
			return cfg, fmt.Errorf("invalid %s %q: expected non-negative integer", field.env, raw)
		}
		*field.dst = value
	}
	return cfg, nil
}

func parsePlaneList(flags *flag.FlagSet, raw string) ([]string, error) {
	if flags.NArg() != 0 {
		return nil, fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	planes := strings.Split(raw, ",")
	if err := domain.ValidatePlanes(planes); err != nil {
		return nil, err
	}
	return planes, nil
}

func servingDependencies(configDirFlag string) (offlineContract, observability.Check, valkeyConnection, error) {
	configDir := envOr(configDirFlag, "CHEF_BOOTSTRAP_CONFIG_DIR")
	if configDir == "" {
		configDir = "configs/bootstrap"
	}
	contract, err := loadOfflineContract(configDir)
	if err != nil {
		return offlineContract{}, observability.Check{}, nil, err
	}
	check, closer, err := valkeyReadiness()
	if err != nil {
		return offlineContract{}, observability.Check{}, nil, err
	}
	return contract, check, closer, nil
}

type httpTimeouts struct {
	readHeader time.Duration
	read       time.Duration
	write      time.Duration
	idle       time.Duration
}

type serverConfig struct {
	planes      []string
	level       slog.Level
	buckets     []float64
	timeouts    httpTimeouts
	shutdown    time.Duration
	otlp        string
	otlpTimeout time.Duration
	sentry      observability.ErrorTrackingConfig
	sentryFlush time.Duration
	contract    offlineContract
	valkeyCheck observability.Check
	handlers    planeHandlers
	profiler    *observability.Profiler
	pprofLn     net.Listener
	metricsLn   net.Listener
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
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	if err := mountPlanes(mux, cfg.planes, cfg.handlers); err != nil {
		return err
	}
	startMutationJournalMaintenance(ctx, logger, cfg.handlers)
	startNodeReaperMaintenance(ctx, logger, cfg.handlers)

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
	if err := stopManagedServers(drain, exited, waitErr, []managedServer{
		{name: "api", srv: srv, errs: serveErr},
		{name: "pprof", srv: pprofSrv, errs: pprofErr},
		{name: "metrics", srv: metricsSrv, errs: metricsErr},
	}); err != nil {
		return err
	}
	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "chef-server stopped")
	return nil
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
	return observability.NewExporter(observability.ExporterConfig{
		Endpoint:       cfg.otlp,
		Client:         client,
		ServiceName:    "chef-server",
		ServiceVersion: version,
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
	}
	if cfg.pprofLn != nil {
		attrs = append(attrs, slog.String("pprof_addr", cfg.pprofLn.Addr().String()))
	}
	if cfg.metricsLn != nil {
		attrs = append(attrs, slog.String("metrics_addr", cfg.metricsLn.Addr().String()))
	}
	return attrs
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
	cfg.HTTPTimeout, err = envMillis("CHEF_SENTRY_HTTP_TIMEOUT_MS")
	if err != nil {
		return cfg, 0, err
	}
	flush, err := envMillis("CHEF_SENTRY_FLUSH_TIMEOUT_MS")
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

func envOr(value, env string) string {
	if value != "" {
		return value
	}
	return os.Getenv(env)
}

// envMillis reads a Class-C millisecond timeout. Empty means unset → zero
// duration (no timeout), matching the repo's no-hardcoded-timeout doctrine.
func envMillis(name string) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return 0, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 || ms > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("invalid %s %q: expected non-negative milliseconds", name, raw)
	}
	return time.Duration(ms) * time.Millisecond, nil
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
		d, err := envMillis(field.env)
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
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		v, err := strconv.ParseFloat(part, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return nil, fmt.Errorf("invalid %s entry %q: expected positive finite seconds", name, part)
		}
		out = append(out, v)
	}
	return out, nil
}
