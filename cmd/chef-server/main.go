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
	"github.com/redis/go-redis/v9"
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
	listen := flags.String("listen", "", "listen address for /healthz, /readyz and /metrics (env CHEF_LISTEN_ADDR); empty only validates planes and exits")
	configDirFlag := flags.String("config-dir", "", "bootstrap config directory (env CHEF_BOOTSTRAP_CONFIG_DIR)")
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

	logLevel, err := observability.ParseLevel(envOr(*level, "CHEF_LOG_LEVEL"))
	if err != nil {
		return err
	}
	buckets, err := envBuckets("CHEF_METRICS_DURATION_BUCKETS")
	if err != nil {
		return err
	}
	timeouts, err := serverTimeouts()
	if err != nil {
		return err
	}
	shutdown, err := envMillis("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS")
	if err != nil {
		return err
	}
	otlp := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	otlpTimeout, err := envMillis("CHEF_OTLP_EXPORT_TIMEOUT_MS")
	if err != nil {
		return err
	}
	if otlp != "" && otlpTimeout <= 0 {
		return fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT requires positive CHEF_OTLP_EXPORT_TIMEOUT_MS")
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	defer func() { _ = ln.Close() }()

	handlers, err := buildPlaneHandlers(planeList, envOr(*controlConfigFlag, "CHEF_CONTROL_CONFIG"), envOr(*schemaDirFlag, "CHEF_SCHEMA_DIR"), valkeyClient)
	if err != nil {
		return err
	}

	return serve(ctx, ln, serverConfig{
		planes:      planeList,
		handlers:    handlers,
		level:       logLevel,
		buckets:     buckets,
		timeouts:    timeouts,
		shutdown:    shutdown,
		otlp:        otlp,
		otlpTimeout: otlpTimeout,
		contract:    contract,
		valkeyCheck: valkeyCheck,
	})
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

func servingDependencies(configDirFlag string) (offlineContract, observability.Check, *redis.Client, error) {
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
	contract    offlineContract
	valkeyCheck observability.Check
	handlers    planeHandlers
}

// serve runs the M0 observability surface until ctx is canceled, then shuts
// down gracefully. All knobs arrive via serverConfig; nothing is hardcoded.
func serve(ctx context.Context, ln net.Listener, cfg serverConfig) error {
	logger := observability.NewLogger(cfg.level, os.Stderr)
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
	health, err := observability.NewHealth(cfg.planes, checks)
	if err != nil {
		return err
	}
	metrics := observability.NewMetrics(observability.MetricsConfig{
		Version:         version,
		Planes:          cfg.planes,
		DurationBuckets: cfg.buckets,
		Readiness:       health.CheckAll,
	})

	var exporter *observability.Exporter
	if cfg.otlp != "" {
		client, err := httpclient.New("server", version)
		if err != nil {
			return err
		}
		exporter, err = observability.NewExporter(observability.ExporterConfig{
			Endpoint:       cfg.otlp,
			Client:         client,
			ServiceName:    "chef-server",
			ServiceVersion: version,
			ExportTimeout:  cfg.otlpTimeout,
		})
		if err != nil {
			return err
		}
		defer func() {
			drain, cancel := drainContext(ctx, cfg.shutdown)
			_ = exporter.Shutdown(drain)
			cancel()
		}()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mux.Handle("GET /metrics", metrics.Handler())
	if err := mountPlanes(mux, cfg.planes, cfg.handlers); err != nil {
		return err
	}
	startMutationJournalMaintenance(ctx, logger, cfg.handlers)

	handler := observability.Trace(exporter)(
		observability.LogRequests(logger)(
			metrics.Instrument(mux)))

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.timeouts.readHeader,
		ReadTimeout:       cfg.timeouts.read,
		WriteTimeout:      cfg.timeouts.write,
		IdleTimeout:       cfg.timeouts.idle,
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "chef-server listening",
		slog.String("addr", ln.Addr().String()),
		slog.Any("planes", cfg.planes),
		slog.String("version", version),
		slog.Bool("otlp", exporter != nil))

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve %s: %w", ln.Addr(), err)
	case <-ctx.Done():
	}

	drain, cancel := drainContext(ctx, cfg.shutdown)
	defer cancel()
	if err := srv.Shutdown(drain); err != nil {
		_ = srv.Close()
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "chef-server stopped")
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
