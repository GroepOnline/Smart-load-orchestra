package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// RuntimeConfig carries the Class-B/C environment inputs needed to initialize
// logging, OTLP tracing, and Sentry error tracking for any Orchestra binary.
// All timeouts, batch sizes, and endpoints arrive from environment variables
// or caller configuration; nothing is hardcoded here.
type RuntimeConfig struct {
	Component            string
	ServiceName          string
	Version              string
	Environment          string
	LogLevel             slog.Level
	LogWriter            io.Writer
	OTLPEndpoint         string
	OTLPTracesEndpoint   string
	OTLPLogsEndpoint     string
	OTLPHeaders          string
	OTLPTimeout          time.Duration
	OTLPBatchSize        int
	OTLPFlushInterval    time.Duration
	OTLPBuffer           int
	OTLPErrorLogInterval time.Duration
	Datadog              RuntimeDatadogConfig
	PostHog              RuntimePostHogConfig
	Sentry               ErrorTrackingConfig
	SentryFlushTimeout   time.Duration
}

// Runtime bundles the initialized observability primitives shared across
// chef-server, chef-relay, chef-runner, and chef-bridge.
type Runtime struct {
	Logger             *slog.Logger
	Tracker            *ErrorTracker
	Exporter           *Exporter
	OrphanReconcile    *OrphanReconcileMetrics
	DatadogLogs        *LogExporter
	OTLPLogs           *LogExporter
	PostHog            *PostHogExporter
	SentryFlushTimeout time.Duration
}

// RuntimeConfigFromEnv parses standard Class-B/C observability environment
// variables for the given binary component (for example "server", "relay",
// "runner", or "bridge"). Leaving OTLP and Sentry env vars unset keeps those
// integrations cleanly disabled without error.
func RuntimeConfigFromEnv(component, version, logLevelOverride string, logWriter io.Writer) (RuntimeConfig, error) {
	var cfg RuntimeConfig
	cfg.Component = strings.TrimSpace(component)
	if cfg.Component == "" {
		cfg.Component = "server"
	}
	cfg.ServiceName = "chef-" + cfg.Component
	if strings.HasPrefix(cfg.Component, "chef-") {
		cfg.ServiceName = cfg.Component
	}
	cfg.Version = strings.TrimSpace(version)
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	cfg.LogWriter = logWriter
	if cfg.LogWriter == nil {
		cfg.LogWriter = os.Stderr
	}

	levelRaw := strings.TrimSpace(logLevelOverride)
	if levelRaw == "" {
		levelRaw = os.Getenv("CHEF_LOG_LEVEL")
	}
	level, err := ParseLevel(levelRaw)
	if err != nil {
		return cfg, err
	}
	cfg.LogLevel = level
	cfg.Environment = resolveDeploymentEnvironment()

	if err := loadOTLPConfigFromEnv(&cfg); err != nil {
		return cfg, err
	}
	if err := loadDatadogConfigFromEnv(&cfg); err != nil {
		return cfg, err
	}
	if err := loadPostHogConfigFromEnv(&cfg); err != nil {
		return cfg, err
	}
	if err := loadSentryConfigFromEnv(&cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// NewRuntimeFromEnv loads RuntimeConfigFromEnv and initializes the shared
// Runtime in one step.
func NewRuntimeFromEnv(component, version, logLevelOverride string, logWriter io.Writer) (*Runtime, error) {
	cfg, err := RuntimeConfigFromEnv(component, version, logLevelOverride, logWriter)
	if err != nil {
		return nil, err
	}
	return NewRuntime(cfg)
}

// NewRuntime initializes the scrubbed JSON slog.Logger, optional ErrorTracker,
// and optional batched OTLP Exporter from cfg.
func NewRuntime(cfg RuntimeConfig) (*Runtime, error) {
	writer := cfg.LogWriter
	if writer == nil {
		writer = os.Stderr
	}
	logger := NewLogger(cfg.LogLevel, writer)

	sentryCfg := cfg.Sentry
	if strings.TrimSpace(sentryCfg.Component) == "" {
		sentryCfg.Component = cfg.Component
	}
	if strings.TrimSpace(sentryCfg.Release) == "" {
		sentryCfg.Release = cfg.Version
	}
	tracker, err := NewErrorTracker(sentryCfg)
	if err != nil {
		return nil, err
	}

	var httpClient Doer
	if needsHTTPClient(cfg) {
		component := strings.TrimSpace(cfg.Component)
		if component == "" {
			component = "server"
		}
		var clientErr error
		httpClient, clientErr = httpclient.New(component, cfg.Version)
		if clientErr != nil {
			tracker.Close()
			return nil, clientErr
		}
	}

	ddLogs, otlpLogs, postHog, err := newRuntimeSinks(cfg, httpClient)
	if err != nil {
		tracker.Close()
		return nil, err
	}
	logger = slog.New(NewTeeHandler(logger.Handler(), ddLogs, otlpLogs))

	exporter, err := newRuntimeExporter(cfg, logger, httpClient)
	if err != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = ddLogs.Shutdown(shutCtx)
		_ = otlpLogs.Shutdown(shutCtx)
		_ = postHog.Shutdown(shutCtx)
		cancel()
		tracker.Close()
		return nil, err
	}

	return &Runtime{
		Logger:             logger,
		Tracker:            tracker,
		Exporter:           exporter,
		OrphanReconcile:    NewOrphanReconcileMetrics(),
		DatadogLogs:        ddLogs,
		OTLPLogs:           otlpLogs,
		PostHog:            postHog,
		SentryFlushTimeout: cfg.SentryFlushTimeout,
	}, nil
}

func needsHTTPClient(cfg RuntimeConfig) bool {
	return strings.TrimSpace(cfg.OTLPEndpoint) != "" ||
		strings.TrimSpace(cfg.OTLPTracesEndpoint) != "" ||
		strings.TrimSpace(cfg.OTLPLogsEndpoint) != "" ||
		strings.TrimSpace(cfg.Datadog.APIKey) != "" ||
		strings.TrimSpace(cfg.PostHog.APIKey) != ""
}

func newRuntimeExporter(cfg RuntimeConfig, logger *slog.Logger, client Doer) (*Exporter, error) {
	if strings.TrimSpace(cfg.OTLPEndpoint) == "" && strings.TrimSpace(cfg.OTLPTracesEndpoint) == "" {
		return nil, nil
	}
	if client == nil {
		component := strings.TrimSpace(cfg.Component)
		if component == "" {
			component = "server"
		}
		var err error
		client, err = httpclient.New(component, cfg.Version)
		if err != nil {
			return nil, err
		}
	}
	return NewExporter(ExporterConfig{
		Endpoint:         cfg.OTLPEndpoint,
		TracesEndpoint:   cfg.OTLPTracesEndpoint,
		RawHeaders:       cfg.OTLPHeaders,
		Client:           client,
		ServiceName:      cfg.ServiceName,
		ServiceVersion:   cfg.Version,
		Environment:      cfg.Environment,
		Buffer:           cfg.OTLPBuffer,
		BatchSize:        cfg.OTLPBatchSize,
		FlushInterval:    cfg.OTLPFlushInterval,
		ExportTimeout:    cfg.OTLPTimeout,
		Logger:           logger,
		ErrorLogInterval: cfg.OTLPErrorLogInterval,
	})
}

// WrapHTTP wraps next with the canonical Orchestra middleware order:
// Trace (outermost, sets traceparent/span) -> Sentry ErrorTracker -> LogRequests -> next.
func (r *Runtime) WrapHTTP(next http.Handler) http.Handler {
	if r == nil {
		return next
	}
	handler := next
	if r.Logger != nil {
		handler = LogRequests(r.Logger)(handler)
	}
	if r.Tracker != nil {
		handler = r.Tracker.Middleware()(handler)
	}
	return Trace(r.Exporter)(handler)
}

// StartSpan creates a span attached to ctx (propagating W3C traceparent via
// httpclient) and returns a finish callback that exports the finished span.
func (r *Runtime) StartSpan(ctx context.Context, name string) (context.Context, func(statusCode int)) {
	spanCtx, span := StartSpan(ctx, name)
	var exp *Exporter
	if r != nil {
		exp = r.Exporter
	}
	return spanCtx, func(statusCode int) {
		FinishSpan(span, statusCode, exp)
	}
}

// Shutdown drains queued OTLP spans and flushes pending Sentry events within
// ctx. Safe to call on a nil Runtime.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	if r.DatadogLogs != nil {
		if err := r.DatadogLogs.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if r.OTLPLogs != nil {
		if err := r.OTLPLogs.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if r.PostHog != nil {
		if err := r.PostHog.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if r.Exporter != nil {
		if err := r.Exporter.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if r.Tracker != nil {
		flushCtx := ctx
		var cancel context.CancelFunc
		if r.SentryFlushTimeout > 0 {
			flushCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), r.SentryFlushTimeout)
		}
		_ = r.Tracker.Flush(flushCtx)
		if cancel != nil {
			cancel()
		}
		r.Tracker.Close()
	}
	return errors.Join(errs...)
}

func resolveDeploymentEnvironment() string {
	for _, key := range []string{"DD_ENV", "SENTRY_ENVIRONMENT", "OTEL_DEPLOYMENT_ENVIRONMENT"} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

func loadOTLPConfigFromEnv(cfg *RuntimeConfig) error {
	cfg.OTLPEndpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	cfg.OTLPTracesEndpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
	cfg.OTLPLogsEndpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"))
	cfg.OTLPHeaders = os.Getenv("OTEL_EXPORTER_OTLP_HEADERS")

	gatewayEndpoint := strings.TrimRight(strings.TrimSpace(os.Getenv("CHEF_OTLP_GATEWAY_ENDPOINT")), "/")
	if gatewayEndpoint != "" {
		if cfg.OTLPEndpoint == "" && cfg.OTLPTracesEndpoint == "" {
			cfg.OTLPTracesEndpoint = gatewayEndpoint + "/v1/traces"
		}
		if cfg.OTLPLogsEndpoint == "" {
			cfg.OTLPLogsEndpoint = gatewayEndpoint + "/v1/logs"
		}
		if strings.TrimSpace(cfg.OTLPHeaders) == "" {
			cfg.OTLPHeaders = os.Getenv("CHEF_OTLP_GATEWAY_HEADERS")
		}
	}

	var err error
	if cfg.OTLPTimeout, err = parseEnvMillis("CHEF_OTLP_EXPORT_TIMEOUT_MS"); err != nil {
		return err
	}
	if gatewayEndpoint != "" && cfg.OTLPTimeout <= 0 {
		cfg.OTLPTimeout = defaultSinkExportTimeout
	}
	if cfg.OTLPBatchSize, err = parseEnvInt("CHEF_OTLP_BATCH_SIZE"); err != nil {
		return err
	}
	if cfg.OTLPFlushInterval, err = parseEnvMillis("CHEF_OTLP_FLUSH_INTERVAL_MS"); err != nil {
		return err
	}
	if cfg.OTLPBuffer, err = parseEnvInt("CHEF_OTLP_BUFFER_SIZE"); err != nil {
		return err
	}
	if cfg.OTLPErrorLogInterval, err = parseEnvMillis("CHEF_OTLP_ERROR_LOG_INTERVAL_MS"); err != nil {
		return err
	}
	if (cfg.OTLPEndpoint != "" || cfg.OTLPTracesEndpoint != "") && cfg.OTLPTimeout <= 0 {
		return fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT requires positive CHEF_OTLP_EXPORT_TIMEOUT_MS")
	}
	return nil
}

func loadSentryConfigFromEnv(cfg *RuntimeConfig) error {
	var err error
	cfg.Sentry.Component = cfg.Component
	cfg.Sentry.DSN = strings.TrimSpace(os.Getenv("SENTRY_DSN"))
	cfg.Sentry.Environment = cfg.Environment
	cfg.Sentry.Release = strings.TrimSpace(os.Getenv("SENTRY_RELEASE"))
	if cfg.Sentry.Release == "" {
		cfg.Sentry.Release = cfg.Version
	}
	if cfg.Sentry.SampleRate, err = parseEnvFloat("SENTRY_SAMPLE_RATE"); err != nil {
		return err
	}
	if cfg.Sentry.MaxBreadcrumbs, err = parseEnvInt("SENTRY_MAX_BREADCRUMBS"); err != nil {
		return err
	}
	if cfg.Sentry.HTTPTimeout, err = parseEnvMillis("CHEF_SENTRY_HTTP_TIMEOUT_MS"); err != nil {
		return err
	}
	if cfg.SentryFlushTimeout, err = parseEnvMillis("CHEF_SENTRY_FLUSH_TIMEOUT_MS"); err != nil {
		return err
	}
	if cfg.Sentry.DSN != "" {
		if cfg.Sentry.HTTPTimeout <= 0 {
			return fmt.Errorf("SENTRY_DSN requires positive CHEF_SENTRY_HTTP_TIMEOUT_MS")
		}
		if cfg.SentryFlushTimeout <= 0 {
			return fmt.Errorf("SENTRY_DSN requires positive CHEF_SENTRY_FLUSH_TIMEOUT_MS")
		}
	}
	return nil
}

func parseEnvMillis(name string) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 || ms > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("invalid %s %q: expected non-negative integer milliseconds", name, raw)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func parseEnvInt(name string) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: expected an integer", name, raw)
	}
	return val, nil
}

func parseEnvFloat(name string) (float64, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, nil
	}
	val, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, fmt.Errorf("invalid %s %q: expected a finite number", name, raw)
	}
	return val, nil
}
