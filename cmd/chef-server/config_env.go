package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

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
	settings.shutdown, err = valkeyboot.ParseEnvMillis("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS")
	if err != nil {
		return settings, err
	}
	settings.otlp = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	settings.otlpTimeout, err = valkeyboot.ParseEnvMillis("CHEF_OTLP_EXPORT_TIMEOUT_MS")
	if err != nil {
		return settings, err
	}
	if settings.otlp != "" && settings.otlpTimeout <= 0 {
		return settings, fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT requires positive CHEF_OTLP_EXPORT_TIMEOUT_MS")
	}
	settings.sentry, settings.sentryFlush, err = errorTrackingConfig()
	return settings, err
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
