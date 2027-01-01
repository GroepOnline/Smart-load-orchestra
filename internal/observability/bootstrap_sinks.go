package observability

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"
)

const defaultSinkExportTimeout = 5 * time.Second

// RuntimeDatadogConfig carries Datadog EU Logs HTTP intake settings loaded from
// environment variables or caller configuration.
type RuntimeDatadogConfig struct {
	APIKey        string
	Site          string
	IntakeURL     string
	Service       string
	Source        string
	Tags          string
	ExportTimeout time.Duration
	Buffer        int
}

// RuntimePostHogConfig carries PostHog EU operational event settings loaded
// from environment variables or caller configuration.
type RuntimePostHogConfig struct {
	APIKey        string
	Host          string
	DistinctID    string
	ExportTimeout time.Duration
	Buffer        int
}

func loadDatadogConfigFromEnv(cfg *RuntimeConfig) error {
	cfg.Datadog.APIKey = strings.TrimSpace(os.Getenv("DD_API_KEY"))
	site := strings.TrimSpace(os.Getenv("DD_SITE"))
	if site == "" {
		site = defaultDatadogSite
	}
	cfg.Datadog.Site = site
	cfg.Datadog.IntakeURL = strings.TrimSpace(os.Getenv("DD_LOGS_INTAKE_URL"))
	cfg.Datadog.Service = strings.TrimSpace(os.Getenv("DD_SERVICE"))
	cfg.Datadog.Source = strings.TrimSpace(os.Getenv("DD_SOURCE"))
	cfg.Datadog.Tags = strings.TrimSpace(os.Getenv("DD_TAGS"))

	var err error
	if cfg.Datadog.ExportTimeout, err = parseEnvMillis("CHEF_DD_EXPORT_TIMEOUT_MS"); err != nil {
		return err
	}
	if cfg.Datadog.Buffer, err = parseEnvInt("CHEF_DD_BUFFER_SIZE"); err != nil {
		return err
	}
	return nil
}

func loadPostHogConfigFromEnv(cfg *RuntimeConfig) error {
	apiKey := strings.TrimSpace(os.Getenv("POSTHOG_API_KEY"))
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("POSTHOG_PROJECT_KEY"))
	}
	cfg.PostHog.APIKey = apiKey
	host := strings.TrimSpace(os.Getenv("POSTHOG_HOST"))
	if host == "" {
		host = strings.TrimSpace(os.Getenv("POSTHOG_INGEST_HOST"))
	}
	cfg.PostHog.Host = host
	cfg.PostHog.DistinctID = strings.TrimSpace(os.Getenv("POSTHOG_DISTINCT_ID"))

	var err error
	if cfg.PostHog.ExportTimeout, err = parseEnvMillis("CHEF_POSTHOG_EXPORT_TIMEOUT_MS"); err != nil {
		return err
	}
	if cfg.PostHog.Buffer, err = parseEnvInt("CHEF_POSTHOG_BUFFER_SIZE"); err != nil {
		return err
	}
	return nil
}

func resolveSinkTimeout(primary, fallback time.Duration) time.Duration {
	if primary > 0 {
		return primary
	}
	if fallback > 0 {
		return fallback
	}
	return defaultSinkExportTimeout
}

func buildDatadogTags(cfg RuntimeConfig) string {
	var parts []string
	if cfg.Environment != "" {
		parts = append(parts, "env:"+cfg.Environment)
	}
	if cfg.Version != "" {
		parts = append(parts, "version:"+cfg.Version)
	}
	if extra := strings.TrimSpace(cfg.Datadog.Tags); extra != "" {
		parts = append(parts, extra)
	}
	return strings.Join(parts, ",")
}

func newRuntimeSinks(cfg RuntimeConfig, client Doer) (*LogExporter, *LogExporter, *PostHogExporter, error) {
	var ddLogs *LogExporter
	var otlpLogs *LogExporter
	var postHog *PostHogExporter
	cleanup := func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = ddLogs.Shutdown(shutCtx)
		_ = otlpLogs.Shutdown(shutCtx)
		_ = postHog.Shutdown(shutCtx)
	}

	if strings.TrimSpace(cfg.Datadog.APIKey) != "" {
		service := strings.TrimSpace(cfg.Datadog.Service)
		if service == "" {
			service = cfg.ServiceName
		}
		var err error
		ddLogs, err = NewDatadogLogExporter(DatadogLogsConfig{
			APIKey:        cfg.Datadog.APIKey,
			Site:          cfg.Datadog.Site,
			IntakeURL:     cfg.Datadog.IntakeURL,
			Service:       service,
			Source:        cfg.Datadog.Source,
			Tags:          buildDatadogTags(cfg),
			Client:        client,
			Buffer:        cfg.Datadog.Buffer,
			ExportTimeout: resolveSinkTimeout(cfg.Datadog.ExportTimeout, cfg.OTLPTimeout),
		})
		if err != nil {
			cleanup()
			return nil, nil, nil, err
		}
	}

	if strings.TrimSpace(cfg.OTLPLogsEndpoint) != "" {
		parsedHeaders, err := ParseOTLPHeaders(cfg.OTLPHeaders)
		if err != nil {
			cleanup()
			return nil, nil, nil, fmt.Errorf("observability: parse OTLP log headers: %w", err)
		}
		otlpLogs, err = NewOTLPLogExporter(OTLPLogsConfig{
			LogsEndpoint:   cfg.OTLPLogsEndpoint,
			Headers:        parsedHeaders,
			ServiceName:    cfg.ServiceName,
			ServiceVersion: cfg.Version,
			Environment:    cfg.Environment,
			Client:         client,
			Buffer:         cfg.OTLPBuffer,
			ExportTimeout:  resolveSinkTimeout(cfg.OTLPTimeout, 0),
		})
		if err != nil {
			cleanup()
			return nil, nil, nil, err
		}
	}

	if strings.TrimSpace(cfg.PostHog.APIKey) != "" {
		var err error
		postHog, err = NewPostHogExporter(PostHogConfig{
			APIKey:         cfg.PostHog.APIKey,
			Host:           cfg.PostHog.Host,
			DistinctID:     cfg.PostHog.DistinctID,
			Environment:    cfg.Environment,
			ServiceVersion: cfg.Version,
			Client:         client,
			Buffer:         cfg.PostHog.Buffer,
			ExportTimeout:  resolveSinkTimeout(cfg.PostHog.ExportTimeout, cfg.OTLPTimeout),
		})
		if err != nil {
			cleanup()
			return nil, nil, nil, err
		}
	}

	return ddLogs, otlpLogs, postHog, nil
}
