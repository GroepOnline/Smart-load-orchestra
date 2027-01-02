package serverapp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	replayBundlePath              = "/v1/telemetry/replay-bundle"
	defaultRemoteReplayTimeout    = 10 * time.Second
	maxRemoteReplayTimeoutMS      = math.MaxInt64 / int64(time.Millisecond)
	maxRemoteReplayErrorBodyBytes = 512
)

type httpILBReplayExporter struct {
	endpoint    string
	client      pkgauth.Doer
	tokenSource pkgauth.TokenSource
}

func inProcessILBReplayExporter(telemetrySvc *telemetryapi.Service) controlsvc.ILBReplayExporter {
	if telemetrySvc == nil {
		return nil
	}
	return controlsvc.ILBReplayExporterFunc(func(ctx context.Context, w io.Writer, params controlsvc.ILBReplayExportParams) (int, error) {
		summary, err := telemetrySvc.ExportReplayBundle(ctx, w, telemetryapi.ReplayExportFilter{
			SinceMs: params.SinceMs, UntilMs: params.UntilMs, MaxEvents: params.MaxEvents,
		})
		return summary.Total, err
	})
}

func newRemoteTelemetryReplayExporterFromEnv(cfg controlPlaneFile) (controlsvc.ILBReplayExporter, error) {
	endpoint := strings.TrimSpace(os.Getenv("CHEF_TELEMETRY_PLANE_URL"))
	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg.TelemetryPlaneURL)
	}
	if endpoint == "" {
		return nil, nil
	}
	normalized, err := normalizeRemoteReplayEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	timeout, err := resolveRemoteReplayTimeout(cfg.TelemetryPlaneTimeoutMS)
	if err != nil {
		return nil, err
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, fmt.Errorf("remote telemetry replay HTTP client: %w", err)
	}
	client.Timeout = timeout
	tokenSource, err := pkgauth.NewTokenSourceFromEnv(pkgauth.TokenSourceEnvOptions{
		TokenURL:         os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN_URL"),
		ClientID:         os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_ID"),
		ClientSecret:     os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_SECRET"),
		ClientSecretFile: os.Getenv("CHEF_TELEMETRY_PLANE_CLIENT_SECRET_FILE"),
		PrivateKeyFile:   os.Getenv("CHEF_TELEMETRY_PLANE_PRIVATE_KEY_FILE"),
		PrivateKeyID:     os.Getenv("CHEF_TELEMETRY_PLANE_PRIVATE_KEY_ID"),
		DPoPKeyFile:      os.Getenv("CHEF_TELEMETRY_PLANE_DPOP_KEY_FILE"),
		AuthMethod:       os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_METHOD"),
		Resource:         os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_RESOURCE"),
		Scope:            os.Getenv("CHEF_TELEMETRY_PLANE_AUTH_SCOPE"),
		StaticToken:      os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN"),
		StaticTokenFile:  os.Getenv("CHEF_TELEMETRY_PLANE_TOKEN_FILE"),
		RequireToken:     true,
		Component:        "server",
		Version:          version,
		Timeout:          timeout,
		Client:           client,
	})
	if err != nil {
		return nil, fmt.Errorf("remote telemetry replay token source: %w", err)
	}
	return &httpILBReplayExporter{
		endpoint:    normalized,
		client:      client,
		tokenSource: tokenSource,
	}, nil
}

func normalizeRemoteReplayEndpoint(raw string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", fmt.Errorf("remote telemetry replay endpoint is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("invalid remote telemetry replay endpoint %q", raw)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("remote telemetry replay endpoint must not embed credentials")
	}
	return trimmed, nil
}

func resolveRemoteReplayTimeout(configTimeoutMS int64) (time.Duration, error) {
	if raw := strings.TrimSpace(os.Getenv("CHEF_TELEMETRY_PLANE_TIMEOUT_MS")); raw != "" {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms < 1 || ms > maxRemoteReplayTimeoutMS {
			return 0, fmt.Errorf("invalid CHEF_TELEMETRY_PLANE_TIMEOUT_MS %q: expected positive integer milliseconds within duration bounds", raw)
		}
		return time.Duration(ms) * time.Millisecond, nil
	}
	if configTimeoutMS > maxRemoteReplayTimeoutMS {
		return 0, fmt.Errorf("control plane config telemetry_plane_timeout_ms exceeds maximum duration")
	}
	if configTimeoutMS > 0 {
		return time.Duration(configTimeoutMS) * time.Millisecond, nil
	}
	if configTimeoutMS < 0 {
		return 0, fmt.Errorf("control plane config telemetry_plane_timeout_ms must be positive")
	}
	return defaultRemoteReplayTimeout, nil
}

func (e *httpILBReplayExporter) ExportReplayBundle(ctx context.Context, w io.Writer, params controlsvc.ILBReplayExportParams) (int, error) {
	targetURL := e.buildExportURL(params)
	res, usedToken, err := pkgauth.DoWithAuthRetry(ctx, e.tokenSource, func(token string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Accept", "application/x-ndjson")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		return req, nil
	}, e.client.Do)
	if err != nil {
		return 0, fmt.Errorf("remote telemetry replay request: %w", pkgauth.RedactError(e.tokenSource, err, usedToken))
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode != http.StatusOK {
		snippetRaw, _ := io.ReadAll(io.LimitReader(res.Body, maxRemoteReplayErrorBodyBytes))
		snippet := strings.TrimSpace(string(snippetRaw))
		if snippet != "" {
			return 0, fmt.Errorf("remote telemetry replay export returned HTTP %d: %s", res.StatusCode, snippet)
		}
		return 0, fmt.Errorf("remote telemetry replay export returned HTTP %d", res.StatusCode)
	}

	cw := &ndjsonCountingWriter{dst: w}
	if _, err := io.Copy(cw, res.Body); err != nil {
		return cw.count(), err
	}
	return cw.count(), nil
}

func (e *httpILBReplayExporter) buildExportURL(params controlsvc.ILBReplayExportParams) string {
	query := url.Values{}
	if params.SinceMs > 0 {
		query.Set("since_ms", strconv.FormatInt(params.SinceMs, 10))
	}
	if params.UntilMs > 0 {
		query.Set("until_ms", strconv.FormatInt(params.UntilMs, 10))
	}
	if params.MaxEvents > 0 {
		query.Set("max_events", strconv.Itoa(params.MaxEvents))
	}
	if encoded := query.Encode(); encoded != "" {
		return e.endpoint + replayBundlePath + "?" + encoded
	}
	return e.endpoint + replayBundlePath
}

type ndjsonCountingWriter struct {
	dst              io.Writer
	records          int
	inLineHasContent bool
}

func (w *ndjsonCountingWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	for _, b := range p[:n] {
		if b == '\n' {
			if w.inLineHasContent {
				w.records++
				w.inLineHasContent = false
			}
		} else if b != ' ' && b != '\t' && b != '\r' {
			w.inLineHasContent = true
		}
	}
	return n, err
}

func (w *ndjsonCountingWriter) count() int {
	if w.inLineHasContent {
		return w.records + 1
	}
	return w.records
}

func runPerPassLeasedWorker(workers *backgroundWorkerGroup, name, leaseKey string, interval, leaseWindow time.Duration, leaseStore workerlease.LeaseStore, logger *slog.Logger, pass func(context.Context, func(context.Context) error), metrics ...*workerlease.Metrics) {
	if workers == nil || pass == nil || interval <= 0 {
		return
	}
	if leaseStore == nil {
		unguarded := func(ctx context.Context) { pass(ctx, nil) }
		workers.Go(name, func(ctx context.Context) {
			workerlease.RunEventLoop(ctx, interval, nil, unguarded)
		})
		return
	}
	coord, err := workerlease.New(leaseStore, workerlease.Config{
		Key:         leaseKey,
		HolderID:    workerlease.NewHolderID(name),
		LeaseWindow: resolveWorkerLeaseWindow(interval, leaseWindow),
		Clock:       systemClock{},
		Logger:      logger,
		Metrics:     workerlease.FirstMetrics(metrics...),
	})
	if err != nil {
		logger.Warn("worker lease coordinator disabled; falling back to unleased loop", "worker", name, "lease_key", leaseKey, "error", err)
		unguarded := func(ctx context.Context) { pass(ctx, nil) }
		workers.Go(name, func(ctx context.Context) {
			workerlease.RunEventLoop(ctx, interval, nil, unguarded)
		})
		return
	}
	validateFence := coord.NewFenceGuard(logger, name)
	workers.Go(name, func(ctx context.Context) {
		workerlease.RunEventLoop(ctx, interval, nil, func(callCtx context.Context) {
			coord.RunIfLeader(callCtx, func(passCtx context.Context) {
				pass(passCtx, validateFence)
			})
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(callCtx), 2*time.Second)
			defer cancel()
			if relErr := coord.Release(releaseCtx); relErr != nil && logger != nil {
				logger.Warn("worker lease release failed", "worker", name, "lease_key", leaseKey, "error", relErr)
			}
		})
	})
}

func attachInProcessILBReplayExporter(handlers *planeHandlers) {
	if handlers.controlService != nil && handlers.telemetryService != nil {
		handlers.controlService.SetILBReplayExporter(inProcessILBReplayExporter(handlers.telemetryService))
	}
}
