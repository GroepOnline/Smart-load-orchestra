package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// Release builds inject these via -ldflags "-X main.version=..."; commit and
// buildDate fall back to Go VCS build info when available.
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func buildVersionLine() string {
	v, c, d := version, commit, buildDate
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range bi.Settings {
			switch setting.Key {
			case "vcs.revision":
				if c == "unknown" {
					c = setting.Value
				}
			case "vcs.time":
				if d == "unknown" {
					d = setting.Value
				}
			}
		}
	}
	return fmt.Sprintf("chef-relay %s commit=%s built=%s\n", v, c, d)
}

type systemClock struct{}

func (systemClock) Now() time.Time { return clock.NowUTC() }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	return runWithOutput(ctx, args, os.Stdout)
}

func runWithOutput(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("chef-relay", flag.ContinueOnError)
	versionFlag := flags.Bool("version", false, "print version information and exit")
	configFlag := flags.String("config", "", "relay Class-C config file (env CHEF_RELAY_CONFIG)")
	listenFlag := flags.String("listen", "", "listen address for /healthz, /readyz and /metrics (env CHEF_LISTEN_ADDR); empty validates config and exits")
	consumerFlag := flags.String("consumer", "", "Valkey Streams consumer name (env CHEF_RELAY_CONSUMER)")
	levelFlag := flags.String("log-level", "", "log level: debug, info, warn or error (env CHEF_LOG_LEVEL)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	if *versionFlag {
		_, err := io.WriteString(stdout, buildVersionLine())
		return err
	}

	configPath := envOr(*configFlag, "CHEF_RELAY_CONFIG")
	if configPath == "" {
		configPath = "configs/relay.json"
	}
	fileCfg, err := relay.LoadFileConfig(configPath)
	if err != nil {
		return err
	}
	consumerName, err := resolveConsumerName(*consumerFlag)
	if err != nil {
		return err
	}
	workerCfg, err := fileCfg.RuntimeConfig(consumerName)
	if err != nil {
		return err
	}

	addr := envOr(*listenFlag, "CHEF_LISTEN_ADDR")
	if addr == "" {
		return nil
	}

	obsRuntime, err := observability.NewRuntimeFromEnv("relay", version, envOr(*levelFlag, "CHEF_LOG_LEVEL"), os.Stderr)
	if err != nil {
		return err
	}
	defer func() {
		drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), workerCfg.HTTPShutdownTimeout)
		_ = obsRuntime.Shutdown(drainCtx)
		drainCancel()
	}()
	logger := obsRuntime.Logger

	valkeyCheck, vk, err := valkeyboot.OpenReadinessFromEnv(valkeyboot.WithClusterConfig(workerCfg.ValkeyCluster))
	if err != nil {
		return err
	}
	defer func() { _ = vk.Close() }()

	worker, authResolver, err := buildWorker(workerCfg, vk.DurabilityPin(), logger)
	if err != nil {
		return err
	}
	defer func() { _ = authResolver.Close() }()

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	defer func() { _ = ln.Close() }()

	return serveRelay(ctx, ln, valkeyCheck, workerCfg, worker, logger, obsRuntime)
}

func buildWorker(cfg relay.Config, pin redisstore.SlotClientProvider, logger *slog.Logger) (*relay.Worker, *auth.Resolver, error) {
	clock := systemClock{}
	outbox, err := redisstore.NewOutboxStore(pin, clock, cfg.EventShardCount, cfg.WritePin)
	if err != nil {
		return nil, nil, err
	}
	entities, err := redisstore.NewEntityStore(pin, clock, cfg.WritePin)
	if err != nil {
		return nil, nil, err
	}
	authResolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       os.Getenv("CHEF_SECRET_FILE_ROOT"),
		MaxSecretBytes: cfg.SecretMaxBytes,
	})
	if err != nil {
		return nil, nil, err
	}
	secretResolver, err := webhook.NewEntitySecretResolver(entities, authResolver, cfg.WebhookSecretBinding)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	destLookup, err := webhook.NewEntityDestinationLookup(entities)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	dispatcher, err := webhook.NewSubscriptionDispatcher(
		version,
		secretResolver,
		pin,
		cfg.WritePin,
		cfg.WebhookDeliveryTimeout,
		webhook.WithDestinationLookup(destLookup),
		webhook.WithRetryPolicy(webhook.RetryPolicy{
			InitialBackoff: cfg.RetryInitialBackoff,
			MaxBackoff:     cfg.RetryMaxBackoff,
			MaxRetryAfter:  cfg.RetryMaxRetryAfter,
		}),
	)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	worker, err := relay.NewWorker(cfg, relay.Dependencies{
		Slots:        pin,
		Outbox:       outbox,
		Destinations: entities,
		Deliverer:    dispatcher,
		Logger:       logger,
	})
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	return worker, authResolver, nil
}

func resolveRelayObservability(logger *slog.Logger, obs []*observability.Runtime) *observability.Runtime {
	if len(obs) > 0 && obs[0] != nil {
		return obs[0]
	}
	return &observability.Runtime{Logger: logger}
}

func serveRelay(ctx context.Context, ln net.Listener, valkeyCheck observability.Check, cfg relay.Config, worker *relay.Worker, logger *slog.Logger, obs ...*observability.Runtime) error {
	obsRuntime := resolveRelayObservability(logger, obs)
	health, err := observability.NewHealth([]string{"relay"}, []observability.Check{valkeyCheck})
	if err != nil {
		return err
	}
	metrics := observability.NewMetrics(observability.MetricsConfig{
		Version:   version,
		Planes:    []string{"relay"},
		Readiness: health.CheckAll,
		ExtraExposition: func(mCtx context.Context, out *strings.Builder) {
			worker.WriteMetrics(mCtx, out)
			obsRuntime.Exporter.WriteMetrics(mCtx, out)
		},
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mux.Handle("GET /metrics", metrics.Handler())

	handler := obsRuntime.WrapHTTP(metrics.Instrument(mux))
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workerErr := make(chan error, 1)
	go func() {
		workerErr <- observability.RunWorkerErr(runCtx, obsRuntime.Tracker, logger, "relay_worker", worker.Run)
	}()

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	logger.LogAttrs(ctx, slog.LevelInfo, "chef-relay listening",
		slog.String("addr", ln.Addr().String()),
		slog.Bool("otlp", obsRuntime.Exporter != nil),
		slog.Bool("sentry", obsRuntime.Tracker != nil),
	)

	var runErr error
	workerDone := false
	select {
	case err := <-workerErr:
		workerDone = true
		runErr = err
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve %s: %w", ln.Addr(), err)
			errCtx, _ := obsRuntime.Tracker.ContextWithWorkerHub(ctx, "relay_http")
			observability.AddBreadcrumb(errCtx, "relay", "http server exited with error", map[string]any{"addr": ln.Addr().String()})
			observability.CaptureError(errCtx, runErr)
		}
	case <-ctx.Done():
	}

	cancel()
	if !workerDone {
		workerWait := cfg.WorkerShutdownTimeout + time.Second
		timer := time.NewTimer(workerWait)
		select {
		case err := <-workerErr:
			timer.Stop()
			if err != nil && runErr == nil {
				runErr = err
			}
		case <-timer.C:
			logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelError, "chef-relay worker did not stop within shutdown budget",
				slog.Duration("timeout", workerWait))
			if runErr == nil {
				runErr = fmt.Errorf("relay: worker did not stop within %s", workerWait)
			}
			errCtx, _ := obsRuntime.Tracker.ContextWithWorkerHub(context.WithoutCancel(ctx), "relay_shutdown")
			observability.AddBreadcrumb(errCtx, "relay", "worker shutdown exceeded budget", map[string]any{"timeout": workerWait.String()})
			observability.CaptureError(errCtx, runErr)
		}
	}
	drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.HTTPShutdownTimeout)
	defer drainCancel()
	if err := srv.Shutdown(drainCtx); err != nil {
		_ = srv.Close()
	}
	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "chef-relay stopped")
	return runErr
}

func resolveConsumerName(flagValue string) (string, error) {
	if v := envOr(flagValue, "CHEF_RELAY_CONSUMER"); v != "" {
		return v, nil
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "", fmt.Errorf("relay: consumer name required via --consumer or CHEF_RELAY_CONSUMER")
	}
	return fmt.Sprintf("relay-%s-%d", host, os.Getpid()), nil
}

func envOr(flagValue, envKey string) string {
	if flagValue != "" {
		return flagValue
	}
	return os.Getenv(envKey)
}
