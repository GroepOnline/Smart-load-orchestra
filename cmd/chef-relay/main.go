package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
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

func (systemClock) Now() time.Time { return time.Now().UTC() }

type valkeyConn interface {
	Ping(ctx context.Context) *redis.StatusCmd
	Close() error
	Pin() redisstore.SlotClientProvider
}

type standaloneConn struct{ *redis.Client }

func (c standaloneConn) Pin() redisstore.SlotClientProvider {
	return redisstore.NewStandalonePin(c.Client)
}

type clusterConn struct{ *redis.ClusterClient }

func (c clusterConn) Pin() redisstore.SlotClientProvider {
	return redisstore.NewClusterPin(c.ClusterClient)
}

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

	level, err := observability.ParseLevel(envOr(*levelFlag, "CHEF_LOG_LEVEL"))
	if err != nil {
		return err
	}
	logger := observability.NewLogger(level, os.Stderr)

	vk, readyTimeout, err := openValkey()
	if err != nil {
		return err
	}
	defer func() { _ = vk.Close() }()

	worker, authResolver, err := buildWorker(workerCfg, vk.Pin(), logger)
	if err != nil {
		return err
	}
	defer func() { _ = authResolver.Close() }()

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	defer func() { _ = ln.Close() }()

	return serveRelay(ctx, ln, vk, readyTimeout, workerCfg, worker, logger)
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
	authResolver, err := buildAuthResolver(cfg)
	if err != nil {
		return nil, nil, err
	}
	secretResolver, err := webhook.NewEntitySecretResolver(entities, authResolver, cfg.WebhookSecretBinding)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	dispatcher, err := webhook.NewSubscriptionDispatcher(version, secretResolver, pin, cfg.WritePin, cfg.WebhookDeliveryTimeout)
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

func buildAuthResolver(cfg relay.Config) (*auth.Resolver, error) {
	var custom []auth.Backend
	vb, err := auth.NewVaultBackendFromEnv(cfg.WebhookDeliveryTimeout, cfg.SecretMaxBytes, version)
	if err != nil {
		return nil, fmt.Errorf("relay: vault backend: %w", err)
	}
	if vb != nil {
		custom = append(custom, vb)
	}
	authResolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       os.Getenv("CHEF_SECRET_FILE_ROOT"),
		MaxSecretBytes: cfg.SecretMaxBytes,
		Custom:         custom,
	})
	if err != nil {
		if closer, ok := vb.(io.Closer); ok {
			_ = closer.Close()
		}
		return nil, err
	}
	return authResolver, nil
}

func serveRelay(ctx context.Context, ln net.Listener, vk valkeyConn, readyTimeout time.Duration, cfg relay.Config, worker *relay.Worker, logger *slog.Logger) error {
	health, err := observability.NewHealth([]string{"relay"}, []observability.Check{{
		Name: "valkey",
		Func: func(ctx context.Context) error {
			if readyTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, readyTimeout)
				defer cancel()
			}
			return vk.Ping(ctx).Err()
		},
	}})
	if err != nil {
		return err
	}
	metrics := observability.NewMetrics(observability.MetricsConfig{
		Version:         version,
		Planes:          []string{"relay"},
		Readiness:       health.CheckAll,
		ExtraExposition: worker.WriteMetrics,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health.Live)
	mux.HandleFunc("GET /readyz", health.Ready)
	mux.Handle("GET /metrics", metrics.Handler())

	handler := observability.LogRequests(logger)(metrics.Instrument(mux))
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workerErr := make(chan error, 1)
	go func() { workerErr <- worker.Run(runCtx) }()

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	logger.LogAttrs(ctx, slog.LevelInfo, "chef-relay listening", slog.String("addr", ln.Addr().String()))

	var runErr error
	workerDone := false
	select {
	case err := <-workerErr:
		workerDone = true
		runErr = err
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve %s: %w", ln.Addr(), err)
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

func openValkey() (valkeyConn, time.Duration, error) {
	addr := strings.TrimSpace(os.Getenv("CHEF_REDIS_ADDR"))
	clusterRaw := strings.TrimSpace(os.Getenv("CHEF_REDIS_CLUSTER_ADDRS"))
	if addr != "" && clusterRaw != "" {
		return nil, 0, fmt.Errorf("choose either CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS, not both")
	}
	if addr == "" && clusterRaw == "" {
		return nil, 0, fmt.Errorf("CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS is required")
	}
	var tlsConfig *tls.Config
	if raw := os.Getenv("CHEF_REDIS_TLS_ENABLED"); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, 0, fmt.Errorf("invalid CHEF_REDIS_TLS_ENABLED %q: expected boolean", raw)
		}
		if enabled {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS13}
		}
	}
	readyTimeout, err := envMillis("CHEF_REDIS_READINESS_TIMEOUT_MS")
	if err != nil {
		return nil, 0, err
	}
	username := os.Getenv("CHEF_REDIS_ACL_USER")
	password := os.Getenv("CHEF_REDIS_ACL_PASSWORD")
	if clusterRaw != "" {
		var addrs []string
		for _, part := range strings.Split(clusterRaw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				addrs = append(addrs, p)
			}
		}
		if len(addrs) == 0 {
			return nil, 0, fmt.Errorf("CHEF_REDIS_CLUSTER_ADDRS must contain at least one address")
		}
		client := redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:                    addrs,
			Username:                 username,
			Password:                 password,
			DisableIdentity:          true,
			TLSConfig:                tlsConfig,
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		})
		return clusterConn{client}, readyTimeout, nil
	}
	client := redis.NewClient(&redis.Options{
		Addr:                     addr,
		Username:                 username,
		Password:                 password,
		DisableIdentity:          true,
		TLSConfig:                tlsConfig,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	return standaloneConn{client}, readyTimeout, nil
}

func envOr(flagValue, envKey string) string {
	if flagValue != "" {
		return flagValue
	}
	return os.Getenv(envKey)
}

func envMillis(envKey string) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return 0, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 || ms > relay.MaxDurationMillis {
		return 0, fmt.Errorf("invalid %s %q: expected milliseconds between 0 and %d", envKey, raw, relay.MaxDurationMillis)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
