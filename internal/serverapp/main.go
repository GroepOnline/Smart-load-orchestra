package serverapp

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mobileui"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

// version is stamped at release time via -ldflags "-X main.version=<v>" in cmd/chef-server.
var version = "dev"

// Run executes chef-server with the build-stamped version string.
func Run(ctx context.Context, ver string, args []string) error {
	if ver != "" {
		version = ver
	}
	return run(ctx, args)
}

func run(ctx context.Context, args []string) (runErr error) {
	flags := flag.NewFlagSet("chef-server", flag.ContinueOnError)
	planes := flags.String("planes", "control,node,telemetry", "comma-separated planes")
	listen := flags.String("listen", "", "listen address for /healthz, /readyz and plane APIs (env CHEF_LISTEN_ADDR); empty only validates planes and exits")
	configDirFlag := flags.String("config-dir", "", "bootstrap config directory (env CHEF_BOOTSTRAP_CONFIG_DIR)")
	bootstrapWriteFlag := flags.Bool("bootstrap-write", false, "write validated bootstrap config when the control plane has no ConfigRevision (env CHEF_BOOTSTRAP_WRITE)")
	controlConfigFlag := flags.String("control-config", "", "control plane config file (env CHEF_CONTROL_CONFIG)")
	schemaDirFlag := flags.String("schema-dir", "", "domain schema directory (env CHEF_SCHEMA_DIR)")
	level := flags.String("log-level", "", "log level: debug, info, warn or error (env CHEF_LOG_LEVEL)")
	mobileUIFlag := flags.Bool("mobile-ui", false, "enable embedded mobile PWA at /app (env CHEF_MOBILE_UI_ENABLED)")
	mobileUIClientIDFlag := flags.String("mobile-ui-client-id", "", "OAuth 2.1 public client_id for the mobile PWA (env CHEF_MOBILE_UI_CLIENT_ID)")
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

	settings, obsRuntime, err := initServerObservability(envOr(*level, "CHEF_LOG_LEVEL"))
	if err != nil {
		return err
	}
	defer shutdownObservabilityRuntime(ctx, obsRuntime, settings.shutdown)
	logger := obsRuntime.Logger
	auth.SetUserContextHook(observability.SetUserContext)

	controlConfigPath := defaultedControlPlaneConfigPath(envOr(*controlConfigFlag, "CHEF_CONTROL_CONFIG"))
	controlCfg, err := loadControlPlaneFile(controlConfigPath)
	if err != nil {
		return err
	}
	controlMigration, migrationWorkers := startLegacyMigrationWorker(ctx, controlCfg, valkeyClient.DurabilityPin(), logger, obsRuntime.Tracker)
	defer migrationWorkers.shutdownWithDrain(ctx, settings.shutdown, logger, &runErr)

	listeners, err := openServingListeners(ctx, addr)
	if err != nil {
		return err
	}
	defer listeners.Close()

	bootstrapWrite, err := bootstrapWriteEnabled(*bootstrapWriteFlag)
	if err != nil {
		return err
	}
	mobileUI, err := mobileui.Enabled(*mobileUIFlag)
	if err != nil {
		return err
	}
	bootstrapDir := defaultedBootstrapConfigDir(*configDirFlag)
	handlers, err := buildPlaneHandlersWithBootstrap(ctx, planeList, controlConfigPath, envOr(*schemaDirFlag, "CHEF_SCHEMA_DIR"), valkeyClient.DurabilityPin(), logger, controlPlaneBootstrapOptions{write: bootstrapWrite, dir: bootstrapDir, contract: contract}, contract)
	if err != nil {
		return err
	}
	defer handlers.Close()
	handlers.controlMigration = controlMigration
	handlers.protectedResource = mcpadapter.NewProtectedResourceMetadata(controlCfg.Auth.Audience, os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER"), controlCfg.Scopes)
	for _, handler := range []*http.Handler{&handlers.control, &handlers.mcp, &handlers.node, &handlers.telemetry} {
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
		planes:       planeList,
		handlers:     handlers,
		level:        settings.obs.LogLevel,
		buckets:      settings.buckets,
		timeouts:     settings.timeouts,
		shutdown:     settings.shutdown,
		obsRuntime:   obsRuntime,
		contract:     contract,
		snapshotPush: settings.snapshotPush,
		valkeyCheck:  valkeyCheck,
		profiler:     listeners.profiler,
		pprofLn:      listeners.pprof,
		metricsLn:    listeners.metrics,
		mobileUI:     mobileUI,
		mobileUIAuth: mobileUIAuthConfig(*mobileUIClientIDFlag, controlCfg),
	})
}

func mobileUIAuthConfig(clientIDFlag string, controlCfg controlPlaneFile) mobileui.AuthConfig {
	return mobileui.AuthConfig{
		Issuer:    os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER"),
		ClientID:  mobileui.ResolveClientID(clientIDFlag),
		Resource:  controlCfg.Auth.Audience,
		Scopes:    mobileui.ScopesFromPolicy(controlCfg.Scopes),
		Telemetry: mobileui.ResolveTelemetryConfig(os.Getenv("SENTRY_ENVIRONMENT"), version),
	}
}

func defaultedBootstrapConfigDir(flagValue string) string {
	if dir := envOr(flagValue, "CHEF_BOOTSTRAP_CONFIG_DIR"); dir != "" {
		return dir
	}
	return "configs/bootstrap"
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
	obs          observability.RuntimeConfig
	buckets      []float64
	timeouts     httpTimeouts
	shutdown     time.Duration
	snapshotPush snapshotPushConfig
}

func runtimeObservabilitySettings(levelValue string) (observabilitySettings, error) {
	var settings observabilitySettings
	var err error
	settings.obs, err = observability.RuntimeConfigFromEnv("server", version, levelValue, os.Stderr)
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
	settings.snapshotPush, err = loadSnapshotPushConfigFromEnv()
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

func servingDependencies(configDirFlag string) (offlineContract, observability.Check, valkeyboot.Connection, error) {
	contract, err := loadOfflineContract(defaultedBootstrapConfigDir(configDirFlag))
	if err != nil {
		return offlineContract{}, observability.Check{}, nil, err
	}
	check, closer, err := valkeyboot.OpenReadinessFromEnv(valkeyboot.WithClusterConfig(contract.ValkeyCluster))
	if err != nil {
		return offlineContract{}, observability.Check{}, nil, err
	}
	return contract, check, closer, nil
}

func initServerObservability(levelFlag string) (observabilitySettings, *observability.Runtime, error) {
	settings, err := runtimeObservabilitySettings(levelFlag)
	if err != nil {
		return observabilitySettings{}, nil, err
	}
	obsRuntime, err := observability.NewRuntime(settings.obs)
	if err != nil {
		return observabilitySettings{}, nil, err
	}
	return settings, obsRuntime, nil
}
