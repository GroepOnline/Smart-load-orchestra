package serverapp

import (
	"context"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopproxy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/authstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	apicors "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/cors"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

func planeVerifierFromEnv(plane string, cfg controlPlaneFile, maxTokenTTL time.Duration, denylist *auth.RevocationDenylist) (*auth.Verifier, pkgauth.Doer, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, nil, fmt.Errorf("CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL are required for the %s plane", plane)
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           client,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		Issuer:                 issuer,
		MaxTokenTTL:            maxTokenTTL,
		MinRefreshInterval:     time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
		Denylist:               denylist,
	})
	if err != nil {
		return nil, nil, err
	}
	return verifier, client, nil
}

func introspectorFromEnv(cfg controlPlaneFile, client pkgauth.Doer, denylist *auth.RevocationDenylist) (*auth.Introspector, error) {
	url := os.Getenv("CHEF_AUTH_INTROSPECT_URL")
	if url == "" {
		return nil, nil
	}
	authEnv, err := auth.ReadIntrospectAuthConfigFromEnv()
	if err != nil {
		return nil, err
	}
	return auth.NewIntrospector(auth.IntrospectorConfig{
		URL:                    url,
		Client:                 client,
		Timeout:                time.Duration(cfg.Auth.IntrospectionTimeoutMS) * time.Millisecond,
		MaxBodyBytes:           cfg.Auth.IntrospectionMaxBodyBytes,
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		ClientID:               authEnv.ClientID,
		ClientSecret:           authEnv.ClientSecret,
		AuthMethod:             authEnv.AuthMethod,
		PrivateKeyPEM:          authEnv.PrivateKeyPEM,
		KeyID:                  authEnv.KeyID,
		AssertionAudience:      authEnv.AssertionAudience,
		AssertionTTL:           authEnv.AssertionTTL,
		Denylist:               denylist,
	})
}

type dpopReplayOptions struct {
	plane      string
	pin        redisstore.SlotClientProvider
	store      auth.DPoPReplayStore
	metrics    *auth.DPoPReplayMetrics
	onPoolWake func(context.Context, string)
}

func mergeDPoPReplayOptions(plane string, pin redisstore.SlotClientProvider, opts ...dpopReplayOptions) dpopReplayOptions {
	var merged dpopReplayOptions
	if len(opts) > 0 {
		merged = opts[0]
	}
	if merged.plane == "" {
		merged.plane = plane
	}
	if merged.pin == nil {
		merged.pin = pin
	}
	return merged
}

func dpopReplayStoreFromConfig(cfg controlPlaneFile, opts ...dpopReplayOptions) (auth.DPoPReplayStore, error) {
	var opt dpopReplayOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.store != nil {
		return opt.store, nil
	}
	if opt.pin != nil {
		return authstore.NewRedisDPoPReplayStore(authstore.RedisDPoPReplayConfig{
			Slots:   opt.pin,
			Plane:   opt.plane,
			TTL:     time.Duration(cfg.Auth.DPoPReplayTTLMS) * time.Millisecond,
			Timeout: time.Duration(cfg.Auth.DPoPReplayTimeoutMS) * time.Millisecond,
		})
	}
	return auth.NewDPoPReplayCache(
		cfg.Auth.DPoPReplayMaxEntries,
		time.Duration(cfg.Auth.DPoPReplayTTLMS)*time.Millisecond,
		nil,
	)
}

func dpopVerifierFromConfig(cfg controlPlaneFile, opts ...dpopReplayOptions) (*auth.DPoPVerifier, error) {
	var opt dpopReplayOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	replayStore, err := dpopReplayStoreFromConfig(cfg, opt)
	if err != nil {
		return nil, err
	}
	publicBaseURL := strings.TrimSpace(os.Getenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL"))
	if publicBaseURL == "" {
		publicBaseURL = strings.TrimSpace(cfg.Auth.DPoPPublicBaseURL)
	}
	trustProxy := cfg.Auth.DPoPTrustProxyHeaders
	if rawTrustProxy := strings.TrimSpace(os.Getenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS")); rawTrustProxy != "" {
		parsed, err := strconv.ParseBool(rawTrustProxy)
		if err != nil {
			return nil, fmt.Errorf("invalid CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS %q: %w", rawTrustProxy, err)
		}
		trustProxy = parsed
	}
	return auth.NewDPoPVerifier(auth.DPoPVerifierConfig{
		ClockSkew:         time.Duration(cfg.Auth.DPoPClockSkewMS) * time.Millisecond,
		ReplayStore:       replayStore,
		ReplayMetrics:     opt.metrics,
		Plane:             opt.plane,
		PublicBaseURL:     publicBaseURL,
		TrustProxyHeaders: trustProxy,
		TrustedProxyCIDRs: dpopproxy.SplitTrustedProxyCIDRs(os.Getenv("CHEF_AUTH_DPOP_TRUSTED_PROXY_CIDRS"), cfg.Auth.DPoPTrustedProxyCIDRs),
	})
}

func controlAuthenticator(cfg controlPlaneFile, denylist *auth.RevocationDenylist, opts ...dpopReplayOptions) (auth.Authenticator, error) {
	verifier, client, err := planeVerifierFromEnv("control", cfg, time.Duration(cfg.Auth.JWTMaxTTLSec)*time.Second, denylist)
	if err != nil {
		return nil, err
	}
	introspector, err := introspectorFromEnv(cfg, client, denylist)
	if err != nil {
		return nil, err
	}
	dpopVerifier, err := dpopVerifierFromConfig(cfg, opts...)
	if err != nil {
		return nil, err
	}
	return auth.NewIntrospectingAuthenticator(introspector, verifier, auth.WithDPoPVerifier(dpopVerifier))
}

func buildNodePlaneDependencies(cfg controlPlaneFile, contract offlineContract, pin redisstore.SlotClientProvider, writePin redisstore.Pin, clock systemClock) (nodeapi.Dependencies, io.Closer, error) {
	entities, err := newConfiguredEntityStore(pin, clock, writePin, cfg)
	if err != nil {
		return nodeapi.Dependencies{}, nil, err
	}
	store, err := newConfiguredStore(pin, clock, cfg)
	if err != nil {
		return nodeapi.Dependencies{}, nil, err
	}
	deps := nodeapi.Dependencies{Entities: entities, Store: store, Slots: pin, Clock: clock}
	if err := deps.PopulateCoreStores(writePin, cfg.NodeWSTicketTenant, cfg.EventShardCount); err != nil {
		return nodeapi.Dependencies{}, nil, err
	}
	credBroker, artifactPresigner, resolver, err := buildNodeBrokerAndPresigner(cfg, contract, pin, writePin, &deps.RuntimeSecrets)
	if err != nil {
		return nodeapi.Dependencies{}, nil, err
	}
	cachePresigner, cacheCloser, err := nodeapi.NewStorageCachePresigner(nodeapi.StorageCachePresignerConfig{
		Entities: entities, Resolver: resolver, FileRoot: os.Getenv("CHEF_SECRET_FILE_ROOT"), DefaultRegion: os.Getenv("CHEF_STORAGE_REGION"),
		STSTimeout: time.Duration(cfg.Node.StorageSTSTimeoutMS) * time.Millisecond, MaxResponseBytes: cfg.SecretMaxBytes, Version: version,
	})
	allClosers := multiCloser{resolver, cacheCloser}
	if err != nil {
		_ = allClosers.Close()
		return nodeapi.Dependencies{}, nil, err
	}
	downloadPresigner, err := buildTelemetryArtifactPresigner(cfg)
	if err != nil {
		_ = allClosers.Close()
		return nodeapi.Dependencies{}, nil, err
	}
	deps.Presigner, deps.CachePresigner, deps.DownloadPresigner, deps.Credentials = artifactPresigner, cachePresigner, downloadPresigner, credBroker
	return deps, allClosers, nil
}

func controlMCPAuthenticator(cfg controlPlaneFile, denylist *auth.RevocationDenylist, opts ...dpopReplayOptions) (auth.Authenticator, error) {
	mcpCfg := cfg
	if mcpAud := mcpadapter.MCPResourceURL(cfg.Auth.Audience); mcpAud != "" {
		compat := make([]string, 0, 1+len(cfg.Auth.CompatibilityAudiences))
		if baseAud := strings.TrimSpace(cfg.Auth.Audience); baseAud != "" && baseAud != mcpAud {
			compat = append(compat, baseAud)
		}
		compat = append(compat, cfg.Auth.CompatibilityAudiences...)
		mcpCfg.Auth.Audience = mcpAud
		mcpCfg.Auth.CompatibilityAudiences = compat
	}
	return controlAuthenticator(mcpCfg, denylist, opts...)
}

func buildNodePlaneRuntime(configPath string, pin redisstore.SlotClientProvider, contract offlineContract, logger *slog.Logger, denylist *auth.RevocationDenylist, opts ...dpopReplayOptions) (nodePlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	if pin == nil {
		return nodePlaneRuntime{}, fmt.Errorf("node plane requires a Valkey durability pin")
	}
	mergedOpts := mergeDPoPReplayOptions(domain.Node, pin, opts...)
	authenticator, err := nodePlaneAuthenticator(cfg, contract, denylist, mergedOpts)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	deps, closer, err := buildNodePlaneDependencies(cfg, contract, pin, writePin, clock)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	deps.OnPoolCapacityWake = mergedOpts.onPoolWake
	svc, err := nodeapi.NewService(nodeapi.Config{
		AcceptLeaseTTL:            time.Duration(contract.AcceptTTLMS) * time.Millisecond,
		RunningLeaseTTL:           time.Duration(contract.RunningLeaseTTLMS) * time.Millisecond,
		IdempotencyTTL:            time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		IdempotencyTenant:         "node",
		TicketTTL:                 time.Duration(cfg.NodeWSTicketTTLMS) * time.Millisecond,
		TicketTenant:              cfg.NodeWSTicketTenant,
		ChannelPollInterval:       time.Duration(contract.HeartbeatIntervalMS) * time.Millisecond,
		SettlementRetryInterval:   time.Duration(contract.ReaperIntervalMS) * time.Millisecond,
		SettlementScanPageSize:    cfg.DefaultPageLimit,
		ChannelPageLimit:          cfg.DefaultPageLimit,
		ReaperBatchSize:           cfg.NodeReaperBatchSize,
		MaxBodyBytes:              cfg.WAF.MaxBodyBytes,
		MaxLogMessages:            cfg.Node.LogBatchMaxMessages,
		MaxLogMessageBytes:        cfg.Node.LogMessageMaxBytes,
		MaxStoredLogLines:         cfg.Node.LogMaxStoredLines,
		LogRetentionTTL:           time.Duration(cfg.Node.LogRetentionTTLMS) * time.Millisecond,
		EventShardCount:           cfg.EventShardCount,
		ILBExecLatencyThresholdMS: cfg.ILB.LatencySaturationMS,
		WritePin:                  writePin,
		Logger:                    logger,
	}, deps)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nodePlaneRuntime{}, err
	}
	handler, hubCloser, err := wrapNodePlaneHandler(svc, authenticator, cfg)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nodePlaneRuntime{}, err
	}
	return nodePlaneRuntime{
		handler:         handler,
		service:         svc,
		closer:          multiCloser{hubCloser, closer},
		reaperInterval:  time.Duration(contract.ReaperIntervalMS) * time.Millisecond,
		reaperBatchSize: cfg.NodeReaperBatchSize,
	}, nil
}

func nodePlaneAuthenticator(cfg controlPlaneFile, contract offlineContract, denylist *auth.RevocationDenylist, opts ...dpopReplayOptions) (auth.Authenticator, error) {
	verifier, _, err := planeVerifierFromEnv("node", cfg, time.Duration(contract.NodeJWTMaxTTLSec)*time.Second, denylist)
	if err != nil {
		return nil, err
	}
	dpopVerifier, err := dpopVerifierFromConfig(cfg, opts...)
	if err != nil {
		return nil, err
	}
	nodeAuth, err := auth.NewNodeAuthenticator(verifier, nil)
	if err != nil {
		return nil, err
	}
	nodeAuth.DPoP = dpopVerifier
	return nodeAuth, nil
}

func applyNodePlaneRuntime(handlers *planeHandlers, runtime nodePlaneRuntime) {
	handlers.node = runtime.handler
	handlers.nodeService = runtime.service
	handlers.nodeReaperInterval = runtime.reaperInterval
	handlers.nodeReaperBatchSize = runtime.reaperBatchSize
	if runtime.closer != nil {
		handlers.closers = append(handlers.closers, runtime.closer)
	}
}

func initValkeyRevocationMirror(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider, denylist *auth.RevocationDenylist, metrics *auth.RevocationMetrics, logger *slog.Logger) (auth.RevocationStore, *auth.RevocationSyncer, error) {
	if pin == nil {
		return nil, nil, nil
	}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	store, err := authstore.NewValkeyRevocationStore(authstore.ValkeyRevocationConfig{
		Slots:      pin,
		WritePin:   writePin,
		MaxEntries: auth.DefaultDenylistMaxEntries,
		Timeout:    time.Duration(cfg.Auth.RevocationStoreTimeoutMS) * time.Millisecond,
	})
	if err != nil {
		return nil, nil, err
	}
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       denylist,
		SyncInterval:   time.Duration(cfg.Auth.RevocationSyncIntervalMS) * time.Millisecond,
		StaleThreshold: time.Duration(cfg.Auth.RevocationStaleThresholdMS) * time.Millisecond,
		Metrics:        metrics,
		Logger:         logger,
	})
	if err != nil {
		return nil, nil, err
	}
	if err := syncer.Hydrate(ctx); err != nil && logger != nil {
		logger.Warn("initial auth revocation hydration deferred until Valkey is reachable", "error", err)
	}
	syncer.Start(ctx)
	return store, syncer, nil
}

func buildPlaneHandlersWithBootstrap(ctx context.Context, planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, contracts ...offlineContract) (planeHandlers, error) {
	denylist := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nil)
	revocationMetrics := auth.NewRevocationMetrics()
	handlers := planeHandlers{
		denylist:           denylist,
		revocationMetrics:  revocationMetrics,
		dpopMetrics:        auth.NewDPoPReplayMetrics(planes...),
		retentionMetrics:   observability.NewRetentionMetrics(),
		workerLeaseMetrics: workerlease.NewMetrics(),
	}
	ok := false
	defer func() {
		if !ok {
			handlers.Close()
		}
	}()
	controlConfig = defaultedControlPlaneConfigPath(controlConfig)
	if schemaDir == "" {
		schemaDir = "schemas"
	}
	cfg, err := loadControlPlaneFile(controlConfig)
	if err != nil {
		return planeHandlers{}, err
	}
	if handlers.apiCORS, err = apicors.ResolveConfigFromEnv(apicors.Config{}, apicors.EnvAllowedOrigins); err != nil {
		return planeHandlers{}, err
	}
	var contract offlineContract
	if len(contracts) > 0 {
		contract = contracts[0]
		if err := cfg.Retention.ValidateAgainstAcceptTTL(contract.AcceptTTLMS); err != nil {
			return planeHandlers{}, err
		}
	}
	if err := initSharedPlaneStores(&handlers, cfg, pin, slices.Contains(planes, domain.Control)); err != nil {
		return planeHandlers{}, err
	}
	revocationStore, revocationSyncer, err := initValkeyRevocationMirror(ctx, cfg, pin, denylist, revocationMetrics, logger)
	if err != nil {
		return planeHandlers{}, err
	}
	if revocationSyncer != nil {
		handlers.revocationSyncer = revocationSyncer
		handlers.closers = append(handlers.closers, revocationSyncer)
	}
	lifecycleHandler, err := buildLifecycleWebhookHandlerFromPath(controlConfig, contract, denylist, revocationStore, revocationMetrics, logger)
	if err != nil {
		return planeHandlers{}, err
	}
	handlers.lifecycleWebhook = lifecycleHandler
	for _, plane := range planes {
		if err := attachPlaneHandler(ctx, &handlers, plane, controlConfig, schemaDir, pin, logger, bootstrapWrite, contracts); err != nil {
			return planeHandlers{}, err
		}
	}
	if handlers.controlService != nil && handlers.telemetryService != nil {
		handlers.controlService.SetILBReplayExporter(inProcessILBReplayExporter(handlers.telemetryService))
	}
	if err := attachRemoteTelemetryMCPForwarder(&handlers, cfg); err != nil {
		return planeHandlers{}, err
	}
	if err := attachControlMCPHandler(&handlers); err != nil {
		return planeHandlers{}, err
	}
	ok = true
	return handlers, nil
}

func attachRemoteTelemetryMCPForwarder(handlers *planeHandlers, cfg controlPlaneFile) error {
	if handlers.controlScoped == nil || handlers.telemetryScoped != nil || handlers.telemetryMCPForwarder != nil {
		return nil
	}
	fwd, err := mcpadapter.NewRemoteTelemetryRequestFuncFromEnv(mcpadapter.RemoteTelemetryEnvConfig{EndpointURL: cfg.TelemetryPlaneURL, TimeoutMS: cfg.TelemetryPlaneTimeoutMS, Component: "server", Version: version})
	if err != nil {
		return err
	}
	handlers.telemetryMCPForwarder = fwd
	return nil
}

func attachControlMCPHandler(handlers *planeHandlers) error {
	if handlers.controlScoped == nil || handlers.controlMCPAuth == nil {
		return nil
	}
	corsCfg, err := mcpadapter.ResolveCORSConfigFromEnv(handlers.controlMCPCORS, "CHEF_MCP_CORS_ALLOWED_ORIGINS")
	if err != nil {
		return err
	}
	srv := mcpadapter.NewServer(mcpadapter.ServerConfig{Version: version, Scopes: handlers.controlScopes})
	mcpHandler, err := mcpadapter.NewHTTPHandler(mcpadapter.HTTPConfig{
		Server:              srv,
		Authenticator:       handlers.controlMCPAuth,
		ControlHandler:      handlers.controlScoped,
		TelemetryHandler:    handlers.telemetryScoped,
		TelemetryRequestFn:  handlers.telemetryMCPForwarder,
		Scopes:              handlers.controlScopes,
		ResourceMetadataURL: mcpadapter.MCPResourceMetadataURL(handlers.controlAudience),
		CORS:                corsCfg,
	})
	if err != nil {
		return err
	}
	handlers.mcp = mcpHandler
	return nil
}

func attachPlaneHandler(ctx context.Context, handlers *planeHandlers, plane, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, contracts []offlineContract) error {
	dpopOpts := dpopReplayOptions{plane: plane, pin: pin, metrics: handlers.dpopMetrics}
	switch plane {
	case domain.Control:
		runtime, err := buildControlPlaneRuntime(ctx, controlConfig, schemaDir, pin, logger, bootstrapWrite, handlers.denylist, dpopOpts)
		if err != nil {
			return err
		}
		applyControlPlaneRuntime(handlers, runtime)
	case domain.Node:
		if len(contracts) == 0 {
			return fmt.Errorf("node plane requires the offline contract")
		}
		nodeOpts := dpopOpts
		nodeOpts.onPoolWake = redisstore.NewPoolCapacityWakeFunc(pin, systemClock{}, logger)
		if handlers.controlService != nil {
			nodeOpts.onPoolWake = handlers.controlService.NotifyPoolBacklogWake
		}
		runtime, err := buildNodePlaneRuntime(controlConfig, pin, contracts[0], logger, handlers.denylist, nodeOpts)
		if err != nil {
			return err
		}
		applyNodePlaneRuntime(handlers, runtime)
	case domain.Telemetry:
		runtime, err := buildTelemetryPlaneRuntimeWithControl(controlConfig, pin, handlers.denylist, handlers.controlService, dpopOpts)
		if err != nil {
			return err
		}
		handlers.telemetry = runtime.handler
		if scoped, ok := runtime.handler.(telemetryapi.ScopedHandlerProvider); ok {
			handlers.telemetryScoped = scoped.ScopedHandler()
		}
		handlers.telemetryService = runtime.service
		if runtime.closer != nil {
			handlers.closers = append(handlers.closers, runtime.closer)
		}
	}
	return nil
}
