package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control/scheduler"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

func startMutationJournalMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.controlMaintenanceInterval
	batch := handlers.controlMaintenanceBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("mutation journal maintenance disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("control maintenance deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, err := svc.PublishMutationJournals(ctx, batch); err != nil {
			logger.Warn("mutation journal publish pass failed", "error", err)
		}
		if _, err := svc.ReapMutationJournals(ctx, batch); err != nil {
			logger.Warn("mutation journal reap pass failed", "error", err)
		}
		if _, err := svc.ReconcileWorkflowConcurrency(ctx, batch); err != nil {
			logger.Warn("workflow concurrency reconciliation pass failed", "error", err)
		}
	}
	workers.Go("mutation_journal_maintenance", func(ctx context.Context) {
		runPeriodicWorker(ctx, interval, runOnce)
	})
}

func scheduleWorkerHolderID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "chef-server"
	}
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	return fmt.Sprintf("chef-server:%s:%d:%s", host, os.Getpid(), hex.EncodeToString(suffix[:]))
}

func startScheduleTickerMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.scheduleTickInterval
	batch := handlers.scheduleTickBatchSize
	leaseWindow := handlers.scheduleLeaseWindow
	if interval < time.Millisecond || batch < 1 || leaseWindow < time.Millisecond {
		logger.Error("schedule ticker disabled by invalid runtime config", "interval", interval, "batch_size", batch, "lease_window", leaseWindow)
		return
	}
	worker, err := scheduler.NewWorker(svc, scheduler.Config{
		HolderID:    scheduleWorkerHolderID(),
		LeaseWindow: leaseWindow,
		BatchSize:   batch,
		Logger:      logger,
	})
	if err != nil {
		logger.Error("schedule ticker initialization failed", "error", err)
		return
	}
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("schedule ticker deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, _, err := worker.Tick(ctx); err != nil {
			logger.Warn("schedule ticker pass failed", "error", err)
		}
	}
	workers.Go("schedule_ticker_maintenance", func(ctx context.Context) {
		defer func() {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if err := worker.Release(releaseCtx); err != nil && logger != nil {
				logger.Warn("schedule ticker lease release failed", "error", err)
			}
		}()
		runPeriodicWorker(ctx, interval, runOnce)
	})
}

func startNodeReaperMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.nodeService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.nodeReaperInterval
	batch := handlers.nodeReaperBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("node reaper disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("node maintenance deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, err := svc.ReapExpiredLeases(ctx); err != nil {
			logger.Warn("node lease reaper pass failed", "error", err)
		}
		if _, err := svc.ReconcileBudgetActions(ctx, interval); err != nil {
			logger.Warn("node budget action pass failed", "error", err)
		}
	}
	workers.Go("node_reaper_maintenance", func(ctx context.Context) {
		runPeriodicWorker(ctx, interval, runOnce)
	})
}

func planeVerifierFromEnv(plane string, cfg controlPlaneFile, maxTokenTTL time.Duration, denylist *auth.RevocationDenylist) (*auth.Verifier, auth.Doer, error) {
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

func introspectorFromEnv(cfg controlPlaneFile, client auth.Doer, denylist *auth.RevocationDenylist) (*auth.Introspector, error) {
	url := os.Getenv("CHEF_AUTH_INTROSPECT_URL")
	if url == "" {
		return nil, nil
	}
	clientID, clientSecret, authMethod, err := readIntrospectAuthFromEnv()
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
		ClientID:               clientID,
		ClientSecret:           clientSecret,
		AuthMethod:             authMethod,
		Denylist:               denylist,
	})
}

type dpopReplayOptions struct {
	plane   string
	pin     redisstore.SlotClientProvider
	store   auth.DPoPReplayStore
	metrics *auth.DPoPReplayMetrics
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
		return auth.NewRedisDPoPReplayStore(auth.RedisDPoPReplayConfig{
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

func buildNodePlaneRuntime(configPath string, pin redisstore.SlotClientProvider, contract offlineContract, logger *slog.Logger, denylist *auth.RevocationDenylist, opts ...dpopReplayOptions) (nodePlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	if pin == nil {
		return nodePlaneRuntime{}, fmt.Errorf("node plane requires a Valkey durability pin")
	}
	authenticator, err := nodePlaneAuthenticator(cfg, contract, denylist, mergeDPoPReplayOptions(domain.Node, pin, opts...))
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := newConfiguredEntityStore(pin, clock, writePin, cfg)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	store, err := newConfiguredStore(pin, clock, cfg)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	tickets, err := wsticket.NewRedisStore(pin, cfg.NodeWSTicketTenant, clock)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, cfg.EventShardCount, writePin)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	credBroker, artifactPresigner, closer, err := buildNodeBrokerAndPresigner(cfg, contract, pin, writePin)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	svc, err := nodeapi.NewService(nodeapi.Config{
		AcceptLeaseTTL:          time.Duration(contract.AcceptTTLMS) * time.Millisecond,
		RunningLeaseTTL:         time.Duration(contract.RunningLeaseTTLMS) * time.Millisecond,
		IdempotencyTTL:          time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		IdempotencyTenant:       "node",
		TicketTTL:               time.Duration(cfg.NodeWSTicketTTLMS) * time.Millisecond,
		TicketTenant:            cfg.NodeWSTicketTenant,
		ChannelPollInterval:     time.Duration(contract.HeartbeatIntervalMS) * time.Millisecond,
		SettlementRetryInterval: time.Duration(contract.ReaperIntervalMS) * time.Millisecond,
		SettlementScanPageSize:  cfg.DefaultPageLimit,
		ChannelPageLimit:        cfg.DefaultPageLimit,
		ReaperBatchSize:         cfg.NodeReaperBatchSize,
		MaxBodyBytes:            cfg.WAF.MaxBodyBytes,
		MaxLogMessages:          cfg.Node.LogBatchMaxMessages,
		MaxLogMessageBytes:      cfg.Node.LogMessageMaxBytes,
		MaxStoredLogLines:       cfg.Node.LogMaxStoredLines,
		LogRetentionTTL:         time.Duration(cfg.Node.LogRetentionTTLMS) * time.Millisecond,
		EventShardCount:         cfg.EventShardCount,
		WritePin:                writePin,
		Logger:                  logger,
	}, nodeapi.Dependencies{
		Entities:    entities,
		Outbox:      outbox,
		Store:       store,
		Slots:       pin,
		Idempotency: idem,
		Tickets:     tickets,
		Presigner:   artifactPresigner,
		Credentials: credBroker,
		Clock:       clock,
		IDs:         ids,
	})
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nodePlaneRuntime{}, err
	}
	handler, err := wrapNodePlaneHandler(svc, authenticator, cfg)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nodePlaneRuntime{}, err
	}
	return nodePlaneRuntime{
		handler:         handler,
		service:         svc,
		closer:          closer,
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

func buildPlaneHandlers(planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, contracts ...offlineContract) (planeHandlers, error) {
	return buildPlaneHandlersWithBootstrap(context.Background(), planes, controlConfig, schemaDir, pin, logger, controlPlaneBootstrapOptions{}, contracts...)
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

func initValkeyRevocationMirror(
	ctx context.Context,
	controlConfig string,
	pin redisstore.SlotClientProvider,
	denylist *auth.RevocationDenylist,
	metrics *auth.RevocationMetrics,
	logger *slog.Logger,
) (*auth.ValkeyRevocationStore, *auth.RevocationSyncer, error) {
	if pin == nil {
		return nil, nil, nil
	}
	cfg, err := loadControlPlaneFile(controlConfig)
	if err != nil {
		return nil, nil, err
	}
	writePin := redisstore.Pin{
		Local:    cfg.WaitAOF.Local,
		Replicas: cfg.WaitAOF.Replicas,
		Timeout:  time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond,
	}
	store, err := auth.NewValkeyRevocationStore(auth.ValkeyRevocationConfig{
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
	dpopMetrics := auth.NewDPoPReplayMetrics(planes...)
	handlers := planeHandlers{
		denylist:          denylist,
		revocationMetrics: revocationMetrics,
		dpopMetrics:       dpopMetrics,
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
	var contract offlineContract
	if len(contracts) > 0 {
		contract = contracts[0]
	}
	revocationStore, revocationSyncer, err := initValkeyRevocationMirror(ctx, controlConfig, pin, denylist, revocationMetrics, logger)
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
	ok = true
	return handlers, nil
}

func attachPlaneHandler(ctx context.Context, handlers *planeHandlers, plane, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, contracts []offlineContract) error {
	dpopOpts := dpopReplayOptions{plane: plane, pin: pin, metrics: handlers.dpopMetrics}
	switch plane {
	case domain.Control:
		runtime, err := buildControlPlaneRuntime(ctx, controlConfig, schemaDir, pin, bootstrapWrite, handlers.denylist, dpopOpts)
		if err != nil {
			return err
		}
		applyControlPlaneRuntime(handlers, runtime)
	case domain.Node:
		if len(contracts) == 0 {
			return fmt.Errorf("node plane requires the offline contract")
		}
		runtime, err := buildNodePlaneRuntime(controlConfig, pin, contracts[0], logger, handlers.denylist, dpopOpts)
		if err != nil {
			return err
		}
		applyNodePlaneRuntime(handlers, runtime)
	case domain.Telemetry:
		runtime, err := buildTelemetryPlaneRuntimeWithService(controlConfig, pin, handlers.denylist, dpopOpts)
		if err != nil {
			return err
		}
		handlers.telemetry = runtime.handler
		handlers.telemetryService = runtime.service
		if runtime.closer != nil {
			handlers.closers = append(handlers.closers, runtime.closer)
		}
	}
	return nil
}
