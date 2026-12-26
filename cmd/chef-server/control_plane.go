package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type controlPlaneBootstrapOptions struct {
	write    bool
	dir      string
	contract offlineContract
}

type controlPlaneRuntime struct {
	handler             http.Handler
	service             *controlsvc.Service
	closer              io.Closer
	maintenanceInterval time.Duration
	maintenanceBatch    int
}

type nodePlaneRuntime struct {
	handler         http.Handler
	service         *nodeapi.Service
	closer          io.Closer
	reaperInterval  time.Duration
	reaperBatchSize int
}

func writeInitialBootstrapConfig(ctx context.Context, entities *redisstore.EntityStore, validator *bootstrap.Validator, options controlPlaneBootstrapOptions, scanLimit int) error {
	if !options.write {
		return nil
	}
	if options.dir == "" {
		options.dir = "configs/bootstrap"
	}
	records, err := loadEffectiveBootstrapRecords(validator, options.dir, options.contract)
	if err != nil {
		return fmt.Errorf("bootstrap first boot: %w", err)
	}
	if err := bootstrap.WriteInitialConfig(ctx, entities, records, scanLimit); err != nil {
		return fmt.Errorf("bootstrap first boot: %w", err)
	}
	return nil
}

func migrateLegacyWorkflowConcurrencyWithConfig(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider) (redisstore.JobConcurrencyMigrationReport, error) {
	var report redisstore.JobConcurrencyMigrationReport
	if pin == nil {
		return report, fmt.Errorf("control plane requires a Valkey durability pin")
	}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, systemClock{}, writePin)
	if err != nil {
		return report, err
	}
	report, err = entities.MigrateLegacyJobConcurrency(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize)
	if err != nil {
		return report, err
	}
	if err := backfillControlPlaneSecondaryIndexes(ctx, entities, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	return report, nil
}

func migrateLegacyWorkflowConcurrency(ctx context.Context, configPath string, pin redisstore.SlotClientProvider) (redisstore.JobConcurrencyMigrationReport, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return redisstore.JobConcurrencyMigrationReport{}, err
	}
	return migrateLegacyWorkflowConcurrencyWithConfig(ctx, cfg, pin)
}

func buildControlPlaneRuntime(ctx context.Context, configPath, schemaDir string, pin redisstore.SlotClientProvider, bootstrapWrite controlPlaneBootstrapOptions, denylist *auth.RevocationDenylist) (*controlPlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nil, err
	}
	if pin == nil {
		return nil, fmt.Errorf("control plane requires a Valkey durability pin")
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := newConfiguredEntityStore(pin, clock, writePin, cfg)
	if err != nil {
		return nil, err
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		return nil, err
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, cfg.EventShardCount, writePin)
	if err != nil {
		return nil, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return nil, err
	}
	validator, err := bootstrap.CompileSchemas(schemaDir)
	if err != nil {
		return nil, err
	}
	if err := writeInitialBootstrapConfig(ctx, entities, validator, bootstrapWrite, cfg.MaxPageLimit); err != nil {
		return nil, err
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		return nil, err
	}
	attemptStore, err := newConfiguredStore(pin, clock, cfg)
	if err != nil {
		return nil, err
	}
	authenticator, err := controlAuthenticator(cfg, denylist)
	if err != nil {
		return nil, err
	}
	webhookProber, proberCloser, err := buildControlWebhookProber(cfg, entities, pin, writePin)
	if err != nil {
		return nil, err
	}
	required := buildControlPlaneApprovalRequired(cfg.ApprovalRequiredActions)
	svc, err := controlsvc.NewService(controlsvc.Config{
		Planes:                            []string{domain.Control},
		SchemaCount:                       len(domain.EntityKinds()),
		IdemInflightTTL:                   time.Duration(cfg.IdempotencyInflightTTLMS) * time.Millisecond,
		IdemDoneTTL:                       time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		MutationJournalTTL:                time.Duration(cfg.MutationJournalTTLMS) * time.Millisecond,
		DefaultPageLimit:                  cfg.DefaultPageLimit,
		MaxPageLimit:                      cfg.MaxPageLimit,
		EventShardCount:                   cfg.EventShardCount,
		DefaultDispatchMode:               domain.DispatchMode(cfg.DefaultDispatchMode),
		DefaultDedupePolicy:               domain.DedupePolicy(cfg.DefaultDedupePolicy),
		ApprovalPolicy:                    controlsvc.ApprovalPolicy{Required: required, ReviewerScopes: cfg.ApprovalReviewerScopes, DeployKeyPrefixes: cfg.ApprovalDeployKeyPrefixes, ConsumeMaxRetries: cfg.ApprovalConsumeMaxRetries},
		ILBPolicy:                         controlILBPolicy(cfg),
		PullRequestCancellationBarrierTTL: time.Duration(cfg.PullRequestCancellationBarrierTTLMS) * time.Millisecond,
		JobCancellationMaxAttempts:        cfg.jobCancellationMaxAttempts(),
	}, controlsvc.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: validator, Clock: clock, IDs: ids,
		WebhookProber: webhookProber, Attempts: attemptStore, AttemptPin: writePin,
	})
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	handler, err := controlhttp.NewHandler(controlhttp.HandlerConfig{
		Service: svc, Authenticator: authenticator, DefaultPageLimit: cfg.DefaultPageLimit,
		Scopes: cfg.Scopes, WAF: planeWAFConfig(cfg),
	})
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	return &controlPlaneRuntime{
		handler:             handler,
		service:             svc,
		closer:              proberCloser,
		maintenanceInterval: time.Duration(cfg.MutationJournalIntervalMS) * time.Millisecond,
		maintenanceBatch:    cfg.MutationJournalBatchSize,
	}, nil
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

func controlAuthenticator(cfg controlPlaneFile, denylist *auth.RevocationDenylist) (auth.Authenticator, error) {
	verifier, client, err := planeVerifierFromEnv("control", cfg, time.Duration(cfg.Auth.JWTMaxTTLSec)*time.Second, denylist)
	if err != nil {
		return nil, err
	}
	introspector, err := introspectorFromEnv(cfg, client, denylist)
	if err != nil {
		return nil, err
	}
	return auth.NewIntrospectingAuthenticator(introspector, verifier)
}

func buildNodePlaneRuntime(configPath string, pin redisstore.SlotClientProvider, contract offlineContract, logger *slog.Logger, denylist *auth.RevocationDenylist) (nodePlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	if pin == nil {
		return nodePlaneRuntime{}, fmt.Errorf("node plane requires a Valkey durability pin")
	}
	authenticator, err := nodePlaneAuthenticator(cfg, contract, denylist)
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

func nodePlaneAuthenticator(cfg controlPlaneFile, contract offlineContract, denylist *auth.RevocationDenylist) (auth.Authenticator, error) {
	verifier, _, err := planeVerifierFromEnv("node", cfg, time.Duration(contract.NodeJWTMaxTTLSec)*time.Second, denylist)
	if err != nil {
		return nil, err
	}
	return auth.NewNodeAuthenticator(verifier, nil)
}

func buildPlaneHandlers(planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, contracts ...offlineContract) (planeHandlers, error) {
	return buildPlaneHandlersWithBootstrap(context.Background(), planes, controlConfig, schemaDir, pin, logger, controlPlaneBootstrapOptions{}, contracts...)
}

func buildPlaneHandlersWithBootstrap(ctx context.Context, planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, contracts ...offlineContract) (planeHandlers, error) {
	denylist := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nil)
	handlers := planeHandlers{denylist: denylist}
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
	lifecycleHandler, err := buildLifecycleWebhookHandlerFromPath(controlConfig, contract, denylist, logger)
	if err != nil {
		return planeHandlers{}, err
	}
	handlers.lifecycleWebhook = lifecycleHandler
	for _, plane := range planes {
		switch plane {
		case domain.Control:
			runtime, err := buildControlPlaneRuntime(ctx, controlConfig, schemaDir, pin, bootstrapWrite, denylist)
			if err != nil {
				return planeHandlers{}, err
			}
			applyControlPlaneRuntime(&handlers, runtime)
		case domain.Node:
			if len(contracts) == 0 {
				return planeHandlers{}, fmt.Errorf("node plane requires the offline contract")
			}
			runtime, err := buildNodePlaneRuntime(controlConfig, pin, contracts[0], logger, denylist)
			if err != nil {
				return planeHandlers{}, err
			}
			handlers.node = runtime.handler
			handlers.nodeService = runtime.service
			handlers.nodeReaperInterval = runtime.reaperInterval
			handlers.nodeReaperBatchSize = runtime.reaperBatchSize
			if runtime.closer != nil {
				handlers.closers = append(handlers.closers, runtime.closer)
			}
		case domain.Telemetry:
			handler, closer, err := buildTelemetryPlaneRuntime(controlConfig, pin, denylist)
			if err != nil {
				return planeHandlers{}, err
			}
			handlers.telemetry = handler
			if closer != nil {
				handlers.closers = append(handlers.closers, closer)
			}
		}
	}
	ok = true
	return handlers, nil
}
