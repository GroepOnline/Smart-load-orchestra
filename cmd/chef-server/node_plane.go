package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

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
