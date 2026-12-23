package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func buildTelemetryPlaneRuntime(configPath string, pin redisstore.SlotClientProvider) (http.Handler, io.Closer, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nil, nil, err
	}
	if pin == nil {
		return nil, nil, fmt.Errorf("telemetry plane requires a Valkey durability pin")
	}
	authenticator, err := controlAuthenticator(cfg)
	if err != nil {
		return nil, nil, err
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return nil, nil, err
	}
	logs, ledger, err := telemetryapi.NewRedisReadModel(pin)
	if err != nil {
		return nil, nil, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return nil, nil, err
	}
	ticketTTL := time.Duration(cfg.TelemetryWSTicketTTLMS) * time.Millisecond
	tickets, err := telemetryapi.NewRedisTicketStore(pin, cfg.TelemetryWSTicketTenant, clock)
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
	resolver, err := webhook.NewEntitySecretResolver(entities, authResolver, cfg.WebhookSecretBinding)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	dispatcher, err := webhook.NewSubscriptionDispatcher(version, resolver, pin, writePin, time.Duration(cfg.WebhookDeliveryTimeoutMS)*time.Millisecond)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	artifactPresigner, err := buildTelemetryArtifactPresigner(cfg)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	svc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:              cfg.DefaultPageLimit,
		TicketTTL:              ticketTTL,
		TicketTenant:           cfg.TelemetryWSTicketTenant,
		StreamPollInterval:     time.Duration(cfg.TelemetryStreamPollMS) * time.Millisecond,
		MutationIdempotencyTTL: time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		MaxBodyBytes:           cfg.WAF.MaxBodyBytes,
	}, telemetryapi.Dependencies{
		Entities:          entities,
		Logs:              logs,
		Ledger:            ledger,
		Tickets:           tickets,
		Idempotency:       idem,
		Replayer:          dispatcher,
		ArtifactPresigner: artifactPresigner,
		Clock:             clock,
	})
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	handler, err := telemetryapi.NewHandler(svc, authenticator, telemetry.Config{}, cfg.Scopes)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	handler, err = controlhttp.NewWAFMiddleware(planeWAFConfig(cfg), handler)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	return handler, authResolver, nil
}

func runTelemetryDeadLetterIndexMigration(ctx context.Context, planes []string, cfg controlPlaneFile, pin redisstore.SlotClientProvider, logger *slog.Logger) error {
	if !slices.Contains(planes, domain.Telemetry) || slices.Contains(planes, domain.Control) {
		return nil
	}
	report, err := migrateDeadLetterIndexesWithConfig(ctx, cfg, pin)
	if err != nil {
		return err
	}
	logger.LogAttrs(ctx, slog.LevelInfo, "dead-letter index migration complete",
		slog.Bool("already_completed", report.AlreadyCompleted),
		slog.Int("scanned_destinations", report.ScannedDestinations),
		slog.Int("backfilled_queues", report.BackfilledQueues),
		slog.Int("scanned_entries", report.ScannedEntries),
		slog.Int("indexed_entries", report.IndexedEntries),
	)
	return nil
}

func migrateDeadLetterIndexesWithConfig(ctx context.Context, cfg controlPlaneFile, pin redisstore.SlotClientProvider) (webhook.DeadLetterIndexMigrationReport, error) {
	var report webhook.DeadLetterIndexMigrationReport
	if pin == nil {
		return report, fmt.Errorf("telemetry plane requires a Valkey durability pin")
	}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, systemClock{}, writePin)
	if err != nil {
		return report, err
	}
	return webhook.BackfillDeadLetterIndexes(ctx, entities, pin, cfg.WorkflowConcurrencyMigrationScanBatchSize)
}

func wrapNodePlaneHandler(svc *nodeapi.Service, authenticator auth.Authenticator, cfg controlPlaneFile) (http.Handler, error) {
	handler, err := nodeapi.NewHandler(svc, authenticator)
	if err != nil {
		return nil, err
	}
	return controlhttp.NewWAFMiddleware(planeWAFConfig(cfg), handler)
}

func planeWAFConfig(cfg controlPlaneFile) controlhttp.WAFConfig {
	return controlhttp.WAFConfig{
		MaxBodyBytes:      cfg.WAF.MaxBodyBytes,
		RateLimitRequests: cfg.WAF.RateLimitRequests,
		RateLimitWindow:   time.Duration(cfg.WAF.RateLimitWindowMS) * time.Millisecond,
		MaxEntries:        cfg.WAF.MaxEntries,
	}
}
