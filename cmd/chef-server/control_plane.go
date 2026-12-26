package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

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

func startMutationJournalMaintenance(ctx context.Context, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil {
		return
	}
	interval := handlers.controlMaintenanceInterval
	batch := handlers.controlMaintenanceBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("mutation journal maintenance disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func() {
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
	go func() {
		runOnce()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()
}

func startNodeReaperMaintenance(ctx context.Context, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.nodeService
	if svc == nil {
		return
	}
	interval := handlers.nodeReaperInterval
	batch := handlers.nodeReaperBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("node reaper disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func() {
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
	go func() {
		runOnce()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()
}

func controlILBPolicy(cfg controlPlaneFile) ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay: cfg.ILB.EWMADecay, PeakDecay: cfg.ILB.PeakDecay, UCB1Mu: cfg.ILB.UCB1Mu,
		DiscountGamma: cfg.ILB.DiscountGamma,
		Weights: ilb.Weights{
			Fit: cfg.ILB.Weights.Fit, Load: cfg.ILB.Weights.Load, Pressure: cfg.ILB.Weights.Pressure,
			Latency: cfg.ILB.Weights.Latency, Health: cfg.ILB.Weights.Health, Cost: cfg.ILB.Weights.Cost,
		},
		PSILimits: ilb.PSILimits{
			CPUAvg10: cfg.ILB.PSILimits.CPUAvg10MicroPct, MemoryAvg10: cfg.ILB.PSILimits.MemoryAvg10MicroPct,
			IOAvg10: cfg.ILB.PSILimits.IOAvg10MicroPct, MaxAgeMs: cfg.ILB.PSILimits.MaxAgeMs,
		},
		MaxErrorStreak: cfg.ILB.MaxErrorStreak, ErrorStreakCooldownMs: cfg.ILB.ErrorStreakCooldownMS,
		LatencySaturationMs: cfg.ILB.LatencySaturationMS, CostSaturationUnits: cfg.ILB.CostSaturationUnits,
		FitSaturation: cfg.ILB.FitSaturation, TierHysteresis: cfg.ILB.TierHysteresis,
		TopKPerBudget: cfg.ILB.TopKPerBudget, MaxBurstStartsPerMinute: cfg.ILB.MaxBurstStartsPerMinute,
		SourceClassCaps: cfg.ILB.SourceClassCaps, MinEstimatedUnits: cfg.ILB.MinEstimatedUnits,
	}
}
