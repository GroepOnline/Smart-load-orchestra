package serverapp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type systemClock struct{}

func (systemClock) Now() time.Time { return clock.NowUTC() }

const (
	defaultJobCancellationMaxAttempts = 3
	defaultScheduleTickMS             = 5000
	defaultScheduleTickBatch          = 50
	defaultScheduleLeaseWindowMS      = 15000
	defaultScheduleBackfillLimit      = 100
)

func validateControlPlaneFile(cfg controlPlaneFile) error {
	if cfg.SchemaVersion != 1 {
		return fmt.Errorf("control plane config schema_version must be 1")
	}
	if err := validateControlPlaneCancellation(cfg); err != nil {
		return err
	}
	if err := validateControlPlaneMaintenance(cfg); err != nil {
		return err
	}
	if err := validateControlPlaneSchedule(cfg); err != nil {
		return err
	}
	if err := cfg.Retention.Validate(); err != nil {
		return err
	}
	if err := cfg.EventTriggerStream.Validate(cfg.IdempotencyDoneTTLMS); err != nil {
		return err
	}
	if err := validateControlPlaneWebhookRetry(cfg); err != nil {
		return err
	}
	for _, action := range cfg.ApprovalRequiredActions {
		if !domain.ApprovalAction(action).Valid() {
			return fmt.Errorf("control plane config has invalid approval action %q", action)
		}
	}
	// Critical control-plane writes must keep WAITAOF DurabilityPin (AGENTS.md §4.1); fail closed if disabled.
	if cfg.WaitAOF.Local != 1 || cfg.WaitAOF.Replicas < 0 || cfg.WaitAOF.TimeoutMS <= 0 {
		return fmt.Errorf("control plane config waitaof requires local=1, replicas >= 0 and timeout_ms > 0")
	}
	if err := controlILBPolicy(cfg).Validate(); err != nil {
		return fmt.Errorf("control plane config ilb: %w", err)
	}
	if err := mcpadapter.ValidateCORSConfig(cfg.MCP.CORS); err != nil {
		return fmt.Errorf("control plane config mcp.cors: %w", err)
	}
	return validateControlPlaneSecretsAndLedger(cfg)
}

func validateControlPlaneMaintenance(cfg controlPlaneFile) error {
	if cfg.MutationJournalIntervalMS < 1 || cfg.MutationJournalBatchSize < 1 {
		return fmt.Errorf("control plane config mutation journal maintenance interval and batch size must be positive")
	}
	if cfg.WorkflowConcurrencyMigrationScanBatchSize < 1 || cfg.WorkflowConcurrencyMigrationRetryMS < 1 {
		return fmt.Errorf("control plane config workflow concurrency migration scan batch size and retry must be positive")
	}
	if cfg.NodeReaperBatchSize < 1 || cfg.WAF.MaxEntries < 1 {
		return fmt.Errorf("control plane config node reaper batch size and waf max entries must be positive")
	}
	return nil
}

func validateControlPlaneSchedule(cfg controlPlaneFile) error {
	if (cfg.ScheduleTickIntervalMS != nil && *cfg.ScheduleTickIntervalMS < 1) ||
		(cfg.ScheduleTickBatchSize != nil && *cfg.ScheduleTickBatchSize < 1) ||
		(cfg.ScheduleLeaseTTLMS != nil && *cfg.ScheduleLeaseTTLMS < 1) ||
		(cfg.ScheduleBackfillMaxFires != nil && *cfg.ScheduleBackfillMaxFires < 1) {
		return fmt.Errorf("control plane config schedule tick, batch, lease, and backfill limits must be positive")
	}
	tickMS := int64(defaultScheduleTickMS)
	if cfg.ScheduleTickIntervalMS != nil {
		tickMS = *cfg.ScheduleTickIntervalMS
	}
	leaseTTLMS := int64(defaultScheduleLeaseWindowMS)
	if cfg.ScheduleLeaseTTLMS != nil {
		leaseTTLMS = *cfg.ScheduleLeaseTTLMS
	}
	if leaseTTLMS < tickMS {
		return fmt.Errorf("control plane config schedule_lease_ttl_ms (%d) must be >= schedule_tick_interval_ms (%d)", leaseTTLMS, tickMS)
	}
	return nil
}

func loadControlPlaneFile(path string) (controlPlaneFile, error) {
	var cfg controlPlaneFile
	raw, err := os.ReadFile(path) //nolint:gosec // CLI/server reads operator-specified file path
	if err != nil {
		return cfg, fmt.Errorf("read control plane config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse control plane config %s: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return cfg, fmt.Errorf("parse control plane config %s: trailing JSON data", path)
	}
	if err := validateControlPlaneFile(cfg); err != nil {
		return cfg, err
	}
	if cfg.JobCancellationMaxAttempts == nil {
		cfg.JobCancellationMaxAttempts = new(defaultJobCancellationMaxAttempts)
	}
	if cfg.ScheduleTickIntervalMS == nil {
		cfg.ScheduleTickIntervalMS = new(int64(defaultScheduleTickMS))
	}
	if cfg.ScheduleTickBatchSize == nil {
		cfg.ScheduleTickBatchSize = new(defaultScheduleTickBatch)
	}
	if cfg.ScheduleLeaseTTLMS == nil {
		cfg.ScheduleLeaseTTLMS = new(int64(defaultScheduleLeaseWindowMS))
	}
	if cfg.ScheduleBackfillMaxFires == nil {
		cfg.ScheduleBackfillMaxFires = new(defaultScheduleBackfillLimit)
	}
	return cfg, nil
}

type controlPlaneBootstrapOptions struct {
	write    bool
	dir      string
	contract offlineContract
}

type controlPlaneRuntime struct {
	handler              http.Handler
	scopedHandler        http.Handler
	mcpAuthenticator     auth.Authenticator
	mcpCORS              mcpadapter.CORSConfig
	scopes               authz.ScopePolicy
	audience             string
	service              *controlsvc.Service
	eventTriggerConsumer *controlsvc.EventTriggerStreamConsumer
	bootstrapCheck       observability.CheckFunc
	closer               io.Closer
	maintenanceInterval  time.Duration
	maintenanceBatch     int
	scheduleTickInterval time.Duration
	scheduleTickBatch    int
	scheduleLeaseWindow  time.Duration
	maxPageLimit         int
}

type nodePlaneRuntime struct {
	handler         http.Handler
	service         *nodeapi.Service
	closer          io.Closer
	reaperInterval  time.Duration
	reaperBatchSize int
}

func runInitialBootstrapConfig(ctx context.Context, entities bootstrapvalkey.InitialConfigStore, validator *bootstrap.Validator, options controlPlaneBootstrapOptions, scanLimit int, probeTimeout time.Duration, logger *slog.Logger) error {
	if !options.write && logger != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, probeTimeout)
		defer cancel()
	}
	return writeInitialBootstrapConfig(ctx, entities, validator, options, scanLimit, logger)
}

func writeInitialBootstrapConfig(ctx context.Context, entities bootstrapvalkey.InitialConfigStore, validator *bootstrap.Validator, options controlPlaneBootstrapOptions, scanLimit int, logger *slog.Logger) error {
	if options.dir == "" {
		options.dir = "configs/bootstrap"
	}
	if !options.write {
		if logger == nil {
			return nil
		}
		if err := bootstrapvalkey.CheckInitialConfigSeeded(ctx, entities); errors.Is(err, bootstrapvalkey.ErrControlBootstrapUnseeded) {
			logger.LogAttrs(ctx, slog.LevelWarn,
				"control plane bootstrap config is not seeded in Valkey; run chef-server with --bootstrap-write or CHEF_BOOTSTRAP_WRITE=true to initialize",
				slog.String("bootstrap_config_dir", options.dir),
			)
		}
		return nil
	}
	records, err := bootstrap.LoadEffectiveBootstrapRecords(validator, options.dir, options.contract.policyOverrides())
	if err != nil {
		return fmt.Errorf("bootstrap first boot: %w", err)
	}
	if err := bootstrapvalkey.WriteInitialConfig(ctx, entities, records, scanLimit); err != nil {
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
	if err := entities.BackfillControlPlaneSecondaryIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	return report, nil
}

type controlPlaneStores struct {
	entities *redisstore.EntityStore
	leases   *redisstore.ExclusiveLeaseStore
	outbox   *redisstore.OutboxStore
	idem     *redisstore.IdempotencyStore
	attempts *redisstore.Store
}

func buildControlPlaneStores(pin redisstore.SlotClientProvider, clock systemClock, writePin redisstore.Pin, cfg controlPlaneFile) (controlPlaneStores, error) {
	entities, err := newConfiguredEntityStore(pin, clock, writePin, cfg)
	if err != nil {
		return controlPlaneStores{}, err
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		return controlPlaneStores{}, err
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, cfg.EventShardCount, writePin)
	if err != nil {
		return controlPlaneStores{}, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return controlPlaneStores{}, err
	}
	attempts, err := newConfiguredStore(pin, clock, cfg)
	if err != nil {
		return controlPlaneStores{}, err
	}
	return controlPlaneStores{entities: entities, leases: leases, outbox: outbox, idem: idem, attempts: attempts}, nil
}

func buildControlPlaneRuntime(ctx context.Context, configPath, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, denylist *auth.RevocationDenylist, replayOpts ...dpopReplayOptions) (*controlPlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nil, err
	}
	if pin == nil {
		return nil, fmt.Errorf("control plane requires a Valkey durability pin")
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	stores, err := buildControlPlaneStores(pin, clock, writePin, cfg)
	if err != nil {
		return nil, err
	}
	validator, err := bootstrap.CompileSchemas(schemaDir)
	if err != nil {
		return nil, err
	}
	if err := runInitialBootstrapConfig(ctx, stores.entities, validator, bootstrapWrite, cfg.MaxPageLimit, writePin.Timeout, logger); err != nil {
		return nil, err
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		return nil, err
	}
	dpopMerged := mergeDPoPReplayOptions(domain.Control, pin, replayOpts...)
	authenticator, err := controlAuthenticator(cfg, denylist, dpopMerged)
	if err != nil {
		return nil, err
	}
	mcpAuth, err := controlMCPAuthenticator(cfg, denylist, dpopMerged)
	if err != nil {
		return nil, err
	}
	webhookProber, proberCloser, err := buildControlWebhookProber(cfg, stores.entities, pin, writePin)
	if err != nil {
		return nil, err
	}
	svc, err := buildControlPlaneService(cfg, stores, validator, clock, ids, webhookProber, writePin, pin)
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	handlerCfg := controlhttp.HandlerConfig{
		Service: svc, Authenticator: authenticator, DefaultPageLimit: cfg.DefaultPageLimit,
		Scopes: cfg.Scopes, WAF: planeWAFConfig(cfg),
	}
	handler, err := controlhttp.NewHandler(handlerCfg)
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	scopedHandler, err := controlhttp.NewScopedHandler(handlerCfg)
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	eventTriggerConsumer, err := cfg.EventTriggerStream.BuildConsumer(cfg.EventShardCount, workerlease.NewHolderID("chef-server"), time.Duration(cfg.IdempotencyDoneTTLMS)*time.Millisecond, controlsvc.EventTriggerStreamDeps{
		Slots: pin, Outbox: stores.outbox, Evaluator: svc, Clock: clock, Logger: logger,
	})
	if err != nil {
		closeQuietly(proberCloser)
		return nil, err
	}
	return &controlPlaneRuntime{
		handler:              handler,
		scopedHandler:        scopedHandler,
		mcpAuthenticator:     mcpAuth,
		mcpCORS:              cfg.MCP.CORS,
		scopes:               cfg.Scopes,
		audience:             cfg.Auth.Audience,
		service:              svc,
		eventTriggerConsumer: eventTriggerConsumer,
		bootstrapCheck:       func(ctx context.Context) error { return bootstrapvalkey.CheckInitialConfigSeeded(ctx, stores.entities) },
		closer:               proberCloser,
		maintenanceInterval:  time.Duration(cfg.MutationJournalIntervalMS) * time.Millisecond,
		maintenanceBatch:     cfg.MutationJournalBatchSize,
		scheduleTickInterval: time.Duration(*cfg.ScheduleTickIntervalMS) * time.Millisecond,
		scheduleTickBatch:    *cfg.ScheduleTickBatchSize,
		scheduleLeaseWindow:  time.Duration(*cfg.ScheduleLeaseTTLMS) * time.Millisecond,
		maxPageLimit:         cfg.MaxPageLimit,
	}, nil
}
