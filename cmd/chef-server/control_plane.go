package main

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
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type systemClock struct{}

func (systemClock) Now() time.Time { return clock.NowUTC() }

type controlWeights struct {
	Fit      float64 `json:"fit"`
	Load     float64 `json:"load"`
	Pressure float64 `json:"pressure"`
	Latency  float64 `json:"latency"`
	Health   float64 `json:"health"`
	Cost     float64 `json:"cost"`
}

type controlPSILimits struct {
	CPUAvg10MicroPct    int64 `json:"cpu_avg10_micro_pct"`
	MemoryAvg10MicroPct int64 `json:"memory_avg10_micro_pct"`
	IOAvg10MicroPct     int64 `json:"io_avg10_micro_pct"`
	MaxAgeMs            int64 `json:"max_age_ms"`
}

const (
	defaultJobCancellationMaxAttempts = 3
	defaultScheduleTickMS             = 5000
	defaultScheduleTickBatch          = 50
	defaultScheduleLeaseWindowMS      = 15000
	defaultScheduleBackfillLimit      = 100
)

type controlPlaneWebhookConfig struct {
	WebhookDeliveryTimeoutMS     int64  `json:"webhook_delivery_timeout_ms"`
	WebhookMaxDeliveryAttempts   int    `json:"webhook_max_delivery_attempts"`
	WebhookRetryInitialBackoffMS int64  `json:"webhook_retry_initial_backoff_ms"`
	WebhookRetryMaxBackoffMS     int64  `json:"webhook_retry_max_backoff_ms"`
	WebhookRetryMaxRetryAfterMS  int64  `json:"webhook_retry_max_retry_after_ms"`
	WebhookSecretBinding         string `json:"webhook_secret_binding"`
}

type controlPlaneFile struct {
	SchemaVersion                             int    `json:"schema_version"`
	IdempotencyInflightTTLMS                  int64  `json:"idempotency_inflight_ttl_ms"`
	PullRequestCancellationBarrierTTLMS       int64  `json:"pull_request_cancellation_barrier_ttl_ms"`
	JobCancellationMaxAttempts                *int   `json:"job_cancellation_max_attempts"`
	IdempotencyDoneTTLMS                      int64  `json:"idempotency_done_ttl_ms"`
	MutationJournalTTLMS                      int64  `json:"mutation_journal_ttl_ms"`
	MutationJournalIntervalMS                 int64  `json:"mutation_journal_maintenance_interval_ms"`
	MutationJournalBatchSize                  int    `json:"mutation_journal_maintenance_batch_size"`
	ScheduleTickIntervalMS                    *int64 `json:"schedule_tick_interval_ms"`
	ScheduleTickBatchSize                     *int   `json:"schedule_tick_batch_size"`
	ScheduleLeaseTTLMS                        *int64 `json:"schedule_lease_ttl_ms"`
	ScheduleBackfillMaxFires                  *int   `json:"schedule_backfill_max_fires"`
	WorkflowConcurrencyMigrationScanBatchSize int    `json:"workflow_concurrency_migration_scan_batch_size"`
	WorkflowConcurrencyMigrationRetryMS       int64  `json:"workflow_concurrency_migration_retry_ms"`
	DefaultPageLimit                          int    `json:"default_page_limit"`
	BudgetLedgerMaxEntries                    int64  `json:"budget_ledger_max_entries"`
	BudgetLedgerMinRetentionMS                int64  `json:"budget_ledger_min_retention_ms"`
	TelemetryWSTicketTTLMS                    int64  `json:"telemetry_ws_ticket_ttl_ms"`
	TelemetryWSTicketTenant                   string `json:"telemetry_ws_ticket_tenant"`
	NodeWSTicketTTLMS                         int64  `json:"node_ws_ticket_ttl_ms"`
	NodeWSTicketTenant                        string `json:"node_ws_ticket_tenant"`
	NodeReaperBatchSize                       int    `json:"node_reaper_batch_size"`
	TelemetryStreamPollMS                     int64  `json:"telemetry_stream_poll_ms"`
	TelemetryMaxFilteredEventScanBatches      int    `json:"telemetry_max_filtered_event_scan_batches"`
	TelemetryRingCapacity                     int    `json:"telemetry_ring_capacity"`
	TelemetrySubscriberQueueSize              int    `json:"telemetry_subscriber_queue_size"`
	controlPlaneWebhookConfig
	SecretMaxBytes            int64             `json:"secret_max_bytes"`
	MaxPageLimit              int               `json:"max_page_limit"`
	EventShardCount           int               `json:"event_shard_count"`
	DefaultDispatchMode       string            `json:"default_dispatch_mode"`
	DefaultDedupePolicy       string            `json:"default_dedupe_policy"`
	ApprovalRequiredActions   []string          `json:"approval_required_actions"`
	ApprovalReviewerScopes    []string          `json:"approval_reviewer_scopes"`
	ApprovalDeployKeyPrefixes []string          `json:"approval_deploy_key_prefixes"`
	ApprovalConsumeMaxRetries int               `json:"approval_consume_max_retries"`
	Scopes                    authz.ScopePolicy `json:"scopes"`
	WAF                       struct {
		MaxBodyBytes      int64 `json:"max_body_bytes"`
		RateLimitRequests int   `json:"rate_limit_requests"`
		RateLimitWindowMS int64 `json:"rate_limit_window_ms"`
		MaxEntries        int   `json:"max_entries"`
	} `json:"waf"`
	Node struct {
		LogBatchMaxMessages     int    `json:"log_batch_max_messages"`
		LogMessageMaxBytes      int64  `json:"log_message_max_bytes"`
		LogMaxStoredLines       int64  `json:"log_max_stored_lines"`
		LogRetentionTTLMS       int64  `json:"log_retention_ttl_ms"`
		CredentialSecretBinding string `json:"credential_secret_binding"`
		CredentialMintTimeoutMS int64  `json:"credential_mint_timeout_ms"`
		StoragePresignTTLSec    int64  `json:"storage_presign_ttl_sec"`
		StorageSTSTimeoutMS     int64  `json:"storage_sts_timeout_ms"`
		StorageTrustedPrefix    string `json:"storage_trusted_prefix"`
		StorageUntrustedPrefix  string `json:"storage_untrusted_prefix"`
	} `json:"node"`
	WaitAOF struct {
		Local     int   `json:"local"`
		Replicas  int   `json:"replicas"`
		TimeoutMS int64 `json:"timeout_ms"`
	} `json:"waitaof"`
	Auth struct {
		Audience                   string   `json:"audience"`
		CompatibilityAudiences     []string `json:"compatibility_audiences"`
		JWTMaxTTLSec               int64    `json:"jwt_max_ttl_sec"`
		IntrospectionTimeoutMS     int64    `json:"introspection_timeout_ms"`
		IntrospectionMaxBodyBytes  int64    `json:"introspection_max_body_bytes"`
		JWKSTimeoutMS              int64    `json:"jwks_timeout_ms"`
		JWKSMaxDocumentBytes       int64    `json:"jwks_max_document_bytes"`
		JWKSMaxKeys                int      `json:"jwks_max_keys"`
		JWKSMinRefreshIntervalMS   int64    `json:"jwks_min_refresh_interval_ms"`
		DPoPClockSkewMS            int64    `json:"dpop_clock_skew_ms"`
		DPoPReplayTTLMS            int64    `json:"dpop_replay_ttl_ms"`
		DPoPReplayMaxEntries       int      `json:"dpop_replay_max_entries"`
		DPoPReplayTimeoutMS        int64    `json:"dpop_replay_timeout_ms"`
		DPoPPublicBaseURL          string   `json:"dpop_public_base_url,omitempty"`
		DPoPTrustProxyHeaders      bool     `json:"dpop_trust_proxy_headers,omitempty"`
		RevocationSyncIntervalMS   int64    `json:"revocation_sync_interval_ms"`
		RevocationStaleThresholdMS int64    `json:"revocation_stale_threshold_ms"`
		RevocationStoreTimeoutMS   int64    `json:"revocation_store_timeout_ms"`
	} `json:"auth"`
	ILB struct {
		EWMADecay               float64          `json:"ewma_decay"`
		PeakDecay               float64          `json:"peak_decay"`
		UCB1Mu                  float64          `json:"ucb1_mu"`
		DiscountGamma           float64          `json:"discount_gamma"`
		Weights                 controlWeights   `json:"weights"`
		PSILimits               controlPSILimits `json:"psi_limits"`
		MaxErrorStreak          int64            `json:"max_error_streak"`
		ErrorStreakCooldownMS   int64            `json:"error_streak_cooldown_ms"`
		LatencySaturationMS     int64            `json:"latency_saturation_ms"`
		CostSaturationUnits     float64          `json:"cost_saturation_units"`
		FitSaturation           float64          `json:"fit_saturation"`
		TierHysteresis          float64          `json:"tier_hysteresis"`
		TopKPerBudget           int              `json:"top_k_per_budget"`
		MaxBurstStartsPerMinute int64            `json:"max_burst_starts_per_minute"`
		SourceClassCaps         map[string]int64 `json:"source_class_caps"`
		MinEstimatedUnits       int64            `json:"min_estimated_units"`
	} `json:"ilb"`
	EventTriggerStream controlsvc.EventTriggerStreamFileConfig `json:"event_trigger_stream"`
	Retention          retention.PolicyConfig                  `json:"retention"`
}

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
		ScheduleBackfillMaxFires:          *cfg.ScheduleBackfillMaxFires,
	}, controlsvc.Dependencies{
		Entities: stores.entities, Aux: stores.entities, Leases: stores.leases, Outbox: stores.outbox,
		Idempotency: stores.idem, Validator: validator, Clock: clock, IDs: ids,
		WebhookProber: webhookProber, Attempts: stores.attempts, AttemptPin: writePin, Push: redisstore.NewPushFabric(pin),
	})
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
