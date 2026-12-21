package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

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

const defaultJobCancellationMaxAttempts = 3

type controlPlaneFile struct {
	SchemaVersion                             int                     `json:"schema_version"`
	IdempotencyInflightTTLMS                  int64                   `json:"idempotency_inflight_ttl_ms"`
	PullRequestCancellationBarrierTTLMS       int64                   `json:"pull_request_cancellation_barrier_ttl_ms"`
	JobCancellationMaxAttempts                *int                    `json:"job_cancellation_max_attempts"`
	IdempotencyDoneTTLMS                      int64                   `json:"idempotency_done_ttl_ms"`
	MutationJournalTTLMS                      int64                   `json:"mutation_journal_ttl_ms"`
	MutationJournalIntervalMS                 int64                   `json:"mutation_journal_maintenance_interval_ms"`
	MutationJournalBatchSize                  int                     `json:"mutation_journal_maintenance_batch_size"`
	WorkflowConcurrencyMigrationScanBatchSize int                     `json:"workflow_concurrency_migration_scan_batch_size"`
	WorkflowConcurrencyMigrationRetryMS       int64                   `json:"workflow_concurrency_migration_retry_ms"`
	DefaultPageLimit                          int                     `json:"default_page_limit"`
	TelemetryWSTicketTTLMS                    int64                   `json:"telemetry_ws_ticket_ttl_ms"`
	TelemetryWSTicketTenant                   string                  `json:"telemetry_ws_ticket_tenant"`
	NodeWSTicketTTLMS                         int64                   `json:"node_ws_ticket_ttl_ms"`
	NodeWSTicketTenant                        string                  `json:"node_ws_ticket_tenant"`
	NodeReaperBatchSize                       int                     `json:"node_reaper_batch_size"`
	TelemetryStreamPollMS                     int64                   `json:"telemetry_stream_poll_ms"`
	WebhookDeliveryTimeoutMS                  int64                   `json:"webhook_delivery_timeout_ms"`
	SecretMaxBytes                            int64                   `json:"secret_max_bytes"`
	WebhookSecretBinding                      string                  `json:"webhook_secret_binding"`
	MaxPageLimit                              int                     `json:"max_page_limit"`
	EventShardCount                           int                     `json:"event_shard_count"`
	DefaultDispatchMode                       string                  `json:"default_dispatch_mode"`
	DefaultDedupePolicy                       string                  `json:"default_dedupe_policy"`
	ApprovalRequiredActions                   []string                `json:"approval_required_actions"`
	ApprovalReviewerScopes                    []string                `json:"approval_reviewer_scopes"`
	ApprovalDeployKeyPrefixes                 []string                `json:"approval_deploy_key_prefixes"`
	ApprovalConsumeMaxRetries                 int                     `json:"approval_consume_max_retries"`
	Scopes                                    controlhttp.ScopePolicy `json:"scopes"`
	WAF                                       struct {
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
		Audience                  string   `json:"audience"`
		CompatibilityAudiences    []string `json:"compatibility_audiences"`
		JWTMaxTTLSec              int64    `json:"jwt_max_ttl_sec"`
		IntrospectionTimeoutMS    int64    `json:"introspection_timeout_ms"`
		IntrospectionMaxBodyBytes int64    `json:"introspection_max_body_bytes"`
		JWKSTimeoutMS             int64    `json:"jwks_timeout_ms"`
		JWKSMaxDocumentBytes      int64    `json:"jwks_max_document_bytes"`
		JWKSMaxKeys               int      `json:"jwks_max_keys"`
		JWKSMinRefreshIntervalMS  int64    `json:"jwks_min_refresh_interval_ms"`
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
}

func (cfg controlPlaneFile) jobCancellationMaxAttempts() int {
	if cfg.JobCancellationMaxAttempts == nil {
		return defaultJobCancellationMaxAttempts
	}
	return *cfg.JobCancellationMaxAttempts
}

func validateControlPlaneCancellation(cfg controlPlaneFile) error {
	if cfg.PullRequestCancellationBarrierTTLMS < 0 {
		return fmt.Errorf("control plane config pull request cancellation barrier ttl must be non-negative")
	}
	if cfg.JobCancellationMaxAttempts != nil && *cfg.JobCancellationMaxAttempts < 1 {
		return fmt.Errorf("control plane config job_cancellation_max_attempts must be positive")
	}
	return nil
}

func validateControlPlaneFile(cfg controlPlaneFile) error {
	if cfg.SchemaVersion != 1 {
		return fmt.Errorf("control plane config schema_version must be 1")
	}
	if err := validateControlPlaneCancellation(cfg); err != nil {
		return err
	}
	if cfg.MutationJournalIntervalMS < 1 || cfg.MutationJournalBatchSize < 1 {
		return fmt.Errorf("control plane config mutation journal maintenance interval and batch size must be positive")
	}
	if cfg.WorkflowConcurrencyMigrationScanBatchSize < 1 {
		return fmt.Errorf("control plane config workflow concurrency migration scan batch size must be positive")
	}
	if cfg.WorkflowConcurrencyMigrationRetryMS < 1 {
		return fmt.Errorf("control plane config workflow concurrency migration retry must be positive")
	}
	if cfg.NodeReaperBatchSize < 1 {
		return fmt.Errorf("control plane config node reaper batch size must be positive")
	}
	if cfg.WAF.MaxEntries < 1 {
		return fmt.Errorf("control plane config waf max entries must be positive")
	}
	for _, action := range cfg.ApprovalRequiredActions {
		if !domain.ApprovalAction(action).Valid() {
			return fmt.Errorf("control plane config has invalid approval action %q", action)
		}
	}
	// The control plane's critical writes (entities, leases, outbox,
	// idempotency) must keep their WAITAOF DurabilityPin (AGENTS.md §4.1): a
	// config that silently disables it fails closed here instead of degrading
	// to best-effort writes. redisstore.Pin caps numlocal at 1, so local must
	// be exactly 1; standalone runs legitimately have no replicas.
	if cfg.WaitAOF.Local != 1 || cfg.WaitAOF.Replicas < 0 || cfg.WaitAOF.TimeoutMS <= 0 {
		return fmt.Errorf("control plane config waitaof requires local=1, replicas >= 0 and timeout_ms > 0")
	}
	return validateControlPlaneSecrets(cfg)
}

func validateControlPlaneSecrets(cfg controlPlaneFile) error {
	if cfg.SecretMaxBytes < 1 {
		return fmt.Errorf("control plane config secret_max_bytes must be positive")
	}
	if cfg.WebhookSecretBinding == "" {
		return fmt.Errorf("control plane config webhook_secret_binding is required")
	}
	if strings.TrimSpace(cfg.Auth.Audience) == "" || strings.Contains(cfg.Auth.Audience, "*") {
		return fmt.Errorf("control plane config auth.audience must be a non-empty non-wildcard audience")
	}
	for _, compat := range cfg.Auth.CompatibilityAudiences {
		trimmed := strings.TrimSpace(compat)
		if trimmed == "" || strings.Contains(trimmed, "*") {
			return fmt.Errorf("control plane config auth.compatibility_audiences entries must be non-empty non-wildcard audiences")
		}
	}
	return nil
}

func loadControlPlaneFile(path string) (controlPlaneFile, error) {
	var cfg controlPlaneFile
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read control plane config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("parse control plane config %s: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return cfg, fmt.Errorf("parse control plane config %s: trailing JSON data", path)
	}
	if err := validateControlPlaneFile(cfg); err != nil {
		return cfg, err
	}
	if cfg.JobCancellationMaxAttempts == nil {
		attempts := defaultJobCancellationMaxAttempts
		cfg.JobCancellationMaxAttempts = &attempts
	}
	return cfg, nil
}

type controlPlaneBootstrapOptions struct {
	write    bool
	dir      string
	contract offlineContract
}

type controlPlaneRuntime struct {
	handler             http.Handler
	service             *controlsvc.Service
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
	if _, err := entities.BackfillJobSecondaryIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
		return report, err
	}
	if _, err := entities.BackfillRegistrationStatusIndexes(ctx, cfg.WorkflowConcurrencyMigrationScanBatchSize); err != nil {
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

func buildControlPlaneRuntime(ctx context.Context, configPath, schemaDir string, pin redisstore.SlotClientProvider, bootstrapWrite controlPlaneBootstrapOptions) (*controlPlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nil, err
	}
	if pin == nil {
		return nil, fmt.Errorf("control plane requires a Valkey durability pin")
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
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
	attemptStore, err := redisstore.NewStore(pin, clock)
	if err != nil {
		return nil, err
	}
	authenticator, err := controlAuthenticator(cfg)
	if err != nil {
		return nil, err
	}
	required := map[domain.ApprovalAction]bool{}
	for _, action := range cfg.ApprovalRequiredActions {
		required[domain.ApprovalAction(action)] = true
	}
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
		Attempts: attemptStore, AttemptPin: writePin,
	})
	if err != nil {
		return nil, err
	}
	handler, err := controlhttp.NewHandler(controlhttp.HandlerConfig{
		Service:          svc,
		Authenticator:    authenticator,
		DefaultPageLimit: cfg.DefaultPageLimit,
		Scopes:           cfg.Scopes,
		WAF:              planeWAFConfig(cfg),
	})
	if err != nil {
		return nil, err
	}
	return &controlPlaneRuntime{
		handler:             handler,
		service:             svc,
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

func controlAuthenticator(cfg controlPlaneFile) (auth.Authenticator, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, fmt.Errorf("CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL are required for the control plane")
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           client,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		Issuer:                 issuer,
		MaxTokenTTL:            time.Duration(cfg.Auth.JWTMaxTTLSec) * time.Second,
		MinRefreshInterval:     time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	var introspector *auth.Introspector
	if url := os.Getenv("CHEF_AUTH_INTROSPECT_URL"); url != "" {
		clientID, clientSecret, authMethod, err := readIntrospectAuthFromEnv()
		if err != nil {
			return nil, err
		}
		introspector, err = auth.NewIntrospector(auth.IntrospectorConfig{
			URL:                    url,
			Client:                 client,
			Timeout:                time.Duration(cfg.Auth.IntrospectionTimeoutMS) * time.Millisecond,
			MaxBodyBytes:           cfg.Auth.IntrospectionMaxBodyBytes,
			Audience:               cfg.Auth.Audience,
			CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
			ClientID:               clientID,
			ClientSecret:           clientSecret,
			AuthMethod:             authMethod,
		})
		if err != nil {
			return nil, err
		}
	}
	return auth.NewIntrospectingAuthenticator(introspector, verifier)
}

func readIntrospectAuthFromEnv() (clientID, clientSecret, authMethod string, err error) {
	clientID = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_ID"))
	authMethod = strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD"))
	if secret := strings.TrimRight(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET"), " \t\r\n"); secret != "" {
		clientSecret = secret
	} else if file := strings.TrimSpace(os.Getenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")); file != "" {
		raw, readErr := os.ReadFile(file)
		if readErr != nil {
			return "", "", "", fmt.Errorf("control plane: read CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE: %w", readErr)
		}
		secret := strings.TrimRight(string(raw), " \t\r\n")
		if secret == "" {
			return "", "", "", fmt.Errorf("control plane: CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE is empty")
		}
		clientSecret = secret
	}
	return clientID, clientSecret, authMethod, nil
}

func buildNodePlaneRuntime(configPath string, pin redisstore.SlotClientProvider, contract offlineContract, logger *slog.Logger) (nodePlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	if pin == nil {
		return nodePlaneRuntime{}, fmt.Errorf("node plane requires a Valkey durability pin")
	}
	authenticator, err := nodePlaneAuthenticator(cfg, contract)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return nodePlaneRuntime{}, err
	}
	store, err := redisstore.NewStore(pin, clock)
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

func wrapNodePlaneHandler(svc *nodeapi.Service, authenticator auth.Authenticator, cfg controlPlaneFile) (http.Handler, error) {
	handler, err := nodeapi.NewHandler(svc, authenticator)
	if err != nil {
		return nil, err
	}
	return controlhttp.NewWAFMiddleware(planeWAFConfig(cfg), handler)
}

func nodePlaneAuthenticator(cfg controlPlaneFile, contract offlineContract) (auth.Authenticator, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, fmt.Errorf("node plane requires CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	}
	httpClient, err := httpclient.New("server", version)
	if err != nil {
		return nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           httpClient,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:               cfg.Auth.Audience,
		CompatibilityAudiences: cfg.Auth.CompatibilityAudiences,
		Issuer:                 issuer,
		MaxTokenTTL:            time.Duration(contract.NodeJWTMaxTTLSec) * time.Second,
		MinRefreshInterval:     time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	return auth.NewNodeAuthenticator(verifier, nil)
}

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

func planeWAFConfig(cfg controlPlaneFile) controlhttp.WAFConfig {
	return controlhttp.WAFConfig{
		MaxBodyBytes:      cfg.WAF.MaxBodyBytes,
		RateLimitRequests: cfg.WAF.RateLimitRequests,
		RateLimitWindow:   time.Duration(cfg.WAF.RateLimitWindowMS) * time.Millisecond,
		MaxEntries:        cfg.WAF.MaxEntries,
	}
}

func defaultedControlPlaneConfigPath(controlConfig string) string {
	if controlConfig == "" {
		return "configs/control-plane.json"
	}
	return controlConfig
}

func buildPlaneHandlers(planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, contracts ...offlineContract) (planeHandlers, error) {
	return buildPlaneHandlersWithBootstrap(context.Background(), planes, controlConfig, schemaDir, pin, logger, controlPlaneBootstrapOptions{}, contracts...)
}

func buildPlaneHandlersWithBootstrap(ctx context.Context, planes []string, controlConfig, schemaDir string, pin redisstore.SlotClientProvider, logger *slog.Logger, bootstrapWrite controlPlaneBootstrapOptions, contracts ...offlineContract) (planeHandlers, error) {
	var handlers planeHandlers
	controlConfig = defaultedControlPlaneConfigPath(controlConfig)
	if schemaDir == "" {
		schemaDir = "schemas"
	}
	for _, plane := range planes {
		switch plane {
		case domain.Control:
			runtime, err := buildControlPlaneRuntime(ctx, controlConfig, schemaDir, pin, bootstrapWrite)
			if err != nil {
				return planeHandlers{}, err
			}
			handlers.control = runtime.handler
			handlers.controlService = runtime.service
			handlers.controlMaintenanceInterval = runtime.maintenanceInterval
			handlers.controlMaintenanceBatchSize = runtime.maintenanceBatch
		case domain.Node:
			if len(contracts) == 0 {
				return planeHandlers{}, fmt.Errorf("node plane requires the offline contract")
			}
			runtime, err := buildNodePlaneRuntime(controlConfig, pin, contracts[0], logger)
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
			handler, closer, err := buildTelemetryPlaneRuntime(controlConfig, pin)
			if err != nil {
				handlers.Close()
				return planeHandlers{}, err
			}
			handlers.telemetry = handler
			if closer != nil {
				handlers.closers = append(handlers.closers, closer)
			}
		}
	}
	return handlers, nil
}
