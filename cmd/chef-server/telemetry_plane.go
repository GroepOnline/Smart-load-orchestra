package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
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
		PageLimit:                   cfg.DefaultPageLimit,
		MaxPageLimit:                max(cfg.MaxPageLimit, telemetryapi.DefaultMaxEventPageLimit),
		MaxFilteredEventScanBatches: cfg.TelemetryMaxFilteredEventScanBatches,
		TicketTTL:                   ticketTTL,
		TicketTenant:                cfg.TelemetryWSTicketTenant,
		StreamPollInterval:          time.Duration(cfg.TelemetryStreamPollMS) * time.Millisecond,
		MutationIdempotencyTTL:      time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		MaxBodyBytes:                cfg.WAF.MaxBodyBytes,
		LedgerMaxEntries:            cfg.BudgetLedgerMaxEntries,
		LedgerMinRetention:          time.Duration(cfg.BudgetLedgerMinRetentionMS) * time.Millisecond,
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
	return wrapTelemetryPlaneHandler(svc, authenticator, cfg, authResolver)
}

func wrapTelemetryPlaneHandler(svc *telemetryapi.Service, authenticator auth.Authenticator, cfg controlPlaneFile, authResolver io.Closer) (http.Handler, io.Closer, error) {
	baseHandler, err := telemetryapi.NewHandler(svc, authenticator, telemetry.Config{
		RingCapacity:        cfg.TelemetryRingCapacity,
		SubscriberQueueSize: cfg.TelemetrySubscriberQueueSize,
	}, cfg.Scopes)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	hubCloser, _ := baseHandler.(io.Closer)
	handler, err := controlhttp.NewWAFMiddleware(planeWAFConfig(cfg), baseHandler)
	if err != nil {
		_ = multiCloser{hubCloser, authResolver}.Close()
		return nil, nil, err
	}
	return handler, multiCloser{hubCloser, authResolver}, nil
}

type multiCloser []io.Closer

func (m multiCloser) Close() error {
	var errs []error
	for _, c := range m {
		if c != nil {
			errs = append(errs, c.Close())
		}
	}
	return errors.Join(errs...)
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

func validateControlPlaneSecretsAndLedger(cfg controlPlaneFile) error {
	if err := validateControlPlaneLedger(cfg); err != nil {
		return err
	}
	if cfg.TelemetryMaxFilteredEventScanBatches < 1 {
		return fmt.Errorf("control plane config telemetry_max_filtered_event_scan_batches must be positive")
	}
	if cfg.TelemetryRingCapacity < 1 {
		return fmt.Errorf("control plane config telemetry_ring_capacity must be positive")
	}
	if cfg.TelemetrySubscriberQueueSize < 1 {
		return fmt.Errorf("control plane config telemetry_subscriber_queue_size must be positive")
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

func validateControlPlaneLedger(cfg controlPlaneFile) error {
	if cfg.BudgetLedgerMaxEntries < 1 {
		return fmt.Errorf("control plane config budget_ledger_max_entries must be positive")
	}
	if cfg.BudgetLedgerMinRetentionMS < 1 {
		return fmt.Errorf("control plane config budget_ledger_min_retention_ms must be positive")
	}
	return nil
}

func budgetLedgerRetention(cfg controlPlaneFile) redisstore.LedgerRetentionConfig {
	return redisstore.LedgerRetentionConfig{
		MaxEntries:   cfg.BudgetLedgerMaxEntries,
		MinRetention: time.Duration(cfg.BudgetLedgerMinRetentionMS) * time.Millisecond,
	}
}

func newConfiguredEntityStore(pin redisstore.SlotClientProvider, clock systemClock, writePin redisstore.Pin, cfg controlPlaneFile) (*redisstore.EntityStore, error) {
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return nil, err
	}
	if err := entities.SetLedgerRetention(budgetLedgerRetention(cfg)); err != nil {
		return nil, err
	}
	return entities, nil
}

func newConfiguredStore(pin redisstore.DurabilityPin, clock systemClock, cfg controlPlaneFile) (*redisstore.Store, error) {
	store, err := redisstore.NewStore(pin, clock)
	if err != nil {
		return nil, err
	}
	if err := store.SetLedgerRetention(budgetLedgerRetention(cfg)); err != nil {
		return nil, err
	}
	return store, nil
}
