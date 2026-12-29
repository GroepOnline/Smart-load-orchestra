package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type telemetryPlaneRuntime struct {
	handler http.Handler
	service *telemetryapi.Service
	closer  io.Closer
}

func buildTelemetryPlaneRuntime(configPath string, pin redisstore.SlotClientProvider, denylist *auth.RevocationDenylist, replayOpts ...dpopReplayOptions) (http.Handler, io.Closer, error) {
	rt, err := buildTelemetryPlaneRuntimeWithService(configPath, pin, denylist, replayOpts...)
	if err != nil {
		return nil, nil, err
	}
	return rt.handler, rt.closer, nil
}

func buildTelemetryPlaneRuntimeWithService(configPath string, pin redisstore.SlotClientProvider, denylist *auth.RevocationDenylist, replayOpts ...dpopReplayOptions) (telemetryPlaneRuntime, error) {
	return buildTelemetryPlaneRuntimeWithControl(configPath, pin, denylist, nil, replayOpts...)
}

func buildTelemetryPlaneRuntimeWithControl(configPath string, pin redisstore.SlotClientProvider, denylist *auth.RevocationDenylist, controlSvc *controlsvc.Service, replayOpts ...dpopReplayOptions) (telemetryPlaneRuntime, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	if pin == nil {
		return telemetryPlaneRuntime{}, fmt.Errorf("telemetry plane requires a Valkey durability pin")
	}
	authenticator, err := controlAuthenticator(cfg, denylist, mergeDPoPReplayOptions(domain.Telemetry, pin, replayOpts...))
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	clock := systemClock{}
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	logs, ledger, err := telemetryapi.NewRedisReadModel(pin)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	ticketTTL := time.Duration(cfg.TelemetryWSTicketTTLMS) * time.Millisecond
	tickets, err := telemetryapi.NewRedisTicketStore(pin, cfg.TelemetryWSTicketTenant, clock)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	dispatcher, authResolver, err := buildTelemetryWebhookDispatcher(entities, pin, writePin, cfg)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	artifactPresigner, err := buildTelemetryArtifactPresigner(cfg)
	if err != nil {
		_ = authResolver.Close()
		return telemetryPlaneRuntime{}, err
	}
	svc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:                   cfg.DefaultPageLimit,
		MaxPageLimit:                cfg.MaxPageLimit,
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
		return telemetryPlaneRuntime{}, err
	}
	var triggerEval webhook.EventTriggerEvaluator
	if controlSvc != nil {
		triggerEval = controlEventTriggerAdapter{svc: controlSvc}
	}
	handler, closer, err := wrapTelemetryPlaneHandler(svc, authenticator, cfg, entities, dispatcher, authResolver, triggerEval)
	if err != nil {
		return telemetryPlaneRuntime{}, err
	}
	return telemetryPlaneRuntime{
		handler: handler,
		service: svc,
		closer:  closer,
	}, nil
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

func buildTelemetryWebhookDispatcher(
	entities *redisstore.EntityStore,
	pin redisstore.SlotClientProvider,
	writePin redisstore.Pin,
	cfg controlPlaneFile,
) (*webhook.SubscriptionDispatcher, *auth.Resolver, error) {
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
	destLookup, err := webhook.NewEntityDestinationLookup(entities)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	dispatcher, err := webhook.NewSubscriptionDispatcher(
		version,
		resolver,
		pin,
		writePin,
		time.Duration(cfg.WebhookDeliveryTimeoutMS)*time.Millisecond,
		webhook.WithDestinationLookup(destLookup),
	)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	return dispatcher, authResolver, nil
}

type controlEventTriggerAdapter struct {
	svc *controlsvc.Service
}

func (a controlEventTriggerAdapter) EvaluateWebhookEvent(ctx context.Context, eventID, canonicalType string, ev webhook.IngestEvent, tenantID string) (int, error) {
	var extra []string
	if ev.Type != "" && ev.Type != canonicalType {
		extra = []string{ev.Type}
	}
	res, err := a.svc.EvaluateEventTriggers(ctx, controlsvc.TriggerEventInput{
		EventID:         eventID,
		Source:          domain.EventTriggerSourceWebhook,
		TenantID:        tenantID,
		EventType:       canonicalType,
		AdditionalTypes: extra,
		RawSource:       ev.Source,
		Subject:         ev.Subject,
		Label:           ev.Label,
		Labels:          extractWebhookDetailLabels(ev.Detail),
	})
	if err != nil {
		return 0, err
	}
	return len(res.AdmittedJobIDs), nil
}

func extractWebhookDetailLabels(detail map[string]any) map[string]string {
	if len(detail) == 0 {
		return nil
	}
	out := make(map[string]string, len(detail))
	for k, v := range detail {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	if nested, ok := detail["labels"].(map[string]any); ok {
		for k, v := range nested {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func wrapTelemetryPlaneHandler(svc *telemetryapi.Service, authenticator auth.Authenticator, cfg controlPlaneFile, entities *redisstore.EntityStore, dispatcher *webhook.SubscriptionDispatcher, authResolver io.Closer, triggerEval webhook.EventTriggerEvaluator) (http.Handler, io.Closer, error) {
	var handlerOpts []telemetryapi.HandlerOption
	ingestHandler, err := buildSpoorEventIngest(cfg, entities, dispatcher, triggerEval)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	if ingestHandler != nil {
		handlerOpts = append(handlerOpts, telemetryapi.WithEventIngest(ingestHandler))
	}
	baseHandler, err := telemetryapi.NewHandler(svc, authenticator, telemetry.Config{
		RingCapacity:        cfg.TelemetryRingCapacity,
		SubscriberQueueSize: cfg.TelemetrySubscriberQueueSize,
	}, cfg.Scopes, handlerOpts...)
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

func buildSpoorEventIngest(cfg controlPlaneFile, entities *redisstore.EntityStore, dispatcher *webhook.SubscriptionDispatcher, triggerEval webhook.EventTriggerEvaluator) (http.Handler, error) {
	secrets, err := readIngestSecretsFromEnv()
	if err != nil || len(secrets) == 0 {
		return nil, err
	}
	verifier, err := webhook.NewSigner(secrets)
	if err != nil {
		return nil, fmt.Errorf("telemetry plane: invalid ingest signing secret: %w", err)
	}
	subs, err := webhook.NewEntitySubscriptionSource(entities, cfg.MaxPageLimit)
	if err != nil {
		return nil, err
	}
	ingestTenantID := strings.TrimSpace(os.Getenv("CHEF_SPOOR_INGEST_TENANT_ID"))
	var boundTriggerEval webhook.EventTriggerEvaluator
	if ingestTenantID != "" {
		boundTriggerEval = triggerEval
	}
	return webhook.NewIngestHandler(webhook.IngestConfig{
		Deliverer:               dispatcher,
		Subscriptions:           subs,
		TriggerEvaluator:        boundTriggerEval,
		DefaultTenantID:         ingestTenantID,
		Verifier:                verifier,
		MaxBodyBytes:            cfg.WAF.MaxBodyBytes,
		MaxDeliveryAttempts:     cfg.jobCancellationMaxAttempts(),
		MaxConcurrentDeliveries: max(cfg.DefaultPageLimit, 1),
	})
}

func readIngestSecretsFromEnv() ([]string, error) {
	raw := strings.TrimRight(os.Getenv("CHEF_SPOOR_INGEST_SECRET"), " \t\r\n")
	if raw == "" {
		if file := strings.TrimSpace(os.Getenv("CHEF_SPOOR_INGEST_SECRET_FILE")); file != "" {
			content, err := readIngestSecretFile(file)
			if err != nil {
				return nil, fmt.Errorf("telemetry plane: read CHEF_SPOOR_INGEST_SECRET_FILE: %w", err)
			}
			if content == "" {
				return nil, fmt.Errorf("telemetry plane: CHEF_SPOOR_INGEST_SECRET_FILE is empty")
			}
			raw = content
		}
	}
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	secrets := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			secrets = append(secrets, trimmed)
		}
	}
	return secrets, nil
}

func readIngestSecretFile(path string) (string, error) {
	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(filepath.Dir(absPath))
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	data, err := root.ReadFile(filepath.Base(absPath))
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(data), " \t\r\n"), nil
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
	return validateControlPlaneDPoP(cfg)
}

func validateControlPlaneDPoP(cfg controlPlaneFile) error {
	if cfg.Auth.DPoPClockSkewMS < 1 {
		return fmt.Errorf("control plane config auth.dpop_clock_skew_ms must be positive")
	}
	if cfg.Auth.DPoPReplayTTLMS < 1 {
		return fmt.Errorf("control plane config auth.dpop_replay_ttl_ms must be positive")
	}
	if cfg.Auth.DPoPReplayMaxEntries < 1 {
		return fmt.Errorf("control plane config auth.dpop_replay_max_entries must be positive")
	}
	if cfg.Auth.DPoPReplayTimeoutMS < 1 {
		return fmt.Errorf("control plane config auth.dpop_replay_timeout_ms must be positive")
	}
	if baseURL := strings.TrimSpace(cfg.Auth.DPoPPublicBaseURL); baseURL != "" {
		if _, err := auth.NormalizeDPoPHTU(baseURL); err != nil {
			return fmt.Errorf("control plane config auth.dpop_public_base_url: %w", err)
		}
	}
	return validateControlPlaneRevocation(cfg)
}

func validateControlPlaneRevocation(cfg controlPlaneFile) error {
	if cfg.Auth.RevocationSyncIntervalMS < 1 || cfg.Auth.RevocationSyncIntervalMS > 5000 {
		return fmt.Errorf("control plane config auth.revocation_sync_interval_ms must be between 1 and 5000")
	}
	if cfg.Auth.RevocationStaleThresholdMS < cfg.Auth.RevocationSyncIntervalMS {
		return fmt.Errorf("control plane config auth.revocation_stale_threshold_ms must be >= auth.revocation_sync_interval_ms")
	}
	if cfg.Auth.RevocationStoreTimeoutMS < 1 {
		return fmt.Errorf("control plane config auth.revocation_store_timeout_ms must be positive")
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
