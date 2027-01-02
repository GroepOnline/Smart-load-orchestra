package serverapp

import (
	"context"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplayopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type dispatcherWebhookProber struct {
	dispatcher *webhook.SubscriptionDispatcher
}

func (p *dispatcherWebhookProber) ProbeWebhook(ctx context.Context, sub domain.WebhookDestination, deliveryID string, payload []byte) (controlsvc.WebhookProbeResult, error) {
	start := clock.Now()
	res := p.dispatcher.Probe(ctx, webhook.Delivery{
		ID:            deliveryID,
		Revision:      sub.Revision,
		Endpoint:      sub.Endpoint,
		EventType:     webhook.PingEventType,
		Payload:       payload,
		SecretRefs:    sub.SecretRefs,
		Auth:          sub.Auth,
		Headers:       sub.Headers,
		SecretHeaders: sub.SecretHeaders,
		Connector:     sub.Connector,
	})
	out := controlsvc.WebhookProbeResult{
		DeliveryID:      deliveryID,
		EventType:       webhook.PingEventType,
		OK:              res.OK,
		StatusCode:      res.StatusCode,
		LatencyMS:       max(time.Since(start).Milliseconds(), 0),
		Retryable:       res.Retryable,
		ResponseSnippet: res.ResponseSnippet,
	}
	if res.Err != nil {
		out.Error = strings.TrimSpace(res.Err.Error())
	}
	return out, nil
}

func buildControlWebhookProber(cfg controlPlaneFile, entities *redisstore.EntityStore, pin redisstore.SlotClientProvider, writePin redisstore.Pin) (controlsvc.WebhookProber, webhook.SecretResolver, io.Closer, error) {
	authResolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       os.Getenv("CHEF_SECRET_FILE_ROOT"),
		MaxSecretBytes: cfg.SecretMaxBytes,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	resolver, err := webhook.NewEntitySecretResolver(entities, authResolver, cfg.WebhookSecretBinding)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, nil, err
	}
	dispatcher, err := webhook.NewSubscriptionDispatcher(version, resolver, pin, writePin, time.Duration(cfg.WebhookDeliveryTimeoutMS)*time.Millisecond)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, nil, err
	}
	return &dispatcherWebhookProber{dispatcher: dispatcher}, resolver, authResolver, nil
}

func closeQuietly(c io.Closer) {
	if c != nil {
		_ = c.Close()
	}
}

func applyControlPlaneRuntime(handlers *planeHandlers, runtime *controlPlaneRuntime) {
	handlers.control = runtime.handler
	handlers.controlScoped = runtime.scopedHandler
	handlers.controlMCPAuth = runtime.mcpAuthenticator
	handlers.controlMCPCORS = runtime.mcpCORS
	handlers.controlScopes = runtime.scopes
	handlers.controlAudience = runtime.audience
	handlers.controlService = runtime.service
	handlers.eventTriggerConsumer = runtime.eventTriggerConsumer
	handlers.controlBootstrapCheck = runtime.bootstrapCheck
	handlers.controlMaintenanceInterval = runtime.maintenanceInterval
	handlers.controlMaintenanceBatchSize = runtime.maintenanceBatch
	handlers.schedule = scheduleWorkerConfig{tickInterval: runtime.scheduleTickInterval, tickBatch: runtime.scheduleTickBatch, leaseWindow: runtime.scheduleLeaseWindow}
	handlers.controlMaxPageLimit = runtime.maxPageLimit
	if runtime.closer != nil {
		handlers.closers = append(handlers.closers, runtime.closer)
	}
}

func buildControlPlaneApprovalRequired(actions []string) map[domain.ApprovalAction]bool {
	required := make(map[domain.ApprovalAction]bool, len(actions))
	for _, action := range actions {
		required[domain.ApprovalAction(action)] = true
	}
	return required
}

func buildControlPlaneService(cfg controlPlaneFile, stores controlPlaneStores, validator *bootstrap.Validator, clk systemClock, ids *domain.ULIDGenerator, webhookProber controlsvc.WebhookProber, secretResolver webhook.SecretResolver, writePin redisstore.Pin, pin redisstore.SlotClientProvider) (*controlsvc.Service, error) {
	required := buildControlPlaneApprovalRequired(cfg.ApprovalRequiredActions)
	replayExporter, err := newRemoteTelemetryReplayExporterFromEnv(cfg)
	if err != nil {
		return nil, err
	}
	return controlsvc.NewService(controlsvc.Config{
		Planes: []string{domain.Control}, SchemaCount: len(domain.EntityKinds()),
		IdemInflightTTL: time.Duration(cfg.IdempotencyInflightTTLMS) * time.Millisecond, IdemDoneTTL: time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		MutationJournalTTL: time.Duration(cfg.MutationJournalTTLMS) * time.Millisecond, DefaultPageLimit: cfg.DefaultPageLimit, MaxPageLimit: cfg.MaxPageLimit,
		EventShardCount: cfg.EventShardCount, DefaultDispatchMode: domain.DispatchMode(cfg.DefaultDispatchMode), DefaultDedupePolicy: domain.DedupePolicy(cfg.DefaultDedupePolicy),
		ApprovalPolicy: controlsvc.ApprovalPolicy{Required: required, ReviewerScopes: cfg.ApprovalReviewerScopes, DeployKeyPrefixes: cfg.ApprovalDeployKeyPrefixes, ConsumeMaxRetries: cfg.ApprovalConsumeMaxRetries},
		ILBPolicy:      cfg.ILB.ToPolicy(), PullRequestCancellationBarrierTTL: time.Duration(cfg.PullRequestCancellationBarrierTTLMS) * time.Millisecond,
		JobCancellationMaxAttempts: cfg.jobCancellationMaxAttempts(), ScheduleBackfillMaxFires: *cfg.ScheduleBackfillMaxFires, ILBAutoresearch: cfg.ILBAutoresearch.ToConfig(),
	}, controlsvc.Dependencies{
		Entities: stores.entities, Aux: stores.entities, Leases: stores.leases, Outbox: stores.outbox,
		Idempotency: stores.idem, Validator: validator, Clock: clk, IDs: ids,
		WebhookProber: webhookProber, SecretResolver: secretResolver, Attempts: stores.attempts, AttemptPin: writePin, Push: redisstore.NewPushFabric(pin),
		ILBReplayExporter: replayExporter, ILBPolicyOptimizer: ilbreplayopt.NewControlOptimizer(),
	})
}
