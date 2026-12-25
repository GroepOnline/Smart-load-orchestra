package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type subscriptionWebhookProber struct {
	dispatcher *webhook.SubscriptionDispatcher
}

func (p subscriptionWebhookProber) ProbeWebhook(ctx context.Context, req controlsvc.WebhookProbeRequest) controlsvc.WebhookProbeResult {
	res := p.dispatcher.Probe(ctx, webhook.Delivery{
		ID:         req.DeliveryID,
		Endpoint:   req.Endpoint,
		EventType:  req.EventType,
		Payload:    req.Payload,
		SecretRefs: req.SecretRefs,
	})
	out := controlsvc.WebhookProbeResult{
		DeliveryID:      res.DeliveryID,
		StatusCode:      res.StatusCode,
		OK:              res.OK,
		Retryable:       res.Retryable,
		ResponseSnippet: res.ResponseSnippet,
	}
	if res.Err != nil {
		out.Error = res.Err.Error()
	}
	return out
}

func buildControlWebhookProber(cfg controlPlaneFile, entities *redisstore.EntityStore, pin redisstore.SlotClientProvider, writePin redisstore.Pin) (controlsvc.WebhookProber, io.Closer, error) {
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
	return subscriptionWebhookProber{dispatcher: dispatcher}, authResolver, nil
}

func buildControlPlaneServiceAndHandler(
	cfg controlPlaneFile,
	deps controlsvc.Dependencies,
	authenticator auth.Authenticator,
	entities *redisstore.EntityStore,
	pin redisstore.SlotClientProvider,
	writePin redisstore.Pin,
) (*controlsvc.Service, http.Handler, io.Closer, error) {
	webhookProber, proberCloser, err := buildControlWebhookProber(cfg, entities, pin, writePin)
	if err != nil {
		return nil, nil, nil, err
	}
	deps.WebhookProber = webhookProber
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
	}, deps)
	if err != nil {
		_ = proberCloser.Close()
		return nil, nil, nil, err
	}
	handler, err := controlhttp.NewHandler(controlhttp.HandlerConfig{
		Service:          svc,
		Authenticator:    authenticator,
		DefaultPageLimit: cfg.DefaultPageLimit,
		Scopes:           cfg.Scopes,
		WAF:              planeWAFConfig(cfg),
	})
	if err != nil {
		_ = proberCloser.Close()
		return nil, nil, nil, err
	}
	return svc, handler, proberCloser, nil
}
