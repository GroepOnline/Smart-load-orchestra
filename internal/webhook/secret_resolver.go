package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ErrNoSecretRefs is returned when a webhook delivery or replay specifies no
// signing secret references. Signing fails closed rather than sending unsigned
// requests.
var ErrNoSecretRefs = errors.New("webhook: at least one secret reference is required")

// NewEntitySecretResolver bridges domain.EntityStore (SecretRef entities) and
// auth.Resolver into a webhook.SecretResolver. It supports every backend wired
// into resolver (env, root-confined file, and pluggable custom providers such
// as vault or kms_envelope) and enforces allowed_bindings fail-closed for the
// configured binding name. Resolved secret material is never logged or included
// in returned errors.
func NewEntitySecretResolver(entities domain.EntityStore, resolver *auth.Resolver, binding string) (SecretResolver, error) {
	if entities == nil {
		return nil, fmt.Errorf("webhook: entity store is required for secret resolution")
	}
	if resolver == nil {
		return nil, fmt.Errorf("webhook: auth resolver is required for secret resolution")
	}
	if strings.TrimSpace(binding) == "" {
		return nil, fmt.Errorf("webhook: secret binding is required")
	}
	return func(ctx context.Context, refs []string) ([]string, error) {
		if len(refs) == 0 {
			return nil, ErrNoSecretRefs
		}
		secrets := make([]string, 0, len(refs))
		for _, refID := range refs {
			if err := domain.ValidateEntityID(domain.KindSecretRef, refID); err != nil {
				return nil, fmt.Errorf("webhook: invalid secret ref %q: %w", refID, err)
			}
			raw, _, err := entities.Load(ctx, domain.KindSecretRef, refID)
			if err != nil {
				return nil, fmt.Errorf("webhook: load secret ref %q: %w", refID, err)
			}
			var sr domain.SecretRef
			if err := json.Unmarshal(raw, &sr); err != nil {
				return nil, fmt.Errorf("webhook: decode secret ref %q: %w", refID, err)
			}
			authRef := auth.SecretRef{
				Provider:        string(sr.Provider),
				ExternalURI:     sr.ExternalURI,
				AllowedBindings: sr.AllowedBindings,
			}
			secret, err := resolver.Resolve(ctx, authRef, binding)
			if err != nil {
				return nil, fmt.Errorf("webhook: resolve secret ref %q: %w", refID, err)
			}
			material := strings.TrimRight(secret.Reveal(), "\r\n")
			if material == "" {
				return nil, fmt.Errorf("webhook: secret ref %q resolved to empty material", refID)
			}
			secrets = append(secrets, material)
		}
		return secrets, nil
	}, nil
}

// EntityDispatcherConfig holds the inputs needed to wire an entity-backed
// SubscriptionDispatcher and its auth.Resolver.
type EntityDispatcherConfig struct {
	Entities        *redisstore.EntityStore
	Pin             redisstore.SlotClientProvider
	WritePin        redisstore.Pin
	Version         string
	SecretFileRoot  string
	MaxSecretBytes  int64
	SecretBinding   string
	DeliveryTimeout time.Duration
	Options         []SubscriptionDispatcherOption
}

// NewEntitySubscriptionDispatcher wires an auth.Resolver, entity-backed secret
// and destination resolvers, and a SubscriptionDispatcher with fail-closed cleanup.
func NewEntitySubscriptionDispatcher(cfg EntityDispatcherConfig) (*SubscriptionDispatcher, *auth.Resolver, error) {
	authResolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       cfg.SecretFileRoot,
		MaxSecretBytes: cfg.MaxSecretBytes,
	})
	if err != nil {
		return nil, nil, err
	}
	resolver, err := NewEntitySecretResolver(cfg.Entities, authResolver, cfg.SecretBinding)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	destLookup, err := NewEntityDestinationLookup(cfg.Entities)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	opts := append([]SubscriptionDispatcherOption{WithDestinationLookup(destLookup)}, cfg.Options...)
	dispatcher, err := NewSubscriptionDispatcher(
		cfg.Version,
		resolver,
		cfg.Pin,
		cfg.WritePin,
		cfg.DeliveryTimeout,
		opts...,
	)
	if err != nil {
		_ = authResolver.Close()
		return nil, nil, err
	}
	return dispatcher, authResolver, nil
}
