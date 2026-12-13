package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// SecretRefLoader loads SecretRef entities by kind and ID from the backing store.
type SecretRefLoader interface {
	Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error)
}

// NewEntitySecretResolver returns a SecretResolver that loads domain.KindSecretRef
// entities from entities and resolves their secret material through resolver
// using the explicit signing binding. SecretRef allowed_bindings are enforced
// on every resolution so unauthorized references fail closed before signing.
// Resolved secret material is never logged, persisted, or embedded in errors.
func NewEntitySecretResolver(entities SecretRefLoader, resolver *auth.Resolver, binding string) (SecretResolver, error) {
	if entities == nil {
		return nil, fmt.Errorf("webhook: secret ref loader is required")
	}
	if resolver == nil {
		return nil, fmt.Errorf("webhook: auth secret resolver is required")
	}
	if strings.TrimSpace(binding) == "" {
		return nil, fmt.Errorf("webhook: signing binding is required")
	}
	return func(ctx context.Context, refs []string) ([]string, error) {
		if len(refs) == 0 {
			return nil, nil
		}
		secrets := make([]string, 0, len(refs))
		for _, refID := range refs {
			raw, _, err := entities.Load(ctx, domain.KindSecretRef, refID)
			if err != nil {
				return nil, fmt.Errorf("webhook: load secret ref %q: %w", refID, err)
			}
			var sr domain.SecretRef
			if err := json.Unmarshal(raw, &sr); err != nil {
				return nil, fmt.Errorf("webhook: decode secret ref %q: %w", refID, err)
			}
			sec, err := resolver.Resolve(ctx, auth.SecretRef{
				Provider:        string(sr.Provider),
				ExternalURI:     sr.ExternalURI,
				AllowedBindings: sr.AllowedBindings,
			}, binding)
			if err != nil {
				return nil, fmt.Errorf("webhook: resolve secret ref %q: %w", refID, err)
			}
			material := strings.TrimRight(sec.Reveal(), "\r\n")
			if material == "" {
				return nil, fmt.Errorf("webhook: secret ref %q resolved to empty material", refID)
			}
			secrets = append(secrets, material)
		}
		return secrets, nil
	}, nil
}
