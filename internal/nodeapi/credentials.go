package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// CredentialInput identifies the live attempt and job requesting credentials.
type CredentialInput struct {
	Job            domain.Job
	Attempt        Attempt
	SystemID       string
	LeaseRemaining time.Duration
}

// AttemptCredential is the lease-bounded credential issued for an active
// attempt. Token is held as auth.Secret so it stays redacted in all formatting
// and JSON marshaling paths except the final HTTP response payload.
type AttemptCredential struct {
	SecretRef string
	ExpiresAt time.Time
	Token     auth.Secret
	TokenType string
}

// CredentialIssuer resolves lease-bounded credentials for an active attempt
// after enforcing ExecutionProfile.AllowedSecretRefs and SecretRef.AllowedBindings.
type CredentialIssuer interface {
	Issue(ctx context.Context, req CredentialInput) (AttemptCredential, error)
}

type credentialIdemMetadata struct {
	SecretRef string    `json:"secret_ref"`
	ExpiresAt time.Time `json:"expires_at"`
	TokenType string    `json:"token_type,omitempty"`
}

// IssueAttemptCredentials validates the active lease, fence token, and
// Idempotency-Key, then issues a lease-bounded credential. Valkey idempotency
// storage only persists non-secret metadata and never stores raw tokens.
func (s *Service) IssueAttemptCredentials(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (AttemptCredential, error) {
	if s.deps.CredentialIssuer == nil {
		return AttemptCredential{}, ErrNotImplemented
	}
	if fence < 1 {
		return AttemptCredential{}, fmt.Errorf("%w: X-Fence-Token must be >= 1", ErrBadRequest)
	}
	idemRaw := rawBody
	if len(idemRaw) == 0 {
		idemRaw = []byte("credentials:" + attemptID)
	}
	m := attemptMutation{scope: "credentials/" + attemptID, key: idemKey, raw: idemRaw}
	rec, err := s.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return AttemptCredential{}, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	leaseRemaining, err := s.validateLiveAttempt(m.before, sysID, fence)
	if err != nil {
		if !replay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return AttemptCredential{}, err
	}
	job, err := s.loadAttemptJobEntity(ctx, attemptID, m.before.JobID)
	if err != nil {
		if !replay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return AttemptCredential{}, err
	}
	cred, err := s.deps.CredentialIssuer.Issue(ctx, CredentialInput{
		Job:            job,
		Attempt:        m.before,
		SystemID:       sysID,
		LeaseRemaining: leaseRemaining,
	})
	if err != nil {
		if !replay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return AttemptCredential{}, err
	}
	cred.ExpiresAt = cred.ExpiresAt.UTC()
	if !replay {
		metaBody, err := json.Marshal(credentialIdemMetadata{
			SecretRef: cred.SecretRef,
			ExpiresAt: cred.ExpiresAt,
			TokenType: cred.TokenType,
		})
		if err != nil {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
			return AttemptCredential{}, err
		}
		if err := s.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, metaBody); err != nil {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
			return AttemptCredential{}, err
		}
	}
	return cred, nil
}

type entityCredentialIssuer struct {
	entities domain.EntityStore
	resolver *auth.Resolver
	binding  string
	clock    domain.Clock
}

// NewEntityCredentialIssuer builds a CredentialIssuer backed by EntityStore
// and auth.Resolver. It enforces ExecutionProfile.AllowedSecretRefs and
// SecretRef.AllowedBindings fail-closed.
func NewEntityCredentialIssuer(entities domain.EntityStore, resolver *auth.Resolver, binding string, clock domain.Clock) (CredentialIssuer, error) {
	switch {
	case entities == nil:
		return nil, errors.New("nodeapi: credential issuer requires entity store")
	case resolver == nil:
		return nil, errors.New("nodeapi: credential issuer requires auth resolver")
	case strings.TrimSpace(binding) == "":
		return nil, errors.New("nodeapi: credential issuer requires secret binding")
	case clock == nil:
		return nil, errors.New("nodeapi: credential issuer requires clock")
	}
	return &entityCredentialIssuer{
		entities: entities,
		resolver: resolver,
		binding:  binding,
		clock:    clock,
	}, nil
}

func resolveSecretEntity(ctx context.Context, entities domain.EntityStore, resolver *auth.Resolver, secretRefID, binding string) (auth.Secret, error) {
	if err := domain.ValidateEntityID(domain.KindSecretRef, secretRefID); err != nil {
		return auth.Secret{}, fmt.Errorf("%w: invalid secret ref %q", ErrUnprocessable, secretRefID)
	}
	raw, _, err := entities.Load(ctx, domain.KindSecretRef, secretRefID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return auth.Secret{}, fmt.Errorf("%w: secret ref %q", ErrNotFound, secretRefID)
	}
	if err != nil {
		return auth.Secret{}, fmt.Errorf("nodeapi: load secret ref %q: %w", secretRefID, err)
	}
	var sr domain.SecretRef
	if err := json.Unmarshal(raw, &sr); err != nil {
		return auth.Secret{}, fmt.Errorf("nodeapi: decode secret ref %q: %w", secretRefID, err)
	}
	secret, err := resolver.Resolve(ctx, auth.SecretRef{
		Provider:        string(sr.Provider),
		ExternalURI:     sr.ExternalURI,
		AllowedBindings: sr.AllowedBindings,
	}, binding)
	if err != nil {
		return auth.Secret{}, translateSecretResolveErr(secretRefID, err)
	}
	return secret, nil
}

func translateSecretResolveErr(secretRefID string, err error) error {
	switch {
	case errors.Is(err, auth.ErrSecretBindingDenied):
		return fmt.Errorf("%w: secret ref %q binding denied", ErrForbidden, secretRefID)
	case errors.Is(err, auth.ErrSecretNotFound):
		return fmt.Errorf("%w: secret ref %q material not found", ErrNotFound, secretRefID)
	case errors.Is(err, auth.ErrInvalidSecretRef), errors.Is(err, auth.ErrUnknownSecretProvider):
		return fmt.Errorf("%w: secret ref %q configuration invalid", ErrUnprocessable, secretRefID)
	default:
		return fmt.Errorf("nodeapi: resolve secret ref %q: %w", secretRefID, err)
	}
}

func (i *entityCredentialIssuer) Issue(ctx context.Context, req CredentialInput) (AttemptCredential, error) {
	profRaw, _, err := i.entities.Load(ctx, domain.KindExecutionProfile, req.Job.ProfileID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return AttemptCredential{}, fmt.Errorf("%w: execution profile %q", ErrNotFound, req.Job.ProfileID)
	}
	if err != nil {
		return AttemptCredential{}, fmt.Errorf("nodeapi: load execution profile %q: %w", req.Job.ProfileID, err)
	}
	var profile domain.ExecutionProfile
	if err := json.Unmarshal(profRaw, &profile); err != nil {
		return AttemptCredential{}, fmt.Errorf("nodeapi: decode execution profile %q: %w", req.Job.ProfileID, err)
	}

	srcRaw, _, err := i.entities.Load(ctx, domain.KindSource, req.Job.SourceID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return AttemptCredential{}, fmt.Errorf("%w: source %q", ErrNotFound, req.Job.SourceID)
	}
	if err != nil {
		return AttemptCredential{}, fmt.Errorf("nodeapi: load source %q: %w", req.Job.SourceID, err)
	}
	var source domain.Source
	if err := json.Unmarshal(srcRaw, &source); err != nil {
		return AttemptCredential{}, fmt.Errorf("nodeapi: decode source %q: %w", req.Job.SourceID, err)
	}

	if source.SecretRef == "" || !slices.Contains(profile.AllowedSecretRefs, source.SecretRef) {
		return AttemptCredential{}, fmt.Errorf("%w: profile %q does not allow source secret %q", ErrForbidden, profile.ID, source.SecretRef)
	}

	secret, err := resolveSecretEntity(ctx, i.entities, i.resolver, source.SecretRef, i.binding)
	if err != nil {
		return AttemptCredential{}, err
	}
	expiresAt := i.clock.Now().UTC().Add(req.LeaseRemaining)
	if req.Attempt.LeaseExpiresAtMs > 0 {
		expiresAt = time.UnixMilli(req.Attempt.LeaseExpiresAtMs).UTC()
	}
	return AttemptCredential{
		SecretRef: source.SecretRef,
		ExpiresAt: expiresAt,
		Token:     secret,
		TokenType: "git_token",
	}, nil
}
