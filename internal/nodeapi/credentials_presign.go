package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ArtifactPresignInput carries the validated live attempt, canonical job,
// execution profile, and transfer parameters for artifact presigning.
type ArtifactPresignInput struct {
	Attempt      Attempt
	Job          domain.Job
	Profile      domain.ExecutionProfile
	ArtifactPath string
	Method       string
	LeaseExpiry  time.Time
}

// ArtifactPresignResult mirrors api/openapi/node-v1.yaml#/components/schemas/Presign.
type ArtifactPresignResult struct {
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ArtifactPresigner issues namespace-isolated presigned object-storage URLs
// for an active attempt.
type ArtifactPresigner interface {
	PresignArtifact(ctx context.Context, in ArtifactPresignInput) (ArtifactPresignResult, error)
}

// AttemptSecretInput carries the validated live attempt, canonical job, and
// execution profile for SecretRef authorization.
type AttemptSecretInput struct {
	Attempt     Attempt
	Job         domain.Job
	Profile     domain.ExecutionProfile
	LeaseExpiry time.Time
}

// AttemptCredentials mirrors api/openapi/node-v1.yaml#/components/schemas/Credentials.
// It deliberately carries only the authorized SecretRef identifier and UTC
// lease-bounded expiry, never raw secret material.
type AttemptCredentials struct {
	SecretRef string    `json:"secret_ref"`
	ExpiresAt time.Time `json:"expires_at"`
}

// SecretAuthorizer validates ExecutionProfile.AllowedSecretRefs and SecretRef
// resolution for an active attempt without exposing raw secret bytes.
type SecretAuthorizer interface {
	AuthorizeAttemptSecret(ctx context.Context, in AttemptSecretInput) (AttemptCredentials, error)
}

// EntitySecretAuthorizer validates SecretRef authorization against
// domain.EntityStore and confirms backend resolution through auth.Resolver
// without ever returning or logging raw secret bytes.
type EntitySecretAuthorizer struct {
	entities domain.EntityStore
	resolver *auth.Resolver
	binding  string
}

// NewEntitySecretAuthorizer constructs a SecretAuthorizer backed by the
// control-plane EntityStore and auth.Resolver.
func NewEntitySecretAuthorizer(entities domain.EntityStore, resolver *auth.Resolver, binding string) (*EntitySecretAuthorizer, error) {
	if entities == nil {
		return nil, errors.New("nodeapi: entity store is required for secret authorization")
	}
	if resolver == nil {
		return nil, errors.New("nodeapi: auth resolver is required for secret authorization")
	}
	if strings.TrimSpace(binding) == "" {
		return nil, errors.New("nodeapi: secret binding is required for secret authorization")
	}
	return &EntitySecretAuthorizer{
		entities: entities,
		resolver: resolver,
		binding:  binding,
	}, nil
}

// AuthorizeAttemptSecret verifies ExecutionProfile.AllowedSecretRefs, loads
// the matching SecretRef entity, and confirms resolution through auth.Resolver
// for the configured binding before discarding the resolved bytes.
func (a *EntitySecretAuthorizer) AuthorizeAttemptSecret(ctx context.Context, in AttemptSecretInput) (AttemptCredentials, error) {
	if len(in.Profile.AllowedSecretRefs) == 0 {
		return AttemptCredentials{}, fmt.Errorf("%w: execution profile %q allows no secret references", ErrForbidden, in.Profile.ID)
	}
	secretRefID := a.selectSecretRefID(ctx, in.Job, in.Profile)
	if err := domain.ValidateEntityID(domain.KindSecretRef, secretRefID); err != nil {
		return AttemptCredentials{}, fmt.Errorf("%w: invalid secret reference %q", ErrUnprocessable, secretRefID)
	}
	sr, err := loadSecretRefEntity(ctx, a.entities, secretRefID)
	if err != nil {
		return AttemptCredentials{}, err
	}
	secret, err := a.resolver.Resolve(ctx, auth.SecretRef{
		Provider:        string(sr.Provider),
		ExternalURI:     sr.ExternalURI,
		AllowedBindings: sr.AllowedBindings,
	}, a.binding)
	if err != nil {
		return AttemptCredentials{}, translateSecretResolveErr(secretRefID, err)
	}
	if strings.TrimSpace(secret.Reveal()) == "" {
		return AttemptCredentials{}, fmt.Errorf("%w: secret reference %q resolved to empty material", ErrUnprocessable, secretRefID)
	}
	return AttemptCredentials{
		SecretRef: sr.ID,
		ExpiresAt: in.LeaseExpiry.UTC(),
	}, nil
}

func (a *EntitySecretAuthorizer) selectSecretRefID(ctx context.Context, job domain.Job, profile domain.ExecutionProfile) string {
	if job.SourceID != "" {
		if raw, _, err := a.entities.Load(ctx, domain.KindSource, job.SourceID); err == nil {
			var src domain.Source
			if json.Unmarshal(raw, &src) == nil && src.SecretRef != "" && slices.Contains(profile.AllowedSecretRefs, src.SecretRef) {
				return src.SecretRef
			}
		}
	}
	return profile.AllowedSecretRefs[0]
}

func loadSecretRefEntity(ctx context.Context, entities domain.EntityStore, secretRefID string) (domain.SecretRef, error) {
	raw, _, err := entities.Load(ctx, domain.KindSecretRef, secretRefID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return domain.SecretRef{}, fmt.Errorf("%w: secret reference %q", ErrNotFound, secretRefID)
	}
	if err != nil {
		return domain.SecretRef{}, fmt.Errorf("nodeapi: load secret reference %q: %w", secretRefID, err)
	}
	var sr domain.SecretRef
	if err := json.Unmarshal(raw, &sr); err != nil {
		return domain.SecretRef{}, fmt.Errorf("nodeapi: decode secret reference %q: %w", secretRefID, err)
	}
	return sr, nil
}

func translateSecretResolveErr(secretRefID string, err error) error {
	switch {
	case errors.Is(err, auth.ErrSecretBindingDenied):
		return fmt.Errorf("%w: secret reference %q binding denied", ErrForbidden, secretRefID)
	case errors.Is(err, auth.ErrSecretNotFound):
		return fmt.Errorf("%w: secret reference %q material missing", ErrNotFound, secretRefID)
	case errors.Is(err, auth.ErrInvalidSecretRef), errors.Is(err, auth.ErrUnknownSecretProvider):
		return fmt.Errorf("%w: secret reference %q cannot be resolved", ErrUnprocessable, secretRefID)
	default:
		return fmt.Errorf("nodeapi: resolve secret reference %q: %w", secretRefID, err)
	}
}

func validateLiveAttemptFence(att Attempt, sysID string, fence, nowMs int64) error {
	if fence < 1 {
		return fmt.Errorf("%w: X-Fence-Token must be >= 1", ErrBadRequest)
	}
	if att.SystemID != sysID {
		return translateLeaseErr(redisstore.ErrNotHolder)
	}
	if att.FenceToken != fence {
		return translateLeaseErr(redisstore.ErrFenceMismatch)
	}
	if att.State != domain.AttemptClaimed && att.State != domain.AttemptRunning {
		return translateLeaseErr(redisstore.ErrAttemptState)
	}
	if att.LeaseExpiresAtMs <= nowMs {
		return translateLeaseErr(redisstore.ErrNoLease)
	}
	return nil
}

func (s *Service) loadAttemptJobAndProfile(ctx context.Context, att Attempt) (domain.Job, domain.ExecutionProfile, error) {
	rawJob, _, err := s.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("%w: job %q", ErrNotFound, att.JobID)
	}
	if err != nil {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("nodeapi: load job %q: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(rawJob, &job); err != nil {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("nodeapi: decode job %q: %w", att.JobID, err)
	}
	rawProfile, _, err := s.deps.Entities.Load(ctx, domain.KindExecutionProfile, job.ProfileID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("%w: execution profile %q", ErrNotFound, job.ProfileID)
	}
	if err != nil {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("nodeapi: load execution profile %q: %w", job.ProfileID, err)
	}
	var profile domain.ExecutionProfile
	if err := json.Unmarshal(rawProfile, &profile); err != nil {
		return domain.Job{}, domain.ExecutionProfile{}, fmt.Errorf("nodeapi: decode execution profile %q: %w", job.ProfileID, err)
	}
	return job, profile, nil
}

// PresignArtifact issues a namespace-isolated presigned object-storage URL for
// an active attempt under the Idempotency-Key saga and X-Fence-Token guard.
func (s *Service) PresignArtifact(ctx context.Context, sysID, attemptID string, fence int64, artifactPath, method, idemKey string, rawBody []byte) (ArtifactPresignResult, int, []byte, error) {
	if s.deps.ArtifactPresigner == nil {
		return ArtifactPresignResult{}, 0, nil, ErrNotImplemented
	}
	if artifactPath == "" || (method != "GET" && method != "PUT") {
		return ArtifactPresignResult{}, 0, nil, fmt.Errorf("%w: artifact_path and method (GET or PUT) are required", ErrUnprocessable)
	}
	m := attemptMutation{scope: "presign/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return ArtifactPresignResult{}, rec.StatusCode, rec.Body, err
	}
	if err := validateLiveAttemptFence(m.before, sysID, fence, s.deps.Store.NowMs()); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return ArtifactPresignResult{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		var replayed ArtifactPresignResult
		if err := json.Unmarshal(rec.Body, &replayed); err != nil {
			return ArtifactPresignResult{}, 0, nil, fmt.Errorf("nodeapi: decode presign replay: %w", err)
		}
		return replayed, rec.StatusCode, rec.Body, nil
	}
	job, profile, err := s.loadAttemptJobAndProfile(ctx, m.before)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return ArtifactPresignResult{}, 0, nil, err
	}
	res, err := s.deps.ArtifactPresigner.PresignArtifact(ctx, ArtifactPresignInput{
		Attempt:      m.before,
		Job:          job,
		Profile:      profile,
		ArtifactPath: artifactPath,
		Method:       method,
		LeaseExpiry:  msTime(m.before.LeaseExpiresAtMs),
	})
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return ArtifactPresignResult{}, 0, nil, err
	}
	res.ExpiresAt = res.ExpiresAt.UTC()
	body, err := json.Marshal(res)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return ArtifactPresignResult{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, m.scope, m.key, m.raw, 200, body); err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return ArtifactPresignResult{}, 0, nil, err
	}
	return res, 200, body, nil
}

// IssueAttemptCredentials validates the live attempt lease, ExecutionProfile
// AllowedSecretRefs, and SecretRef resolution, returning only {secret_ref,
// expires_at} without raw secret material.
func (s *Service) IssueAttemptCredentials(ctx context.Context, sysID, attemptID string, fence int64, idemKey string) (AttemptCredentials, int, []byte, error) {
	if s.deps.SecretAuthorizer == nil {
		return AttemptCredentials{}, 0, nil, ErrNotImplemented
	}
	rawBody := []byte("credentials:" + attemptID)
	m := attemptMutation{scope: "credentials/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return AttemptCredentials{}, rec.StatusCode, rec.Body, err
	}
	if err := validateLiveAttemptFence(m.before, sysID, fence, s.deps.Store.NowMs()); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return AttemptCredentials{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		var replayed AttemptCredentials
		if err := json.Unmarshal(rec.Body, &replayed); err != nil {
			return AttemptCredentials{}, 0, nil, fmt.Errorf("nodeapi: decode credentials replay: %w", err)
		}
		return replayed, rec.StatusCode, rec.Body, nil
	}
	job, profile, err := s.loadAttemptJobAndProfile(ctx, m.before)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return AttemptCredentials{}, 0, nil, err
	}
	creds, err := s.deps.SecretAuthorizer.AuthorizeAttemptSecret(ctx, AttemptSecretInput{
		Attempt:     m.before,
		Job:         job,
		Profile:     profile,
		LeaseExpiry: msTime(m.before.LeaseExpiresAtMs),
	})
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return AttemptCredentials{}, 0, nil, err
	}
	creds.ExpiresAt = creds.ExpiresAt.UTC()
	body, err := json.Marshal(creds)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return AttemptCredentials{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, m.scope, m.key, m.raw, 200, body); err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return AttemptCredentials{}, 0, nil, err
	}
	return creds, 200, body, nil
}
