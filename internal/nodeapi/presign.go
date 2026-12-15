package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// PresignInput scopes an artifact presign request to a live attempt and job.
type PresignInput struct {
	TrustTier      string
	TenantID       string
	JobID          string
	AttemptID      string
	ArtifactPath   string
	Method         string
	LeaseRemaining time.Duration
}

// PresignResult is the signed artifact URL and UTC expiration returned by an
// ArtifactPresigner.
type PresignResult struct {
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ArtifactPresigner signs namespace-isolated object-storage URLs for an active
// attempt.
type ArtifactPresigner interface {
	Presign(ctx context.Context, req PresignInput) (PresignResult, error)
}

func validatePresignArgs(artifactPath, method string) error {
	if method != http.MethodGet && method != http.MethodPut {
		return fmt.Errorf("%w: method must be GET or PUT", ErrUnprocessable)
	}
	if artifactPath == "" {
		return fmt.Errorf("%w: artifact_path is required", ErrUnprocessable)
	}
	if strings.ContainsRune(artifactPath, 0) {
		return fmt.Errorf("%w: artifact_path contains NUL", ErrUnprocessable)
	}
	for i := range len(artifactPath) {
		if c := artifactPath[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("%w: artifact_path contains control character", ErrUnprocessable)
		}
	}
	for _, seg := range strings.Split(artifactPath, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: artifact_path contains invalid segment", ErrUnprocessable)
		}
	}
	return nil
}

func (s *Service) validateLiveAttempt(before Attempt, sysID string, fence int64) (time.Duration, error) {
	if before.SystemID != sysID {
		return 0, translateLeaseErr(redisstore.ErrNotHolder)
	}
	if before.FenceToken != fence {
		return 0, translateLeaseErr(redisstore.ErrFenceMismatch)
	}
	if before.State != domain.AttemptClaimed && before.State != domain.AttemptRunning {
		return 0, translateLeaseErr(redisstore.ErrAttemptState)
	}
	nowMs := s.deps.Store.NowMs()
	if before.LeaseExpiresAtMs <= nowMs {
		return 0, translateLeaseErr(redisstore.ErrNoLease)
	}
	return time.Duration(before.LeaseExpiresAtMs-nowMs) * time.Millisecond, nil
}

func (s *Service) loadAttemptJobEntity(ctx context.Context, attemptID, jobID string) (domain.Job, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, jobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: job %q", ErrNotFound, jobID)
	}
	if err != nil {
		return domain.Job{}, fmt.Errorf("nodeapi: load job %q: %w", jobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return domain.Job{}, fmt.Errorf("nodeapi: decode job %q: %w", jobID, err)
	}
	if job.ID != jobID {
		return domain.Job{}, fmt.Errorf("nodeapi: job identity mismatch for attempt %q", attemptID)
	}
	return job, nil
}

// PresignArtifact validates the live attempt lease and fence token, then signs
// a namespace-isolated GET or PUT object-storage URL scoped to the attempt.
func (s *Service) PresignArtifact(ctx context.Context, sysID, attemptID string, fence int64, artifactPath, method, idemKey string, rawBody []byte) (PresignResult, int, []byte, error) {
	if s.deps.ArtifactPresigner == nil {
		return PresignResult{}, 0, nil, ErrNotImplemented
	}
	if fence < 1 {
		return PresignResult{}, 0, nil, fmt.Errorf("%w: X-Fence-Token must be >= 1", ErrBadRequest)
	}
	if err := validatePresignArgs(artifactPath, method); err != nil {
		return PresignResult{}, 0, nil, err
	}
	m := attemptMutation{scope: "presign/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return PresignResult{}, 0, nil, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	leaseRemaining, err := s.validateLiveAttempt(m.before, sysID, fence)
	if err != nil {
		if !replay {
			s.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return PresignResult{}, 0, nil, err
	}
	if replay {
		return PresignResult{}, rec.StatusCode, rec.Body, nil
	}
	job, err := s.loadAttemptJobEntity(ctx, attemptID, m.before.JobID)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignResult{}, 0, nil, err
	}
	res, err := s.deps.ArtifactPresigner.Presign(ctx, PresignInput{
		TrustTier:      job.TrustTier,
		TenantID:       job.TenantID,
		JobID:          job.ID,
		AttemptID:      attemptID,
		ArtifactPath:   artifactPath,
		Method:         method,
		LeaseRemaining: leaseRemaining,
	})
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		if errors.Is(err, storage.ErrInvalidPresignInput) {
			return PresignResult{}, 0, nil, fmt.Errorf("%w: %v", ErrUnprocessable, err)
		}
		return PresignResult{}, 0, nil, err
	}
	res.ExpiresAt = res.ExpiresAt.UTC()
	body, err := json.Marshal(res)
	if err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignResult{}, 0, nil, err
	}
	if err := s.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		s.abortIdem(ctx, m.scope, m.key, m.raw)
		return PresignResult{}, 0, nil, err
	}
	return res, http.StatusOK, body, nil
}

// CacheStorePresignerConfig configures the entity-backed ArtifactPresigner.
// Every operational setting is Class-C config injected by the caller.
type CacheStorePresignerConfig struct {
	Entities      domain.EntityStore
	Resolver      *auth.Resolver
	SecretBinding string
	Region        string
	UsePathStyle  bool
	Version       string
	ScanPageLimit int
	Clock         domain.Clock
}

type cacheStorePresigner struct {
	cfg CacheStorePresignerConfig
}

// NewCacheStorePresigner builds an ArtifactPresigner backed by the active
// domain.CacheStore entity, auth.Resolver, and internal/storage.Presigner.
func NewCacheStorePresigner(cfg CacheStorePresignerConfig) (ArtifactPresigner, error) {
	switch {
	case cfg.Entities == nil:
		return nil, errors.New("nodeapi: cache store presigner requires entity store")
	case cfg.Resolver == nil:
		return nil, errors.New("nodeapi: cache store presigner requires auth resolver")
	case strings.TrimSpace(cfg.SecretBinding) == "":
		return nil, errors.New("nodeapi: cache store presigner requires secret binding")
	case strings.TrimSpace(cfg.Region) == "":
		return nil, errors.New("nodeapi: cache store presigner requires storage region")
	case strings.TrimSpace(cfg.Version) == "":
		return nil, errors.New("nodeapi: cache store presigner requires version")
	case cfg.ScanPageLimit < 1:
		return nil, errors.New("nodeapi: cache store presigner requires positive scan page limit")
	case cfg.Clock == nil:
		return nil, errors.New("nodeapi: cache store presigner requires clock")
	}
	return &cacheStorePresigner{cfg: cfg}, nil
}

func storageScopeForTrustTier(trustTier string) (storage.Scope, error) {
	switch trustTier {
	case string(storage.ScopeTrusted):
		return storage.ScopeTrusted, nil
	case string(storage.ScopeUntrusted):
		return storage.ScopeUntrusted, nil
	default:
		return "", fmt.Errorf("%w: unsupported trust tier %q", ErrUnprocessable, trustTier)
	}
}

func (p *cacheStorePresigner) loadActiveCacheStore(ctx context.Context) (domain.CacheStore, error) {
	var stores []domain.CacheStore
	cursor := ""
	for {
		items, next, err := p.cfg.Entities.Scan(ctx, domain.KindCacheStore, cursor, p.cfg.ScanPageLimit)
		if err != nil {
			return domain.CacheStore{}, fmt.Errorf("nodeapi: scan cache stores: %w", err)
		}
		for _, raw := range items {
			var cs domain.CacheStore
			if err := json.Unmarshal(raw, &cs); err != nil {
				return domain.CacheStore{}, fmt.Errorf("nodeapi: decode cache store: %w", err)
			}
			stores = append(stores, cs)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if len(stores) == 0 {
		return domain.CacheStore{}, fmt.Errorf("%w: no active cache store configured", ErrNotFound)
	}
	sort.Slice(stores, func(i, j int) bool { return stores[i].ID < stores[j].ID })
	return stores[0], nil
}

func (p *cacheStorePresigner) Presign(ctx context.Context, req PresignInput) (PresignResult, error) {
	scope, err := storageScopeForTrustTier(req.TrustTier)
	if err != nil {
		return PresignResult{}, err
	}
	cs, err := p.loadActiveCacheStore(ctx)
	if err != nil {
		return PresignResult{}, err
	}
	secret, err := resolveSecretEntity(ctx, p.cfg.Entities, p.cfg.Resolver, cs.SecretRef, p.cfg.SecretBinding)
	if err != nil {
		return PresignResult{}, err
	}
	creds, err := storage.ParseStaticCredentials(secret.RevealBytes())
	if err != nil {
		return PresignResult{}, fmt.Errorf("nodeapi: cache store %q credentials: %w", cs.ID, err)
	}
	storeTTL := time.Duration(cs.PresignTTLSec) * time.Second
	ttl := min(storeTTL, req.LeaseRemaining)
	if ttl <= 0 {
		return PresignResult{}, fmt.Errorf("%w: presign TTL expired", ErrConflict)
	}
	presigner, err := storage.NewPresigner(storage.PresignerConfig{
		Endpoint:     cs.Endpoint,
		Bucket:       cs.Bucket,
		Region:       p.cfg.Region,
		Credentials:  creds,
		Namespaces:   storage.NamespacePolicy{Trusted: cs.NamespacePolicy.Trusted, Untrusted: cs.NamespacePolicy.Untrusted},
		UsePathStyle: p.cfg.UsePathStyle,
		Version:      p.cfg.Version,
		Clock:        p.cfg.Clock.Now,
	})
	if err != nil {
		return PresignResult{}, fmt.Errorf("nodeapi: build storage presigner: %w", err)
	}
	key := req.JobID + "/" + req.AttemptID + "/" + req.ArtifactPath
	signed, err := presigner.Presign(ctx, scope, req.TenantID, key, req.Method, ttl)
	if err != nil {
		return PresignResult{}, err
	}
	return PresignResult{URL: signed.URL, ExpiresAt: signed.ExpiresAt}, nil
}
