package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

// AttemptCacheConfig carries non-secret resolved remote build cache metadata
// returned to the current attempt holder in GetAttemptJob.
type AttemptCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem identifies one remote cache key and HTTP method to presign.
type CachePresignItem struct {
	Key       string `json:"key"`
	Method    string `json:"method"`
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// PresignedCacheItem is one minted time-bounded URL for a remote cache object.
type PresignedCacheItem struct {
	Key       string            `json:"key"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// CachePresignBatchResponse is the JSON payload returned by PresignCacheBatch.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// CachePresignBatchInput carries the server-resolved CacheStore and tenant/tier
// isolation context for minting a batch of remote cache presigned URLs.
type CachePresignBatchInput struct {
	AttemptID  string
	JobID      string
	TenantID   string
	TrustTier  string
	CacheStore domain.CacheStore
	Items      []CachePresignItem
}

// CachePresigner dynamically mints trust-tier-scoped presigned URLs for a
// resolved CacheStore entity.
type CachePresigner interface {
	PresignCacheBatch(ctx context.Context, req CachePresignBatchInput) ([]PresignedCacheItem, error)
}

func decodeCacheTelemetry(in *nodehttp.AttemptCacheTelemetry) *domain.AttemptCacheTelemetry {
	if in == nil {
		return nil
	}
	val := func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	}
	return &domain.AttemptCacheTelemetry{
		Hits:                val(in.Hits),
		Misses:              val(in.Misses),
		RemoteHits:          val(in.RemoteHits),
		RemoteMisses:        val(in.RemoteMisses),
		RemoteDownloadBytes: val(in.RemoteDownloadBytes),
		RemoteUploadBytes:   val(in.RemoteUploadBytes),
		RemoteLatencyMS:     val(in.RemoteLatencyMs),
	}
}

const maxCachePresignBatchItems = 64

func cachePolicyDisablesReuse(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

func (s *Service) resolveAttemptCacheStore(ctx context.Context, poolID string, profile *domain.ExecutionProfile) (*domain.CacheStore, error) {
	if profile != nil && cachePolicyDisablesReuse(profile.CachePolicy) {
		return nil, nil
	}
	cacheStoreID, err := s.resolveAttemptCacheStoreID(ctx, poolID, profile)
	if err != nil || cacheStoreID == "" {
		return nil, err
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindCacheStore, cacheStoreID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("nodeapi: load cache store %q: %w", cacheStoreID, err)
	}
	var store domain.CacheStore
	if err := json.Unmarshal(raw, &store); err != nil {
		return nil, fmt.Errorf("nodeapi: decode cache store %q: %w", cacheStoreID, err)
	}
	return &store, nil
}

func (s *Service) resolveAttemptCacheStoreID(ctx context.Context, poolID string, profile *domain.ExecutionProfile) (string, error) {
	if profile != nil && profile.CacheStoreID != nil && strings.TrimSpace(*profile.CacheStoreID) != "" {
		return strings.TrimSpace(*profile.CacheStoreID), nil
	}
	if strings.TrimSpace(poolID) == "" {
		return "", nil
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindPool, poolID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return "", nil
		}
		return "", fmt.Errorf("nodeapi: load pool %q: %w", poolID, err)
	}
	var pool domain.Pool
	if err := json.Unmarshal(raw, &pool); err != nil {
		return "", fmt.Errorf("nodeapi: decode pool %q: %w", poolID, err)
	}
	if pool.CacheStoreID == nil {
		return "", nil
	}
	return strings.TrimSpace(*pool.CacheStoreID), nil
}

func attemptCacheConfigFromStore(store *domain.CacheStore) *AttemptCacheConfig {
	if store == nil {
		return nil
	}
	return &AttemptCacheConfig{
		CacheStoreID:  store.ID,
		PresignTTLSec: store.PresignTTLSec,
		PartSizeBytes: store.PartSizeBytes,
		Mode:          "read_write",
	}
}

func validateCachePresignItems(items []CachePresignItem) error {
	if len(items) == 0 || len(items) > maxCachePresignBatchItems {
		return fmt.Errorf("%w: items must contain between 1 and %d entries", ErrUnprocessable, maxCachePresignBatchItems)
	}
	for i, item := range items {
		if err := storage.ValidateObjectPath(item.Key); err != nil {
			return fmt.Errorf("%w: items[%d].key: %w", ErrUnprocessable, i, err)
		}
		if item.Method != http.MethodGet && item.Method != http.MethodPut {
			return fmt.Errorf("%w: items[%d].method must be GET or PUT", ErrUnprocessable, i)
		}
		if item.SHA256 != "" && !isLowerHex64(item.SHA256) {
			return fmt.Errorf("%w: items[%d].sha256 must be 64 lowercase hex characters", ErrUnprocessable, i)
		}
		if item.SizeBytes != nil && *item.SizeBytes < 0 {
			return fmt.Errorf("%w: items[%d].size_bytes must be non-negative", ErrUnprocessable, i)
		}
	}
	return nil
}

func authorizeCachePresignBatch(store domain.CacheStore, scope storage.Scope, tenant string, items []CachePresignItem) error {
	guard, err := storage.NewGuard(storage.NamespacePolicy{
		Trusted:   store.NamespacePolicy.Trusted,
		Untrusted: store.NamespacePolicy.Untrusted,
	})
	if err != nil {
		return fmt.Errorf("%w: cache store namespace policy: %w", ErrUnprocessable, err)
	}
	for i, item := range items {
		resolved, err := guard.Resolve(scope, tenant, item.Key)
		if err != nil {
			return fmt.Errorf("%w: items[%d]: %w", ErrForbidden, i, err)
		}
		if err := guard.Authorize(scope, tenant, resolved); err != nil {
			return fmt.Errorf("%w: items[%d]: %w", ErrForbidden, i, err)
		}
	}
	return nil
}

func replayCachePresignBatch(rec redisstore.IdempotencyRecord) (CachePresignBatchResponse, int, []byte, error) {
	var out CachePresignBatchResponse
	if err := json.Unmarshal(rec.Body, &out); err != nil {
		return CachePresignBatchResponse{}, 0, nil, ErrConflict
	}
	return out, rec.StatusCode, rec.Body, nil
}

// PresignCacheBatch validates the live attempt lease and fencing token,
// resolves the effective trust-tier-scoped CacheStore, enforces storage.Guard
// prefix isolation on every requested key, and mints scoped presigned URLs.
func (s *credentialService) PresignCacheBatch(
	ctx context.Context,
	sysID, attemptID string,
	fence int64,
	items []CachePresignItem,
	idemKey string,
	rawBody []byte,
) (CachePresignBatchResponse, int, []byte, error) {
	if s.svc.deps.CachePresigner == nil {
		return CachePresignBatchResponse{}, 0, nil, ErrNotImplemented
	}
	if err := validateCachePresignItems(items); err != nil {
		return CachePresignBatchResponse{}, 0, nil, err
	}
	m := attemptMutation{scope: "cache-presign/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return CachePresignBatchResponse{}, rec.StatusCode, rec.Body, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return CachePresignBatchResponse{}, 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return replayCachePresignBatch(rec)
	}
	input, err := s.prepareCachePresignInput(ctx, attemptID, m.poolID, m.before.JobID, items)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	minted, err := s.svc.deps.CachePresigner.PresignCacheBatch(ctx, input)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, translatePresignErr(err)
	}
	resp := CachePresignBatchResponse{
		CacheStoreID: input.CacheStore.ID,
		Items:        minted,
	}
	body, err := json.Marshal(resp)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	return resp, http.StatusOK, body, nil
}

func (s *credentialService) prepareCachePresignInput(ctx context.Context, attemptID, poolID, jobID string, items []CachePresignItem) (CachePresignBatchInput, error) {
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, jobID, &job); err != nil {
		return CachePresignBatchInput{}, err
	}
	var profile *domain.ExecutionProfile
	if job.ProfileID != "" {
		var loaded domain.ExecutionProfile
		if err := s.svc.loadEntityJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &loaded); err != nil {
			return CachePresignBatchInput{}, err
		}
		profile = &loaded
	}
	if profile != nil && cachePolicyDisablesReuse(profile.CachePolicy) {
		return CachePresignBatchInput{}, fmt.Errorf("%w: remote cache disabled by cache_policy %q", ErrForbidden, profile.CachePolicy)
	}
	store, err := s.svc.resolveAttemptCacheStore(ctx, poolID, profile)
	if err != nil {
		return CachePresignBatchInput{}, err
	}
	if store == nil {
		return CachePresignBatchInput{}, fmt.Errorf("%w: no cache store bound for attempt %q", ErrNotFound, attemptID)
	}
	scope, err := storage.ScopeForTrustTier(job.TrustTier)
	if err != nil {
		return CachePresignBatchInput{}, fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	if err := authorizeCachePresignBatch(*store, scope, job.TenantID, items); err != nil {
		return CachePresignBatchInput{}, err
	}
	return CachePresignBatchInput{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		TrustTier:  job.TrustTier,
		CacheStore: *store,
		Items:      items,
	}, nil
}
