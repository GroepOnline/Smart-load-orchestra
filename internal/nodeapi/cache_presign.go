package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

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
	var cacheStoreID string
	if profile != nil && profile.CacheStoreID != nil && strings.TrimSpace(*profile.CacheStoreID) != "" {
		cacheStoreID = strings.TrimSpace(*profile.CacheStoreID)
	} else if strings.TrimSpace(poolID) != "" {
		raw, _, err := s.deps.Entities.Load(ctx, domain.KindPool, poolID)
		if err != nil {
			if !errors.Is(err, redisstore.ErrNotFound) {
				return nil, fmt.Errorf("nodeapi: load pool %q: %w", poolID, err)
			}
		} else {
			var pool domain.Pool
			if err := json.Unmarshal(raw, &pool); err != nil {
				return nil, fmt.Errorf("nodeapi: decode pool %q: %w", poolID, err)
			}
			if pool.CacheStoreID != nil && strings.TrimSpace(*pool.CacheStoreID) != "" {
				cacheStoreID = strings.TrimSpace(*pool.CacheStoreID)
			}
		}
	}
	if cacheStoreID == "" {
		return nil, nil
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
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, m.before.JobID, &job); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	var profile *domain.ExecutionProfile
	if job.ProfileID != "" {
		var loaded domain.ExecutionProfile
		if err := s.svc.loadEntityJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &loaded); err != nil {
			if !errors.Is(err, ErrNotFound) {
				s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
				return CachePresignBatchResponse{}, 0, nil, err
			}
		} else {
			profile = &loaded
		}
	}
	if profile != nil && cachePolicyDisablesReuse(profile.CachePolicy) {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, fmt.Errorf("%w: remote cache disabled by cache_policy %q", ErrForbidden, profile.CachePolicy)
	}
	store, err := s.svc.resolveAttemptCacheStore(ctx, m.poolID, profile)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	if store == nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, fmt.Errorf("%w: no cache store bound for attempt %q", ErrNotFound, attemptID)
	}
	scope, err := storage.ScopeForTrustTier(job.TrustTier)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	if err := authorizeCachePresignBatch(*store, scope, job.TenantID, items); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	minted, err := s.svc.deps.CachePresigner.PresignCacheBatch(ctx, CachePresignBatchInput{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		TrustTier:  job.TrustTier,
		CacheStore: *store,
		Items:      items,
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, translatePresignErr(err)
	}
	resp := CachePresignBatchResponse{
		CacheStoreID: store.ID,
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
