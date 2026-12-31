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
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

const (
	remoteCacheModeGoCacheProg = "gocacheprog"
	maxCachePresignBatchItems  = 64
)

// RemoteCacheConfig carries non-secret resolved CacheStore metadata returned to
// chef-runner in AttemptJob when remote caching is enabled.
type RemoteCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem describes one relative CAS key and HTTP method in a batch
// cache presign request.
type CachePresignItem struct {
	Key          string `json:"key"`
	Method       string `json:"method"`
	SHA256       string `json:"sha256,omitempty"`
	SizeBytes    int64  `json:"size_bytes,omitempty"`
	HasSizeBytes bool   `json:"-"`
}

// CachePresignBatchRequest carries the validated attempt, job, and resolved
// CacheStore context for minting a batch of scoped cache presigned URLs.
type CachePresignBatchRequest struct {
	AttemptID  string
	JobID      string
	TenantID   string
	TrustTier  string
	CacheStore domain.CacheStore
	Items      []CachePresignItem
}

// PresignedCacheItem carries one Guard-scoped presigned cache URL.
type PresignedCacheItem struct {
	Key        string            `json:"key"`
	Method     string            `json:"method"`
	URL        string            `json:"url"`
	ExpiresAt  time.Time         `json:"expires_at"`
	Headers    map[string]string `json:"headers,omitempty"`
	StorageKey string            `json:"-"`
}

// CachePresignBatchResponse is the wire response for PresignCacheBatch.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// CachePresigner mints tenant- and trust-tier-scoped presigned cache URLs for a
// resolved CacheStore.
type CachePresigner interface {
	PresignCacheBatch(ctx context.Context, req CachePresignBatchRequest) ([]PresignedCacheItem, error)
}

func cachePolicyDisablesReuse(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

func remoteCacheFromStore(store *domain.CacheStore) *RemoteCacheConfig {
	if store == nil {
		return nil
	}
	return &RemoteCacheConfig{
		CacheStoreID:  store.ID,
		PresignTTLSec: store.PresignTTLSec,
		PartSizeBytes: store.PartSizeBytes,
		Mode:          remoteCacheModeGoCacheProg,
	}
}

func (s *attemptQueryService) resolveAttemptCacheStore(
	ctx context.Context,
	job domain.Job,
	poolID string,
	cachePolicy string,
	profileCacheStoreID *string,
) (*domain.CacheStore, error) {
	if cachePolicyDisablesReuse(cachePolicy) {
		return nil, nil
	}
	cacheStoreID := ""
	if profileCacheStoreID != nil && strings.TrimSpace(*profileCacheStoreID) != "" {
		cacheStoreID = strings.TrimSpace(*profileCacheStoreID)
	}
	if cacheStoreID == "" {
		targetPoolID := strings.TrimSpace(job.PoolID)
		if targetPoolID == "" {
			targetPoolID = strings.TrimSpace(poolID)
		}
		if targetPoolID != "" {
			raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindPool, targetPoolID)
			if err != nil {
				if !errors.Is(err, redisstore.ErrNotFound) {
					return nil, fmt.Errorf("nodeapi: load pool %q: %w", targetPoolID, err)
				}
			} else {
				var pool domain.Pool
				if err := json.Unmarshal(raw, &pool); err != nil {
					return nil, fmt.Errorf("nodeapi: decode pool %q: %w", targetPoolID, err)
				}
				if pool.CacheStoreID != nil {
					cacheStoreID = strings.TrimSpace(*pool.CacheStoreID)
				}
			}
		}
	}
	if cacheStoreID == "" {
		return nil, nil
	}
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindCacheStore, cacheStoreID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: cache store %q", ErrNotFound, cacheStoreID)
		}
		return nil, fmt.Errorf("nodeapi: load cache store %q: %w", cacheStoreID, err)
	}
	var store domain.CacheStore
	if err := json.Unmarshal(raw, &store); err != nil {
		return nil, fmt.Errorf("nodeapi: decode cache store %q: %w", cacheStoreID, err)
	}
	return &store, nil
}

func validateCachePresignItems(items []CachePresignItem) error {
	if len(items) == 0 || len(items) > maxCachePresignBatchItems {
		return fmt.Errorf("%w: items must contain between 1 and %d entries", ErrUnprocessable, maxCachePresignBatchItems)
	}
	for i, item := range items {
		if item.Method != http.MethodGet && item.Method != http.MethodPut {
			return fmt.Errorf("%w: items[%d].method must be GET or PUT", ErrUnprocessable, i)
		}
		if err := storage.ValidateObjectPath(item.Key); err != nil {
			return fmt.Errorf("%w: items[%d].key: %w", ErrUnprocessable, i, err)
		}
		if item.HasSizeBytes && item.SizeBytes < 0 {
			return fmt.Errorf("%w: items[%d].size_bytes must be non-negative", ErrUnprocessable, i)
		}
		if item.SHA256 != "" && len(item.SHA256) != 64 {
			return fmt.Errorf("%w: items[%d].sha256 must be 64 hex characters", ErrUnprocessable, i)
		}
	}
	return nil
}

// PresignCacheBatch validates the live attempt lease and fencing token,
// resolves the attempt's effective CacheStore with profile-over-pool
// precedence, and mints trust-tier- and tenant-scoped presigned GET/PUT URLs.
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
		var replayed CachePresignBatchResponse
		if err := json.Unmarshal(rec.Body, &replayed); err != nil {
			return CachePresignBatchResponse{}, 0, nil, fmt.Errorf("nodeapi: decode replayed cache presign: %w", err)
		}
		return replayed, rec.StatusCode, rec.Body, nil
	}
	var job domain.Job
	if err := s.svc.loadEntityJSON(ctx, domain.KindJob, m.before.JobID, &job); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	cacheStore, err := s.resolveJobCacheStoreForPresign(ctx, job, m.poolID)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	signed, err := s.svc.deps.CachePresigner.PresignCacheBatch(ctx, CachePresignBatchRequest{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		TrustTier:  job.TrustTier,
		CacheStore: *cacheStore,
		Items:      items,
	})
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, translatePresignErr(err)
	}
	resp := CachePresignBatchResponse{
		CacheStoreID: cacheStore.ID,
		Items:        signed,
	}
	body, err := json.Marshal(resp)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return CachePresignBatchResponse{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body); err != nil {
		return CachePresignBatchResponse{}, 0, nil, err
	}
	return resp, http.StatusOK, body, nil
}

func (s *credentialService) resolveJobCacheStoreForPresign(ctx context.Context, job domain.Job, poolID string) (*domain.CacheStore, error) {
	var cachePolicy string
	var profileCacheStoreID *string
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		if !errors.Is(err, redisstore.ErrNotFound) {
			return nil, fmt.Errorf("nodeapi: load execution profile %q: %w", job.ProfileID, err)
		}
	} else {
		var profile domain.ExecutionProfile
		if err := json.Unmarshal(raw, &profile); err != nil {
			return nil, fmt.Errorf("nodeapi: decode execution profile %q: %w", job.ProfileID, err)
		}
		cachePolicy = profile.CachePolicy
		profileCacheStoreID = profile.CacheStoreID
	}
	if cachePolicyDisablesReuse(cachePolicy) {
		return nil, fmt.Errorf("%w: remote cache is disabled by cache_policy %q", ErrConflict, cachePolicy)
	}
	store, err := s.svc.resolveAttemptCacheStore(ctx, job, poolID, cachePolicy, profileCacheStoreID)
	if err != nil {
		return nil, err
	}
	if store == nil {
		return nil, fmt.Errorf("%w: no cache_store_id configured for attempt job", ErrNotFound)
	}
	return store, nil
}
