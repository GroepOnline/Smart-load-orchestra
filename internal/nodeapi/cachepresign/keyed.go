package cachepresign

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

const (
	keyedCacheObjectPrefix = "keyed/v1/"
	keyedCacheObjectSuffix = ".tar.gz"
	maxKeyedRestoreKeys    = 16
)

// KeyedCacheMatchType identifies how a keyed cache resolve request matched.
type KeyedCacheMatchType string

const (
	KeyedCacheMatchExact  KeyedCacheMatchType = "exact"
	KeyedCacheMatchPrefix KeyedCacheMatchType = "prefix"
	KeyedCacheMatchMiss   KeyedCacheMatchType = "miss"
)

// KeyedCacheRecord holds committed metadata for one remote keyed cache archive
// scoped to (cacheStoreID, scope, tenant).
type KeyedCacheRecord struct {
	Key       string    `json:"key"`
	ObjectKey string    `json:"object_key"`
	SHA256    string    `json:"sha256"`
	SizeBytes int64     `json:"size_bytes"`
	CreatedAt time.Time `json:"created_at"`
}

// KeyedCacheIndex stores and queries committed keyed cache records within
// disjoint (cacheStoreID, scope, tenant) namespaces.
type KeyedCacheIndex interface {
	GetKeyedCache(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant, key string) (KeyedCacheRecord, bool, error)
	ListKeyedCacheByPrefix(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant, prefix string) ([]KeyedCacheRecord, error)
	PutKeyedCache(ctx context.Context, cacheStoreID string, scope storage.Scope, tenant string, rec KeyedCacheRecord) error
}

// KeyedCacheResolveRequest asks Plane 2 to resolve an exact key or ordered
// restore_keys prefix fallback and mint a read-only presigned GET URL on hit.
type KeyedCacheResolveRequest struct {
	Key         string   `json:"key"`
	RestoreKeys []string `json:"restore_keys,omitempty"`
}

// KeyedCacheResolveResponse reports the keyed-cache lookup outcome and, on hit,
// the presigned GET URL plus SHA-256 and size metadata.
type KeyedCacheResolveResponse struct {
	CacheStoreID string              `json:"cache_store_id"`
	Hit          bool                `json:"hit"`
	MatchType    KeyedCacheMatchType `json:"match_type"`
	MatchedKey   string              `json:"matched_key,omitempty"`
	ObjectKey    string              `json:"object_key,omitempty"`
	SHA256       string              `json:"sha256,omitempty"`
	SizeBytes    int64               `json:"size_bytes,omitempty"`
	URL          string              `json:"url,omitempty"`
	ExpiresAt    *time.Time          `json:"expires_at,omitempty"`
	Headers      map[string]string   `json:"headers,omitempty"`
}

// KeyedCacheSaveRequest asks Plane 2 to mint a presigned PUT URL for a keyed
// cache archive with bound SHA-256 and size metadata.
type KeyedCacheSaveRequest struct {
	Key       string `json:"key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// KeyedCacheSaveResponse carries the minted presigned PUT URL for a keyed cache archive.
type KeyedCacheSaveResponse struct {
	CacheStoreID string            `json:"cache_store_id"`
	Key          string            `json:"key"`
	ObjectKey    string            `json:"object_key"`
	URL          string            `json:"url"`
	ExpiresAt    time.Time         `json:"expires_at"`
	Headers      map[string]string `json:"headers,omitempty"`
}

// KeyedCacheCommitRequest records a completed keyed-cache PUT upload in the index.
type KeyedCacheCommitRequest struct {
	Key       string `json:"key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// KeyedCacheCommitResponse acknowledges a committed keyed-cache index record.
type KeyedCacheCommitResponse struct {
	CacheStoreID string    `json:"cache_store_id"`
	Key          string    `json:"key"`
	ObjectKey    string    `json:"object_key"`
	SHA256       string    `json:"sha256"`
	SizeBytes    int64     `json:"size_bytes"`
	RecordedAt   time.Time `json:"recorded_at"`
}

// KeyedCacheObjectKey maps a validated cache key to its Guard-relative object path.
func KeyedCacheObjectKey(key string) (string, error) {
	if err := domain.ValidateCacheKey(key); err != nil {
		return "", fmt.Errorf("invalid cache key: %w", err)
	}
	objKey := keyedCacheObjectPrefix + key + keyedCacheObjectSuffix
	if err := storage.ValidateObjectPath(objKey); err != nil {
		return "", fmt.Errorf("invalid cache object path: %w", err)
	}
	return objKey, nil
}

// ValidateKeyedResolveRequest validates key and restore_keys before resolution.
func ValidateKeyedResolveRequest(req KeyedCacheResolveRequest, errs ErrorSentinels) error {
	if _, err := KeyedCacheObjectKey(req.Key); err != nil {
		return fmt.Errorf("%w: key: %w", errs.Unprocessable, err)
	}
	if len(req.RestoreKeys) > maxKeyedRestoreKeys {
		return fmt.Errorf("%w: restore_keys exceeds %d entries", errs.Unprocessable, maxKeyedRestoreKeys)
	}
	for i, rk := range req.RestoreKeys {
		if err := domain.ValidateCacheKey(rk); err != nil {
			return fmt.Errorf("%w: restore_keys[%d]: %w", errs.Unprocessable, i, err)
		}
	}
	return nil
}

// ValidateKeyedSaveRequest validates key, sha256, and size_bytes for PUT/commit.
func ValidateKeyedSaveRequest(key, sha256Hex string, sizeBytes int64, errs ErrorSentinels) (string, error) {
	objKey, err := KeyedCacheObjectKey(key)
	if err != nil {
		return "", fmt.Errorf("%w: key: %w", errs.Unprocessable, err)
	}
	if !isLowerHex64(sha256Hex) {
		return "", fmt.Errorf("%w: sha256 must be 64 lowercase hex characters", errs.Unprocessable)
	}
	if sizeBytes < 0 {
		return "", fmt.Errorf("%w: size_bytes must be non-negative", errs.Unprocessable)
	}
	return objKey, nil
}

func selectNewestKeyedRecord(records []KeyedCacheRecord) (KeyedCacheRecord, bool) {
	if len(records) == 0 {
		return KeyedCacheRecord{}, false
	}
	best := records[0]
	for _, rec := range records[1:] {
		if rec.CreatedAt.After(best.CreatedAt) || (rec.CreatedAt.Equal(best.CreatedAt) && cmp.Compare(rec.Key, best.Key) < 0) {
			best = rec
		}
	}
	return best, true
}

func lookupKeyedRecord(ctx context.Context, index KeyedCacheIndex, cacheStoreID string, scope storage.Scope, tenant string, req KeyedCacheResolveRequest) (KeyedCacheRecord, KeyedCacheMatchType, error) {
	if index == nil {
		return KeyedCacheRecord{}, KeyedCacheMatchMiss, nil
	}
	if rec, ok, err := index.GetKeyedCache(ctx, cacheStoreID, scope, tenant, req.Key); err != nil {
		return KeyedCacheRecord{}, KeyedCacheMatchMiss, err
	} else if ok {
		return rec, KeyedCacheMatchExact, nil
	}
	for _, prefix := range req.RestoreKeys {
		candidates, err := index.ListKeyedCacheByPrefix(ctx, cacheStoreID, scope, tenant, prefix)
		if err != nil {
			return KeyedCacheRecord{}, KeyedCacheMatchMiss, err
		}
		if best, ok := selectNewestKeyedRecord(candidates); ok {
			return best, KeyedCacheMatchPrefix, nil
		}
	}
	return KeyedCacheRecord{}, KeyedCacheMatchMiss, nil
}

func loadAttemptCacheContext(
	ctx context.Context,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	attemptID, poolID, jobID string,
	errs ErrorSentinels,
) (domain.Job, domain.CacheStore, storage.Scope, error) {
	var job domain.Job
	if err := loadJSON(ctx, domain.KindJob, jobID, &job); err != nil {
		return domain.Job{}, domain.CacheStore{}, "", err
	}
	var profile *domain.ExecutionProfile
	if job.ProfileID != "" {
		var loaded domain.ExecutionProfile
		if err := loadJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &loaded); err != nil {
			return domain.Job{}, domain.CacheStore{}, "", err
		}
		profile = &loaded
	}
	if profile != nil && PolicyDisablesReuse(profile.CachePolicy) {
		return domain.Job{}, domain.CacheStore{}, "", fmt.Errorf("%w: remote cache disabled by cache_policy %q", errs.Forbidden, profile.CachePolicy)
	}
	store, err := ResolveAttemptCacheStore(ctx, entities, poolID, profile)
	if err != nil {
		return domain.Job{}, domain.CacheStore{}, "", err
	}
	if store == nil {
		return domain.Job{}, domain.CacheStore{}, "", fmt.Errorf("%w: no cache store bound for attempt %q", errs.NotFound, attemptID)
	}
	scope, err := storage.ScopeForTrustTier(job.TrustTier)
	if err != nil {
		return domain.Job{}, domain.CacheStore{}, "", fmt.Errorf("%w: %w", errs.Unprocessable, err)
	}
	return job, *store, scope, nil
}

// ResolveKeyedCache resolves an exact key or ordered restore_keys prefix
// within (scope, tenant) and mints a read-only presigned GET URL on hit.
func ResolveKeyedCache(
	ctx context.Context,
	presigner CachePresigner,
	index KeyedCacheIndex,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	attemptID, poolID, jobID string,
	req KeyedCacheResolveRequest,
	translateErr func(error) error,
	errs ErrorSentinels,
) (KeyedCacheResolveResponse, []byte, error) {
	if err := ValidateKeyedResolveRequest(req, errs); err != nil {
		return KeyedCacheResolveResponse{}, nil, err
	}
	job, store, scope, err := loadAttemptCacheContext(ctx, entities, loadJSON, attemptID, poolID, jobID, errs)
	if err != nil {
		return KeyedCacheResolveResponse{}, nil, err
	}
	rec, matchType, err := lookupKeyedRecord(ctx, index, store.ID, scope, job.TenantID, req)
	if err != nil {
		return KeyedCacheResolveResponse{}, nil, err
	}
	if matchType == KeyedCacheMatchMiss {
		resp := KeyedCacheResolveResponse{
			CacheStoreID: store.ID,
			Hit:          false,
			MatchType:    KeyedCacheMatchMiss,
		}
		body, err := json.Marshal(resp)
		return resp, body, err
	}
	items := []CachePresignItem{{Key: rec.ObjectKey, Method: http.MethodGet}}
	if err := AuthorizeBatch(store, scope, job.TenantID, items, errs); err != nil {
		return KeyedCacheResolveResponse{}, nil, err
	}
	minted, err := presigner.PresignCacheBatch(ctx, CachePresignBatchInput{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		TrustTier:  job.TrustTier,
		CacheStore: store,
		Items:      items,
	})
	if err != nil {
		return KeyedCacheResolveResponse{}, nil, translateErr(err)
	}
	if len(minted) != 1 {
		return KeyedCacheResolveResponse{}, nil, fmt.Errorf("cachepresign: expected 1 presigned item, got %d", len(minted))
	}
	exp := minted[0].ExpiresAt.UTC()
	resp := KeyedCacheResolveResponse{
		CacheStoreID: store.ID,
		Hit:          true,
		MatchType:    matchType,
		MatchedKey:   rec.Key,
		ObjectKey:    rec.ObjectKey,
		SHA256:       rec.SHA256,
		SizeBytes:    rec.SizeBytes,
		URL:          minted[0].URL,
		ExpiresAt:    &exp,
		Headers:      minted[0].Headers,
	}
	body, err := json.Marshal(resp)
	return resp, body, err
}

// PresignKeyedCacheSave validates and authorizes a PUT request for a keyed
// cache archive (rejecting storage.ScopeUntrusted with Forbidden) and mints a
// time-bounded presigned PUT URL bound to SHA-256 and size metadata.
func PresignKeyedCacheSave(
	ctx context.Context,
	presigner CachePresigner,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	attemptID, poolID, jobID string,
	req KeyedCacheSaveRequest,
	translateErr func(error) error,
	errs ErrorSentinels,
) (KeyedCacheSaveResponse, []byte, error) {
	objKey, err := ValidateKeyedSaveRequest(req.Key, req.SHA256, req.SizeBytes, errs)
	if err != nil {
		return KeyedCacheSaveResponse{}, nil, err
	}
	size := req.SizeBytes
	items := []CachePresignItem{{
		Key:       objKey,
		Method:    http.MethodPut,
		SHA256:    req.SHA256,
		SizeBytes: &size,
	}}
	input, err := PrepareInput(ctx, entities, loadJSON, attemptID, poolID, jobID, items, errs)
	if err != nil {
		return KeyedCacheSaveResponse{}, nil, err
	}
	minted, err := presigner.PresignCacheBatch(ctx, input)
	if err != nil {
		return KeyedCacheSaveResponse{}, nil, translateErr(err)
	}
	if len(minted) != 1 {
		return KeyedCacheSaveResponse{}, nil, fmt.Errorf("cachepresign: expected 1 presigned item, got %d", len(minted))
	}
	resp := KeyedCacheSaveResponse{
		CacheStoreID: input.CacheStore.ID,
		Key:          req.Key,
		ObjectKey:    objKey,
		URL:          minted[0].URL,
		ExpiresAt:    minted[0].ExpiresAt.UTC(),
		Headers:      minted[0].Headers,
	}
	body, err := json.Marshal(resp)
	return resp, body, err
}

// CommitKeyedCache authorizes PUT access and records the uploaded keyed-cache
// archive metadata in KeyedCacheIndex.
func CommitKeyedCache(
	ctx context.Context,
	index KeyedCacheIndex,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	now time.Time,
	attemptID, poolID, jobID string,
	req KeyedCacheCommitRequest,
	errs ErrorSentinels,
) (KeyedCacheCommitResponse, []byte, error) {
	objKey, err := ValidateKeyedSaveRequest(req.Key, req.SHA256, req.SizeBytes, errs)
	if err != nil {
		return KeyedCacheCommitResponse{}, nil, err
	}
	size := req.SizeBytes
	items := []CachePresignItem{{
		Key:       objKey,
		Method:    http.MethodPut,
		SHA256:    req.SHA256,
		SizeBytes: &size,
	}}
	input, err := PrepareInput(ctx, entities, loadJSON, attemptID, poolID, jobID, items, errs)
	if err != nil {
		return KeyedCacheCommitResponse{}, nil, err
	}
	scope, err := storage.ScopeForTrustTier(input.TrustTier)
	if err != nil {
		return KeyedCacheCommitResponse{}, nil, fmt.Errorf("%w: %w", errs.Unprocessable, err)
	}
	recordedAt := now.UTC()
	if index != nil {
		if err := index.PutKeyedCache(ctx, input.CacheStore.ID, scope, input.TenantID, KeyedCacheRecord{
			Key:       req.Key,
			ObjectKey: objKey,
			SHA256:    req.SHA256,
			SizeBytes: req.SizeBytes,
			CreatedAt: recordedAt,
		}); err != nil {
			return KeyedCacheCommitResponse{}, nil, err
		}
	}
	resp := KeyedCacheCommitResponse{
		CacheStoreID: input.CacheStore.ID,
		Key:          req.Key,
		ObjectKey:    objKey,
		SHA256:       req.SHA256,
		SizeBytes:    req.SizeBytes,
		RecordedAt:   recordedAt,
	}
	body, err := json.Marshal(resp)
	return resp, body, err
}
