package cachepresign

import (
	"context"
	"net/http"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// MutationRunner executes an idempotent, lease-fenced attempt mutation and
// returns the HTTP status code and serialized response body.
type MutationRunner func(
	ctx context.Context,
	scope, sysID, attemptID string,
	fence int64,
	idemKey string,
	rawBody []byte,
	exec func(poolID, jobID string) ([]byte, error),
) (int, []byte, error)

// Dispatcher wires Plane 2 cache-batch and keyed-cache HTTP endpoints to the
// underlying CachePresigner, KeyedCacheIndex, and entity store.
type Dispatcher struct {
	Presigner      CachePresigner
	Index          KeyedCacheIndex
	Entities       domain.EntityStore
	LoadEntityJSON func(context.Context, domain.EntityKind, string, any) error
	Now            func() time.Time
	TranslateErr   func(error) error
	Errors         ErrorSentinels
	NotImplemented error
	RunMutation    MutationRunner
}

func (d Dispatcher) Batch(ctx context.Context, sysID, attemptID string, fence int64, items []CachePresignItem, idemKey string, rawBody []byte) (CachePresignBatchResponse, int, []byte, error) {
	if d.Presigner == nil {
		return CachePresignBatchResponse{}, 0, nil, d.NotImplemented
	}
	if err := ValidateItems(items, d.Errors); err != nil {
		return CachePresignBatchResponse{}, 0, nil, err
	}
	var out CachePresignBatchResponse
	status, body, err := d.RunMutation(ctx, "cache-presign", sysID, attemptID, fence, idemKey, rawBody, func(poolID, jobID string) ([]byte, error) {
		resp, raw, err := ExecuteBatch(ctx, d.Presigner, d.Entities, d.LoadEntityJSON, attemptID, poolID, jobID, items, d.TranslateErr, d.Errors)
		if err != nil {
			return nil, err
		}
		out = resp
		return raw, nil
	})
	if err != nil {
		return CachePresignBatchResponse{}, status, body, err
	}
	if len(out.Items) == 0 && len(body) > 0 {
		return ReplayBatch(redisstore.IdempotencyRecord{StatusCode: status, Body: body}, d.Errors)
	}
	return out, status, body, nil
}

func (d Dispatcher) ResolveHTTP(ctx context.Context, sysID, attemptID string, fence int64, body nodehttp.KeyedCacheResolveRequest, idemKey string, rawBody []byte) (int, []byte, error) {
	var restoreKeys []string
	if body.RestoreKeys != nil {
		restoreKeys = *body.RestoreKeys
	}
	req := KeyedCacheResolveRequest{Key: body.Key, RestoreKeys: restoreKeys}
	if d.Presigner == nil {
		return 0, nil, d.NotImplemented
	}
	if err := ValidateKeyedResolveRequest(req, d.Errors); err != nil {
		return 0, nil, err
	}
	return d.RunMutation(ctx, "keyed-cache-resolve", sysID, attemptID, fence, idemKey, rawBody, func(poolID, jobID string) ([]byte, error) {
		_, raw, err := ResolveKeyedCache(ctx, d.Presigner, d.Index, d.Entities, d.LoadEntityJSON, attemptID, poolID, jobID, req, d.TranslateErr, d.Errors)
		return raw, err
	})
}

func (d Dispatcher) SaveHTTP(ctx context.Context, sysID, attemptID string, fence int64, body nodehttp.KeyedCacheSaveRequest, idemKey string, rawBody []byte) (int, []byte, error) {
	req := KeyedCacheSaveRequest{Key: body.Key, SHA256: body.Sha256, SizeBytes: body.SizeBytes}
	if d.Presigner == nil {
		return 0, nil, d.NotImplemented
	}
	if _, err := ValidateKeyedSaveRequest(req.Key, req.SHA256, req.SizeBytes, d.Errors); err != nil {
		return 0, nil, err
	}
	return d.RunMutation(ctx, "keyed-cache-save", sysID, attemptID, fence, idemKey, rawBody, func(poolID, jobID string) ([]byte, error) {
		_, raw, err := PresignKeyedCacheSave(ctx, d.Presigner, d.Entities, d.LoadEntityJSON, attemptID, poolID, jobID, req, d.TranslateErr, d.Errors)
		return raw, err
	})
}

func (d Dispatcher) CommitHTTP(ctx context.Context, sysID, attemptID string, fence int64, body nodehttp.KeyedCacheCommitRequest, idemKey string, rawBody []byte) (int, []byte, error) {
	req := KeyedCacheCommitRequest{Key: body.Key, SHA256: body.Sha256, SizeBytes: body.SizeBytes}
	if d.Presigner == nil {
		return 0, nil, d.NotImplemented
	}
	if _, err := ValidateKeyedSaveRequest(req.Key, req.SHA256, req.SizeBytes, d.Errors); err != nil {
		return 0, nil, err
	}
	return d.RunMutation(ctx, "keyed-cache-commit", sysID, attemptID, fence, idemKey, rawBody, func(poolID, jobID string) ([]byte, error) {
		_, raw, err := CommitKeyedCache(ctx, d.Index, d.Entities, d.LoadEntityJSON, d.Now(), attemptID, poolID, jobID, req, d.Errors)
		return raw, err
	})
}

// ReplayStatus returns http.StatusOK for freshly committed mutations.
const DefaultStatusOK = http.StatusOK
