package nodeapi

import (
	"context"
	"io"
	"net/http"

	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type (
	AttemptCacheConfig          = cachepresign.AttemptCacheConfig
	CachePresignItem            = cachepresign.CachePresignItem
	PresignedCacheItem          = cachepresign.PresignedCacheItem
	CachePresignBatchResponse   = cachepresign.CachePresignBatchResponse
	CachePresignBatchInput      = cachepresign.CachePresignBatchInput
	CachePresigner              = cachepresign.CachePresigner
	StorageCachePresignerConfig = cachepresign.StorageCachePresignerConfig
)

// NewStorageCachePresigner builds a CachePresigner backed by storage.CachePresignerFactory.
func NewStorageCachePresigner(cfg StorageCachePresignerConfig) (CachePresigner, io.Closer, error) {
	return cachepresign.NewStorageCachePresigner(cfg)
}

var cachePresignErrors = cachepresign.ErrorSentinels{
	Unprocessable: ErrUnprocessable,
	Forbidden:     ErrForbidden,
	NotFound:      ErrNotFound,
	Conflict:      ErrConflict,
}

func serveAuthRaw(t *transport, w http.ResponseWriter, r *http.Request, fn func(sub string, raw []byte) (int, []byte, error)) {
	sub, err := principalSubject(r)
	if err != nil {
		writeProblem(w, err)
		return
	}
	raw, err := readBody(r, t.svc.MaxBodyBytes())
	if err != nil {
		writeProblem(w, err)
		return
	}
	status, out, err := fn(sub, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func serveAuthJSON[T any](t *transport, w http.ResponseWriter, r *http.Request, fn func(sub string, raw []byte, body T) (int, []byte, error)) {
	serveAuthRaw(t, w, r, func(sub string, raw []byte) (int, []byte, error) {
		var body T
		if err := decodeRaw(raw, &body); err != nil {
			return 0, nil, err
		}
		return fn(sub, raw, body)
	})
}

func (t *transport) PresignArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignArtifactParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, body nodehttp.PresignRequest) (int, []byte, error) {
		_, status, out, err := t.svc.PresignArtifact(r.Context(), sub, attId, params.XFenceToken, body.ArtifactPath, string(body.Method), params.IdempotencyKey, raw)
		return status, out, err
	})
}

func (t *transport) CommitArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.CommitArtifactParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, body nodehttp.CommitArtifactRequest) (int, []byte, error) {
		_, status, out, err := t.svc.CommitArtifact(r.Context(), sub, attId, params.XFenceToken, body.ArtifactPath, body.UploadId, params.IdempotencyKey, raw)
		return status, out, err
	})
}

func (t *transport) PresignUpstreamArtifacts(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignUpstreamArtifactsParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, body nodehttp.UpstreamArtifactRequest) (int, []byte, error) {
		_, status, out, err := t.svc.PresignUpstreamArtifacts(r.Context(), sub, attId, params.XFenceToken, UpstreamArtifactRequest{
			UpstreamJobID: body.UpstreamJobId,
			ArtifactPath:  body.ArtifactPath,
		}, params.IdempotencyKey, raw)
		return status, out, err
	})
}

func (t *transport) PresignCacheBatch(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignCacheBatchParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, body nodehttp.CachePresignBatchRequest) (int, []byte, error) {
		_, status, out, err := t.svc.PresignCacheBatch(r.Context(), sub, attId, params.XFenceToken, cachepresign.ItemsFromHTTP(body.Items), params.IdempotencyKey, raw)
		return status, out, err
	})
}

// PresignCacheBatch validates the live attempt lease and fencing token,
// resolves the effective trust-tier-scoped CacheStore, enforces storage.Guard
// prefix isolation on every requested key, and mints scoped presigned URLs.
func (s *credentialService) PresignCacheBatch(ctx context.Context, sysID, attemptID string, fence int64, items []CachePresignItem, idemKey string, rawBody []byte) (CachePresignBatchResponse, int, []byte, error) {
	if s.svc.deps.CachePresigner == nil {
		return CachePresignBatchResponse{}, 0, nil, ErrNotImplemented
	}
	if err := cachepresign.ValidateItems(items, cachePresignErrors); err != nil {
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
		return cachepresign.ReplayBatch(rec, cachePresignErrors)
	}
	resp, body, err := cachepresign.ExecuteBatch(ctx, s.svc.deps.CachePresigner, s.svc.deps.Entities, s.svc.loadEntityJSON, attemptID, m.poolID, m.before.JobID, items, translatePresignErr, cachePresignErrors)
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
