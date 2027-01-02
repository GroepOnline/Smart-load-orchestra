package nodeapi

import (
	"context"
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
	KeyedCacheIndex             = cachepresign.KeyedCacheIndex
)

var (
	NewStorageCachePresigner = cachepresign.NewStorageCachePresigner
	cachePresignErrors       = cachepresign.ErrorSentinels{Unprocessable: ErrUnprocessable, Forbidden: ErrForbidden, NotFound: ErrNotFound, Conflict: ErrConflict}
)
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
	if status, out, err := fn(sub, raw); err != nil {
		writeProblem(w, err)
	} else {
		writeRaw(w, status, out)
	}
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
func (t *transport) PresignArtifact(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.PresignArtifactParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.PresignRequest) (int, []byte, error) {
		_, s, o, e := t.svc.PresignArtifact(r.Context(), sub, attId, p.XFenceToken, b.ArtifactPath, string(b.Method), p.IdempotencyKey, raw)
		return s, o, e
	})
}
func (t *transport) CommitArtifact(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.CommitArtifactParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.CommitArtifactRequest) (int, []byte, error) {
		_, s, o, e := t.svc.CommitArtifact(r.Context(), sub, attId, p.XFenceToken, b.ArtifactPath, b.UploadId, p.IdempotencyKey, raw)
		return s, o, e
	})
}
func (t *transport) PresignUpstreamArtifacts(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.PresignUpstreamArtifactsParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.UpstreamArtifactRequest) (int, []byte, error) {
		_, s, o, e := t.svc.PresignUpstreamArtifacts(r.Context(), sub, attId, p.XFenceToken, UpstreamArtifactRequest{UpstreamJobID: b.UpstreamJobId, ArtifactPath: b.ArtifactPath}, p.IdempotencyKey, raw)
		return s, o, e
	})
}
func (t *transport) PresignCacheBatch(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.PresignCacheBatchParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.CachePresignBatchRequest) (int, []byte, error) {
		_, s, o, e := t.svc.PresignCacheBatch(r.Context(), sub, attId, p.XFenceToken, cachepresign.ItemsFromHTTP(b.Items), p.IdempotencyKey, raw)
		return s, o, e
	})
}
func (t *transport) ResolveKeyedCache(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.ResolveKeyedCacheParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.KeyedCacheResolveRequest) (int, []byte, error) {
		return t.svc.cacheDispatcher().ResolveHTTP(r.Context(), sub, attId, p.XFenceToken, b, p.IdempotencyKey, raw)
	})
}
func (t *transport) SaveKeyedCache(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.SaveKeyedCacheParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.KeyedCacheSaveRequest) (int, []byte, error) {
		return t.svc.cacheDispatcher().SaveHTTP(r.Context(), sub, attId, p.XFenceToken, b, p.IdempotencyKey, raw)
	})
}
func (t *transport) CommitKeyedCache(w http.ResponseWriter, r *http.Request, attId string, p nodehttp.CommitKeyedCacheParams) {
	serveAuthJSON(t, w, r, func(sub string, raw []byte, b nodehttp.KeyedCacheCommitRequest) (int, []byte, error) {
		return t.svc.cacheDispatcher().CommitHTTP(r.Context(), sub, attId, p.XFenceToken, b, p.IdempotencyKey, raw)
	})
}

func (s *credentialService) cacheDispatcher() cachepresign.Dispatcher {
	idx := s.svc.deps.KeyedCacheIndex
	if idx == nil {
		idx = cachepresign.NewRedisKeyedCacheIndex(s.svc.deps.Slots)
	}
	return cachepresign.Dispatcher{Presigner: s.svc.deps.CachePresigner, Index: idx, Entities: s.svc.deps.Entities, LoadEntityJSON: s.svc.loadEntityJSON, Now: s.svc.deps.Clock.Now, TranslateErr: translatePresignErr, Errors: cachePresignErrors, NotImplemented: ErrNotImplemented, RunMutation: s.runCacheMutation}
}
func (s *credentialService) runCacheMutation(ctx context.Context, scope, sysID, attemptID string, fence int64, idemKey string, rawBody []byte, exec func(poolID, jobID string) ([]byte, error)) (int, []byte, error) {
	m := attemptMutation{scope: scope + "/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return rec.StatusCode, rec.Body, err
	}
	if err := s.svc.validateLiveAttemptLease(m.before, sysID, fence); err != nil {
		if rec.Outcome != redisstore.IdemReplay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return 0, nil, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		return rec.StatusCode, rec.Body, nil
	}
	body, err := exec(m.poolID, m.before.JobID)
	if err == nil {
		err = s.svc.commitIdem(ctx, m.scope, m.key, m.raw, http.StatusOK, body)
	}
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return 0, nil, err
	}
	return http.StatusOK, body, nil
}
func (s *credentialService) PresignCacheBatch(ctx context.Context, sysID, attemptID string, fence int64, items []CachePresignItem, idemKey string, rawBody []byte) (CachePresignBatchResponse, int, []byte, error) {
	return s.cacheDispatcher().Batch(ctx, sysID, attemptID, fence, items, idemKey, rawBody)
}
