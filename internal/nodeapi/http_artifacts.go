package nodeapi

import (
	"net/http"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
)

func (t *transport) PresignArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignArtifactParams) {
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
	var body nodehttp.PresignRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.PresignArtifact(r.Context(), sub, attId, params.XFenceToken, body.ArtifactPath, string(body.Method), params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) CommitArtifact(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.CommitArtifactParams) {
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
	var body nodehttp.CommitArtifactRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.CommitArtifact(r.Context(), sub, attId, params.XFenceToken, body.ArtifactPath, body.UploadId, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) PresignUpstreamArtifacts(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignUpstreamArtifactsParams) {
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
	var body nodehttp.UpstreamArtifactRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	_, status, out, err := t.svc.PresignUpstreamArtifacts(r.Context(), sub, attId, params.XFenceToken, UpstreamArtifactRequest{
		UpstreamJobID: body.UpstreamJobId,
		ArtifactPath:  body.ArtifactPath,
	}, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func (t *transport) PresignCacheBatch(w http.ResponseWriter, r *http.Request, attId string, params nodehttp.PresignCacheBatchParams) {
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
	var body nodehttp.CachePresignBatchRequest
	if err := decodeRaw(raw, &body); err != nil {
		writeProblem(w, err)
		return
	}
	items := make([]CachePresignItem, 0, len(body.Items))
	for _, it := range body.Items {
		item := CachePresignItem{
			Key:    it.Key,
			Method: string(it.Method),
		}
		if it.Sha256 != nil {
			item.SHA256 = *it.Sha256
		}
		if it.SizeBytes != nil {
			item.SizeBytes = *it.SizeBytes
			item.HasSizeBytes = true
		}
		items = append(items, item)
	}
	_, status, out, err := t.svc.PresignCacheBatch(r.Context(), sub, attId, params.XFenceToken, items, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}

func derefInt64(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

func parseCompletionCacheTelemetry(in *nodehttp.CacheTelemetry) (*domain.CacheTelemetry, error) {
	if in == nil {
		return nil, nil
	}
	tel := &domain.CacheTelemetry{
		CacheHits:           derefInt64(in.CacheHits),
		CacheMisses:         derefInt64(in.CacheMisses),
		RemoteHits:          derefInt64(in.RemoteHits),
		RemoteMisses:        derefInt64(in.RemoteMisses),
		RemoteDownloadBytes: derefInt64(in.RemoteDownloadBytes),
		RemoteUploadBytes:   derefInt64(in.RemoteUploadBytes),
		RemoteTransferMs:    derefInt64(in.RemoteTransferMs),
	}
	if err := tel.Validate(); err != nil {
		return nil, ErrUnprocessable
	}
	return tel, nil
}
