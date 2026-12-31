package nodeapi

import (
	"net/http"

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
	items := make([]CachePresignItem, len(body.Items))
	for i, item := range body.Items {
		sha := ""
		if item.Sha256 != nil {
			sha = *item.Sha256
		}
		items[i] = CachePresignItem{
			Key:       item.Key,
			Method:    string(item.Method),
			SHA256:    sha,
			SizeBytes: item.SizeBytes,
		}
	}
	_, status, out, err := t.svc.PresignCacheBatch(r.Context(), sub, attId, params.XFenceToken, items, params.IdempotencyKey, raw)
	if err != nil {
		writeProblem(w, err)
		return
	}
	writeRaw(w, status, out)
}
