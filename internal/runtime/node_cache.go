package runtime

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
)

// AttemptCacheConfig mirrors the non-secret remote build cache metadata
// returned by GET /v1/node/attempts/{attId}/job.
type AttemptCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem is one object key and HTTP method requested from
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignItem struct {
	Key       string `json:"key"`
	Method    string `json:"method"`
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// CachePresignBatchRequest is the request body for
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignBatchRequest struct {
	Items []CachePresignItem `json:"items"`
}

// PresignedCacheItem is one scoped presigned URL returned by Plane 2.
type PresignedCacheItem struct {
	Key       string            `json:"key"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// CachePresignBatchResponse is the response body for
// POST /v1/node/attempts/{attId}/cache/presign.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// AttemptCachePresignPlane is the narrow Plane 2 surface used by the host-side
// GOCACHEPROG bridge to mint lease- and fence-validated batch cache URLs.
// *NodeClient implements it in production.
type AttemptCachePresignPlane interface {
	PresignCacheBatch(ctx context.Context, attemptID string, fenceToken int64, items []CachePresignItem) (CachePresignBatchResponse, error)
}

// PresignCacheBatch requests lease- and fence-validated batch presigned URLs
// for remote build cache objects without exposing CacheStore credentials.
func (c *NodeClient) PresignCacheBatch(ctx context.Context, attemptID string, fenceToken int64, items []CachePresignItem) (CachePresignBatchResponse, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return CachePresignBatchResponse{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return CachePresignBatchResponse{}, err
	}
	if len(items) == 0 {
		return CachePresignBatchResponse{}, errors.New("runtime: cache presign batch requires at least one item")
	}
	for _, item := range items {
		if strings.TrimSpace(item.Key) == "" || (item.Method != http.MethodGet && item.Method != http.MethodPut) {
			return CachePresignBatchResponse{}, errors.New("runtime: cache presign item requires key and GET or PUT method")
		}
	}
	var out CachePresignBatchResponse
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/presign", CachePresignBatchRequest{Items: items}, &out, http.StatusOK, &fenceToken); err != nil {
		return CachePresignBatchResponse{}, err
	}
	return out, nil
}
