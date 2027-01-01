package runtime

import (
	"context"
	"io"
	"net/http"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cacheprog"
)

// Type aliases re-export host-local cache and GOCACHEPROG bridge surfaces.
type (
	LocalCacheConfig          = cache.LocalCacheConfig
	LocalCacheManager         = cache.LocalCacheManager
	CacheLease                = cache.CacheLease
	AttemptCacheConfig        = cacheprog.AttemptCacheConfig
	CachePresignItem          = cacheprog.CachePresignItem
	CachePresignBatchRequest  = cacheprog.CachePresignBatchRequest
	PresignedCacheItem        = cacheprog.PresignedCacheItem
	CachePresignBatchResponse = cacheprog.CachePresignBatchResponse
	AttemptCachePresignPlane  = cacheprog.AttemptCachePresignPlane
	RemoteCacheBridgeConfig   = cacheprog.RemoteCacheBridgeConfig
	RemoteCacheBridge         = cacheprog.RemoteCacheBridge
)

// NewLocalCacheManager validates cfg and returns a trust-tiered cache manager.
func NewLocalCacheManager(cfg LocalCacheConfig) (*LocalCacheManager, error) {
	if cfg.RemoveDirFn == nil {
		cfg.RemoveDirFn = removeAllWritable
	}
	return cache.NewLocalCacheManager(cfg)
}

// StartRemoteCacheBridge starts a host-side GOCACHEPROG Unix domain socket bridge.
func StartRemoteCacheBridge(ctx context.Context, cfg RemoteCacheBridgeConfig) (*RemoteCacheBridge, error) {
	return cacheprog.StartRemoteCacheBridge(ctx, cfg)
}

// RunCacheProgCommand parses `chef-runner cacheprog --socket <path>`.
func RunCacheProgCommand(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return cacheprog.RunCacheProgCommand(args, stdin, stdout, stderr)
}

// RunCacheProgClient connects to the host-side RemoteCacheBridge Unix socket.
func RunCacheProgClient(socketPath string, stdin io.Reader, stdout io.Writer) error {
	return cacheprog.RunCacheProgClient(socketPath, stdin, stdout)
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
	if err := cacheprog.ValidatePresignBatch(items); err != nil {
		return CachePresignBatchResponse{}, err
	}
	var out CachePresignBatchResponse
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/presign", CachePresignBatchRequest{Items: items}, &out, http.StatusOK, &fenceToken); err != nil {
		return CachePresignBatchResponse{}, err
	}
	return out, nil
}
