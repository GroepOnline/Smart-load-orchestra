package runtime

import "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"

// LocalCacheConfig configures the host-local trust-tiered cache manager.
type LocalCacheConfig = cache.LocalCacheConfig

// LocalCacheManager manages persistent host-local GOCACHE, GOMODCACHE, and
// XDG_CACHE_HOME directories partitioned strictly by TrustTier and SourceID.
type LocalCacheManager = cache.LocalCacheManager

// CacheLease binds one attempt to its cache directories and isolation metadata.
type CacheLease = cache.CacheLease

// NewLocalCacheManager validates cfg and returns a trust-tiered cache manager.
func NewLocalCacheManager(cfg LocalCacheConfig) (*LocalCacheManager, error) {
	if cfg.RemoveDirFn == nil {
		cfg.RemoveDirFn = removeAllWritable
	}
	return cache.NewLocalCacheManager(cfg)
}
