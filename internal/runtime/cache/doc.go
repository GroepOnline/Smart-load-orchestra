// Package cache implements the host-local trust-tiered build and module cache
// manager (GOCACHE, GOMODCACHE, XDG_CACHE_HOME) with strict (TrustTier,
// SourceID) partitioning, per-tier disk quotas, and out-of-lock LRU eviction.
package cache
