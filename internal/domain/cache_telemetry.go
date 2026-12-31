package domain

import "fmt"

// CacheTelemetry records per-attempt build cache hits, misses, and remote CAS
// transfer counters reported by chef-runner on attempt completion.
type CacheTelemetry struct {
	CacheHits           int64 `json:"cache_hits"`
	CacheMisses         int64 `json:"cache_misses"`
	RemoteHits          int64 `json:"remote_hits"`
	RemoteMisses        int64 `json:"remote_misses"`
	RemoteDownloadBytes int64 `json:"remote_download_bytes"`
	RemoteUploadBytes   int64 `json:"remote_upload_bytes"`
	RemoteTransferMs    int64 `json:"remote_transfer_ms"`
}

// Validate checks that all cache telemetry counters are non-negative and within
// the IEEE-754 safe integer range used by JSON APIs.
func (c CacheTelemetry) Validate() error {
	const maxSafe int64 = 1<<53 - 1
	fields := []struct {
		name string
		val  int64
	}{
		{"cache_hits", c.CacheHits},
		{"cache_misses", c.CacheMisses},
		{"remote_hits", c.RemoteHits},
		{"remote_misses", c.RemoteMisses},
		{"remote_download_bytes", c.RemoteDownloadBytes},
		{"remote_upload_bytes", c.RemoteUploadBytes},
		{"remote_transfer_ms", c.RemoteTransferMs},
	}
	for _, f := range fields {
		if f.val < 0 || f.val > maxSafe {
			return fmt.Errorf("cache_telemetry.%s must be between 0 and %d", f.name, maxSafe)
		}
	}
	if c.RemoteHits > c.CacheHits {
		return fmt.Errorf("cache_telemetry.remote_hits (%d) cannot exceed cache_hits (%d)", c.RemoteHits, c.CacheHits)
	}
	return nil
}

// HitRatioMicro returns the per-attempt cache hit ratio quantized into
// [0, 1_000_000] alongside ok=true when at least one cache lookup occurred.
func (c CacheTelemetry) HitRatioMicro() (int64, bool) {
	total := c.CacheHits + c.CacheMisses
	if total <= 0 {
		return 0, false
	}
	const microScale int64 = 1_000_000
	hits := min(max(0, c.CacheHits), total)
	return (hits * microScale) / total, true
}
