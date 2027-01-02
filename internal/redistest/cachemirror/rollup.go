package cachemirror

import (
	"encoding/json"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type rollupCounters struct {
	sampleAttempts      int64
	hits                int64
	misses              int64
	remoteHits          int64
	remoteMisses        int64
	remoteDownloadBytes int64
	remoteUploadBytes   int64
}

func extractRollupCounters(raw string) rollupCounters {
	if raw == "" {
		return rollupCounters{}
	}
	var decoded struct {
		CacheTelemetry *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	}
	if json.Unmarshal([]byte(raw), &decoded) != nil || decoded.CacheTelemetry == nil {
		return rollupCounters{}
	}
	ct := decoded.CacheTelemetry
	return rollupCounters{
		sampleAttempts:      1,
		hits:                max(ct.Hits, 0),
		misses:              max(ct.Misses, 0),
		remoteHits:          max(ct.RemoteHits, 0),
		remoteMisses:        max(ct.RemoteMisses, 0),
		remoteDownloadBytes: max(ct.RemoteDownloadBytes, 0),
		remoteUploadBytes:   max(ct.RemoteUploadBytes, 0),
	}
}

func applyHashDelta(h map[string]string, field string, delta int64) {
	if delta == 0 {
		return
	}
	var cur int64
	if raw, ok := h[field]; ok && raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			cur = parsed
		}
	}
	h[field] = strconv.FormatInt(cur+delta, 10)
}

// ApplyRollupDelta applies the clamped cache_telemetry counter delta between
// oldRaw and newRaw onto the mirrored rollup hash h.
func ApplyRollupDelta(h map[string]string, oldRaw, newRaw string) {
	oldC := extractRollupCounters(oldRaw)
	newC := extractRollupCounters(newRaw)
	applyHashDelta(h, "sample_attempts", newC.sampleAttempts-oldC.sampleAttempts)
	applyHashDelta(h, "hits", newC.hits-oldC.hits)
	applyHashDelta(h, "misses", newC.misses-oldC.misses)
	applyHashDelta(h, "remote_hits", newC.remoteHits-oldC.remoteHits)
	applyHashDelta(h, "remote_misses", newC.remoteMisses-oldC.remoteMisses)
	applyHashDelta(h, "remote_download_bytes", newC.remoteDownloadBytes-oldC.remoteDownloadBytes)
	applyHashDelta(h, "remote_upload_bytes", newC.remoteUploadBytes-oldC.remoteUploadBytes)
}
