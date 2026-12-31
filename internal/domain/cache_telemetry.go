package domain

// AttemptCacheTelemetry records per-attempt local and remote build cache
// outcomes reported by the runner upon attempt completion.
type AttemptCacheTelemetry struct {
	Hits                int64 `json:"hits"`
	Misses              int64 `json:"misses"`
	RemoteHits          int64 `json:"remote_hits"`
	RemoteMisses        int64 `json:"remote_misses"`
	RemoteDownloadBytes int64 `json:"remote_download_bytes"`
	RemoteUploadBytes   int64 `json:"remote_upload_bytes"`
	RemoteLatencyMS     int64 `json:"remote_latency_ms"`
}

// Validate enforces non-negative bounds on every counter in AttemptCacheTelemetry.
func (t *AttemptCacheTelemetry) Validate(kind EntityKind) error {
	if t == nil {
		return nil
	}
	for _, field := range []struct {
		name string
		val  int64
	}{
		{"cache_telemetry.hits", t.Hits},
		{"cache_telemetry.misses", t.Misses},
		{"cache_telemetry.remote_hits", t.RemoteHits},
		{"cache_telemetry.remote_misses", t.RemoteMisses},
		{"cache_telemetry.remote_download_bytes", t.RemoteDownloadBytes},
		{"cache_telemetry.remote_upload_bytes", t.RemoteUploadBytes},
		{"cache_telemetry.remote_latency_ms", t.RemoteLatencyMS},
	} {
		if err := checkNonNeg(kind, field.name, field.val); err != nil {
			return err
		}
	}
	return nil
}
