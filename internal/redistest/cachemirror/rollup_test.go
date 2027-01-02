package cachemirror

import "testing"

func TestApplyRollupDelta(t *testing.T) {
	h := map[string]string{}

	// No telemetry -> no changes.
	ApplyRollupDelta(h, "", `{"id":"att_1"}`)
	if len(h) != 0 {
		t.Fatalf("expected empty hash for attempt without telemetry, got %+v", h)
	}

	// Create with negative clamping.
	ApplyRollupDelta(h, "", `{"cache_telemetry":{"hits":6,"misses":-2,"remote_hits":3,"remote_misses":1,"remote_download_bytes":1024,"remote_upload_bytes":-5}}`)
	if h["sample_attempts"] != "1" || h["hits"] != "6" || h["misses"] != "" || h["remote_hits"] != "3" || h["remote_misses"] != "1" || h["remote_download_bytes"] != "1024" || h["remote_upload_bytes"] != "" {
		t.Fatalf("unexpected hash after create: %+v", h)
	}

	// Update deltas.
	oldRaw := `{"cache_telemetry":{"hits":6,"misses":-2,"remote_hits":3,"remote_misses":1,"remote_download_bytes":1024,"remote_upload_bytes":-5}}`
	newRaw := `{"cache_telemetry":{"hits":10,"misses":2,"remote_hits":1,"remote_misses":1,"remote_download_bytes":2048,"remote_upload_bytes":512}}`
	ApplyRollupDelta(h, oldRaw, newRaw)
	if h["sample_attempts"] != "1" || h["hits"] != "10" || h["misses"] != "2" || h["remote_hits"] != "1" || h["remote_misses"] != "1" || h["remote_download_bytes"] != "2048" || h["remote_upload_bytes"] != "512" {
		t.Fatalf("unexpected hash after update: %+v", h)
	}

	// Delete back to zero.
	ApplyRollupDelta(h, newRaw, "")
	for _, field := range []string{"sample_attempts", "hits", "misses", "remote_hits", "remote_misses", "remote_download_bytes", "remote_upload_bytes"} {
		if h[field] != "0" {
			t.Fatalf("field %q = %q after delete, want 0", field, h[field])
		}
	}
}
