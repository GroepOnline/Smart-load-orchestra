package domain

import (
	"testing"
	"time"
)

func TestPoolAndProfileCacheStoreIDValidation(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	validID := DeterministicEntityID(KindCacheStore, "cache-store-1")
	badID := DeterministicEntityID(KindPool, "wrong-prefix")

	pool := Pool{
		Envelope:     Envelope{ID: DeterministicEntityID(KindPool, "p1"), SchemaVersion: SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:         "build-pool",
		Tiers:        []PoolTier{{Tier: 1, Placement: "spread"}},
		CacheStoreID: &validID,
	}
	if err := pool.Validate(); err != nil {
		t.Fatalf("valid pool cache_store_id rejected: %v", err)
	}
	pool.CacheStoreID = &badID
	if err := pool.Validate(); err == nil {
		t.Fatalf("expected invalid pool cache_store_id prefix to fail validation")
	}

	profile := ExecutionProfile{
		Envelope:                Envelope{ID: DeterministicEntityID(KindExecutionProfile, "ep1"), SchemaVersion: SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"process"},
		SpecsByIsolation:        map[string]map[string]any{"process": {}},
		DefaultResources:        Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "shared",
		CacheStoreID:            &validID,
		AllowedSecretRefs:       []string{},
	}
	if err := profile.Validate(); err != nil {
		t.Fatalf("valid profile cache_store_id rejected: %v", err)
	}
	profile.CacheStoreID = &badID
	if err := profile.Validate(); err == nil {
		t.Fatalf("expected invalid profile cache_store_id prefix to fail validation")
	}
}

func TestAttemptCacheTelemetryValidation(t *testing.T) {
	valid := AttemptCacheTelemetry{
		Hits:                12,
		Misses:              3,
		RemoteHits:          4,
		RemoteMisses:        3,
		RemoteDownloadBytes: 65536,
		RemoteUploadBytes:   32768,
		RemoteLatencyMS:     140,
	}
	if err := valid.Validate(KindAttempt); err != nil {
		t.Fatalf("valid cache telemetry rejected: %v", err)
	}

	invalid := valid
	invalid.RemoteDownloadBytes = -1
	if err := invalid.Validate(KindAttempt); err == nil {
		t.Fatalf("expected negative remote_download_bytes to fail validation")
	}
}
