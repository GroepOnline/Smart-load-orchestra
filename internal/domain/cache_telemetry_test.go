package domain

import (
	"testing"
	"time"
)

func TestCacheTelemetryValidateAndHitRatio(t *testing.T) {
	t.Parallel()

	zero := CacheTelemetry{}
	if err := zero.Validate(); err != nil {
		t.Fatalf("zero telemetry should be valid: %v", err)
	}
	if _, ok := zero.HitRatioMicro(); ok {
		t.Fatal("zero total lookups must report ok=false")
	}

	valid := CacheTelemetry{
		CacheHits:           3,
		CacheMisses:         1,
		RemoteHits:          2,
		RemoteMisses:        1,
		RemoteDownloadBytes: 1024,
		RemoteUploadBytes:   2048,
		RemoteTransferMs:    42,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid telemetry failed: %v", err)
	}
	ratio, ok := valid.HitRatioMicro()
	if !ok || ratio != 750_000 {
		t.Fatalf("HitRatioMicro()=(%d, %v), want (750000, true)", ratio, ok)
	}

	invalidCases := []struct {
		name string
		val  CacheTelemetry
	}{
		{"negative cache_hits", CacheTelemetry{CacheHits: -1}},
		{"negative cache_misses", CacheTelemetry{CacheMisses: -1}},
		{"negative remote_hits", CacheTelemetry{RemoteHits: -1}},
		{"negative remote_misses", CacheTelemetry{RemoteMisses: -1}},
		{"negative download bytes", CacheTelemetry{RemoteDownloadBytes: -1}},
		{"negative upload bytes", CacheTelemetry{RemoteUploadBytes: -1}},
		{"negative transfer ms", CacheTelemetry{RemoteTransferMs: -1}},
		{"remote_hits exceeds cache_hits", CacheTelemetry{CacheHits: 1, RemoteHits: 2}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.val.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestPoolAndProfileCacheStoreIDValidation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	validCacheID := "csh_01KE5Q86002G7PT7N53C4F5A0S"
	badCacheID := "pol_01KE5Q86002G7PT7N53C4F5A0S"

	pool := Pool{
		Envelope:     Envelope{ID: "polp_01KE5Q86002G7PT7N53C4F5A0S", SchemaVersion: SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:         "pool-a",
		Tiers:        []PoolTier{{Tier: 1, Placement: PlacementSpread}},
		CacheStoreID: &validCacheID,
	}
	if err := pool.Validate(); err != nil {
		t.Fatalf("valid pool cache_store_id rejected: %v", err)
	}
	pool.CacheStoreID = &badCacheID
	if err := pool.Validate(); err == nil {
		t.Fatal("invalid pool cache_store_id must be rejected")
	}

	profile := ExecutionProfile{
		ID: "prf_01KE5Q86002G7PT7N53C4F5A0S", SchemaVersion: SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{string(AdapterLinuxSandbox)},
		SpecsByIsolation:        map[string]map[string]any{string(AdapterLinuxSandbox): {}},
		DefaultResources:        Resources{CPUMillis: 1000, MemoryBytes: 1024 * 1024},
		TimeoutSec:              60,
		CachePolicy:             "tiered-local",
		AllowedSecretRefs:       []string{},
		CacheStoreID:            &validCacheID,
	}
	if err := profile.Validate(); err != nil {
		t.Fatalf("valid profile cache_store_id rejected: %v", err)
	}
	profile.CacheStoreID = &badCacheID
	if err := profile.Validate(); err == nil {
		t.Fatal("invalid profile cache_store_id must be rejected")
	}
}
