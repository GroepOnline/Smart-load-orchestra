package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedTestCacheStore(t *testing.T, h *testControlHarness) domain.CacheStore {
	t.Helper()
	ctx := context.Background()
	sec, _, err := h.svc.CreateSecretRef(ctx, MutateOptions{IdempotencyKey: "sec-cache-1"}, domain.SecretRef{
		Provider:        domain.SecretEnv,
		ExternalURI:     "CHEF_TEST_CACHE_CREDS",
		AllowedBindings: []string{"cache_store"},
		RotationVersion: 1,
	})
	if err != nil {
		t.Fatalf("CreateSecretRef: %v", err)
	}
	cs, _, err := h.svc.CreateCacheStore(ctx, MutateOptions{IdempotencyKey: "cs-1"}, domain.CacheStore{
		Endpoint:        "https://cache.example.test",
		Bucket:          "go-build-cache",
		SecretRef:       sec.ID,
		PresignTTLSec:   300,
		PartSizeBytes:   8 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	})
	if err != nil {
		t.Fatalf("CreateCacheStore: %v", err)
	}
	return cs
}

func TestPoolAndProfileCacheStoreBindingCRUD(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	cs := seedTestCacheStore(t, h)
	missingID := domain.DeterministicEntityID(domain.KindCacheStore, "missing-cache-store")

	// Reject Pool creation referencing missing CacheStore.
	_, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-missing"}, domain.Pool{
		Name:         "pool-missing-cache",
		Tiers:        []domain.PoolTier{{Tier: 1, Placement: "spread"}},
		CacheStoreID: &missingID,
	})
	requireControlError422(t, err, "CreatePool with missing cache_store_id")

	// Accept Pool creation referencing existing CacheStore.
	pool, rev, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-ok"}, domain.Pool{
		Name:         "pool-with-cache",
		Tiers:        []domain.PoolTier{{Tier: 1, Placement: "spread"}},
		CacheStoreID: &cs.ID,
	})
	if err != nil {
		t.Fatalf("CreatePool with valid cache_store_id: %v", err)
	}
	if pool.CacheStoreID == nil || *pool.CacheStoreID != cs.ID {
		t.Fatalf("expected pool.CacheStoreID=%q, got %v", cs.ID, pool.CacheStoreID)
	}

	// Reject Pool Put updating to missing CacheStore.
	pool.CacheStoreID = &missingID
	etag := domain.ETag(rev)
	_, _, err = h.svc.PutPool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, pool)
	requireControlError422(t, err, "PutPool with missing cache_store_id")

	// Reject ExecutionProfile creation referencing missing CacheStore.
	_, _, err = h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "prof-missing"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"process"},
		SpecsByIsolation:        map[string]map[string]any{"process": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "shared",
		CacheStoreID:            &missingID,
		AllowedSecretRefs:       []string{},
	})
	requireControlError422(t, err, "CreateExecutionProfile with missing cache_store_id")

	// Accept ExecutionProfile creation referencing existing CacheStore.
	prof, profRev, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "prof-ok"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"process"},
		SpecsByIsolation:        map[string]map[string]any{"process": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "shared",
		CacheStoreID:            &cs.ID,
		AllowedSecretRefs:       []string{},
	})
	if err != nil {
		t.Fatalf("CreateExecutionProfile with valid cache_store_id: %v", err)
	}
	if prof.CacheStoreID == nil || *prof.CacheStoreID != cs.ID {
		t.Fatalf("expected profile.CacheStoreID=%q, got %v", cs.ID, prof.CacheStoreID)
	}

	// Reject ExecutionProfile Put updating to missing CacheStore.
	prof.CacheStoreID = &missingID
	profEtag := domain.ETag(profRev)
	_, _, err = h.svc.PutExecutionProfile(ctx, prof.ID, MutateOptions{Precondition: Precondition{IfMatch: &profEtag}}, prof)
	requireControlError422(t, err, "PutExecutionProfile with missing cache_store_id")
}
