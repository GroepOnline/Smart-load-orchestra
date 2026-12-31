package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPoolAndProfileCacheStoreIDCRUDValidation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	missingID := "csh_01KE5Q86002G7PT7N53C4F5A0S"
	pool := domain.Pool{
		Name:         "cache-pool",
		Tiers:        []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		CacheStoreID: &missingID,
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-missing-cache"}, pool); err == nil {
		t.Fatal("CreatePool with nonexistent cache_store_id must fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 || ce.Code != ErrCodeUnprocessable {
		t.Fatalf("CreatePool err=%v, want 422 ERR_UNPROCESSABLE", err)
	}

	profile := domain.ExecutionProfile{
		PreferredIsolationOrder: []string{string(domain.AdapterLinuxSandbox)},
		SpecsByIsolation:        map[string]map[string]any{string(domain.AdapterLinuxSandbox): {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024 * 1024},
		TimeoutSec:              60,
		CachePolicy:             "tiered-local",
		AllowedSecretRefs:       []string{},
		CacheStoreID:            &missingID,
	}
	if _, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "prof-missing-cache"}, profile); err == nil {
		t.Fatal("CreateExecutionProfile with nonexistent cache_store_id must fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 || ce.Code != ErrCodeUnprocessable {
		t.Fatalf("CreateExecutionProfile err=%v, want 422 ERR_UNPROCESSABLE", err)
	}

	store, _, err := h.svc.CreateCacheStore(ctx, MutateOptions{IdempotencyKey: "create-csh"}, domain.CacheStore{
		Endpoint:        "https://s3.internal.example",
		Bucket:          "build-cache",
		SecretRef:       "sec_01KE5Q86002G7PT7N53C4F5A0S",
		PresignTTLSec:   300,
		PartSizeBytes:   5 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	})
	if err != nil {
		t.Fatalf("CreateCacheStore: %v", err)
	}

	pool.CacheStoreID = &store.ID
	createdPool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-valid-cache"}, pool)
	if err != nil {
		t.Fatalf("CreatePool with existing cache_store_id: %v", err)
	}
	if createdPool.CacheStoreID == nil || *createdPool.CacheStoreID != store.ID {
		t.Fatalf("created pool cache_store_id=%v, want %q", createdPool.CacheStoreID, store.ID)
	}

	profile.CacheStoreID = &store.ID
	createdProfile, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "prof-valid-cache"}, profile)
	if err != nil {
		t.Fatalf("CreateExecutionProfile with existing cache_store_id: %v", err)
	}
	if createdProfile.CacheStoreID == nil || *createdProfile.CacheStoreID != store.ID {
		t.Fatalf("created profile cache_store_id=%v, want %q", createdProfile.CacheStoreID, store.ID)
	}

	// PutPool with missing cache_store_id must also fail with 422.
	updatedPool := createdPool
	updatedPool.CacheStoreID = &missingID
	if _, _, err := h.svc.PutPool(ctx, createdPool.ID, MutateOptions{Precondition: Precondition{IfMatch: new(`"rev-1"`)}}, updatedPool); err == nil {
		t.Fatal("PutPool with nonexistent cache_store_id must fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("PutPool err=%v, want 422", err)
	}

	// PutExecutionProfile with missing cache_store_id must fail with 422, while clearing it succeeds.
	updatedProf := createdProfile
	updatedProf.CacheStoreID = &missingID
	if _, _, err := h.svc.PutExecutionProfile(ctx, createdProfile.ID, MutateOptions{Precondition: Precondition{IfMatch: new(`"rev-1"`)}}, updatedProf); err == nil {
		t.Fatal("PutExecutionProfile with nonexistent cache_store_id must fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("PutExecutionProfile err=%v, want 422", err)
	}
	updatedProf.CacheStoreID = nil
	clearedProf, rev, err := h.svc.PutExecutionProfile(ctx, createdProfile.ID, MutateOptions{Precondition: Precondition{IfMatch: new(`"rev-1"`)}}, updatedProf)
	if err != nil || rev != 2 || clearedProf.CacheStoreID != nil {
		t.Fatalf("PutExecutionProfile clear: rev=%d cache=%v err=%v", rev, clearedProf.CacheStoreID, err)
	}
}
