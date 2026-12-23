package control

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPutSystemRejectsPoolIDMutationWithoutSideEffects(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolA, sys, _, _, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "k-pool-b"}, domain.Pool{
		Name: "pool-b", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}

	mutated := sys
	mutated.PoolID = poolB.ID
	mutated.MaxConcurrency = 16

	for _, dryRun := range []bool{false, true} {
		_, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{
			Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
			DryRun:       dryRun,
		}, mutated)
		if err == nil {
			t.Fatalf("dryRun=%v: expected 422 Unprocessable for PoolID mutation", dryRun)
		}
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != http.StatusUnprocessableEntity || ce.Code != ErrCodeUnprocessable {
			t.Fatalf("dryRun=%v: err=%v, want 422 %s", dryRun, err, ErrCodeUnprocessable)
		}
		if !strings.Contains(strings.ToLower(ce.Detail), "pool_id") {
			t.Fatalf("dryRun=%v: detail=%q, want mention of pool_id", dryRun, ce.Detail)
		}
	}

	// Verify entity, revision, Redis pool projections, and mutation journal are unchanged.
	stored, rev, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 || stored.PoolID != poolA.ID || stored.MaxConcurrency != sys.MaxConcurrency {
		t.Fatalf("stored system mutated: rev=%d pool=%q max_concurrency=%d", rev, stored.PoolID, stored.MaxConcurrency)
	}
	h.store.mu.Lock()
	oldProj := h.store.poolSys[poolA.ID+":"+sys.ID]
	_, newProjExists := h.store.poolSys[poolB.ID+":"+sys.ID]
	journalCount := len(h.store.journals[domain.KindSystem])
	h.store.mu.Unlock()
	if oldProj != string(domain.SystemOnline) {
		t.Fatalf("old pool projection=%q, want %q", oldProj, domain.SystemOnline)
	}
	if newProjExists {
		t.Fatalf("unexpected projection created in target pool %q", poolB.ID)
	}
	if journalCount != 0 {
		t.Fatalf("mutation journal count=%d, want 0", journalCount)
	}

	// Non-pool field updates within the same pool still succeed.
	samePool := stored
	samePool.MaxConcurrency = 12
	updated, newRev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, samePool)
	if err != nil {
		t.Fatalf("same-pool PutSystem failed: %v", err)
	}
	if newRev != 2 || updated.PoolID != poolA.ID || updated.MaxConcurrency != 12 {
		t.Fatalf("updated=%+v rev=%d, want rev=2 pool=%q max_concurrency=12", updated, newRev, poolA.ID)
	}
}
