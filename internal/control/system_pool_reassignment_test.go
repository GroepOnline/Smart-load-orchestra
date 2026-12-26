package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedPoolReassignmentFixture(t *testing.T, h *testControlHarness, initialStatus domain.SystemStatus) (domain.Pool, domain.Pool, domain.System) {
	t.Helper()
	ctx := context.Background()
	poolA, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "reassign-pool-a"}, domain.Pool{
		Name: "pool-a", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "reassign-pool-b"}, domain.Pool{
		Name: "pool-b", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "reassign-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: poolA.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"amd64"},
		TrustPolicy:        "trusted",
		MaxConcurrency:     4,
		Status:             initialStatus,
	})
	if err != nil {
		t.Fatal(err)
	}
	return poolA, poolB, sys
}

func TestPutSystemReassignsPoolAndDecommissionsOldProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolA, poolB, sys := seedPoolReassignmentFixture(t, h, domain.SystemPaused)

	updated := sys
	updated.PoolID = poolB.ID
	updated.Status = domain.SystemOnline
	got, rev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, updated)
	if err != nil || rev != 2 || got.PoolID != poolB.ID {
		t.Fatalf("PutSystem got=%+v rev=%d err=%v", got, rev, err)
	}

	oldKey := poolA.ID + ":" + sys.ID
	newKey := poolB.ID + ":" + sys.ID
	if status := h.store.poolSys[oldKey]; status != string(domain.SystemDecommissioned) {
		t.Fatalf("old pool status=%q, want %q", status, domain.SystemDecommissioned)
	}
	if revOld := h.store.poolSysRev[oldKey]; revOld != 2 {
		t.Fatalf("old pool entity_rev=%d, want 2", revOld)
	}
	if status := h.store.poolSys[newKey]; status != string(domain.SystemOnline) {
		t.Fatalf("new pool status=%q, want %q", status, domain.SystemOnline)
	}
	if revNew := h.store.poolSysRev[newKey]; revNew != 2 {
		t.Fatalf("new pool entity_rev=%d, want 2", revNew)
	}

	// Dispatch admission in the old pool must reject with ErrSystemNotOnline.
	offerIn := redisstore.OfferAttemptInput{
		PoolID: poolA.ID, SystemID: sys.ID, AttemptID: "att_old_pool", JobID: "job_old_pool",
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}
	if _, err := h.store.OfferAttempt(ctx, offerIn, redisstore.Pin{}); !errors.Is(err, redisstore.ErrSystemNotOnline) {
		t.Fatalf("old pool offer err=%v, want ErrSystemNotOnline", err)
	}
	offerIn.PoolID = poolB.ID
	offerIn.AttemptID = "att_new_pool"
	offerIn.JobID = "job_new_pool"
	if _, err := h.store.OfferAttempt(ctx, offerIn, redisstore.Pin{}); err != nil {
		t.Fatalf("new pool offer err=%v", err)
	}
}

func TestPutSystemRejectsPoolChangeWhenOnlineOrReserved(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolA, poolB, sys := seedPoolReassignmentFixture(t, h, domain.SystemOnline)

	// 1. Online system cannot change PoolID (both live and dry-run).
	moveReq := sys
	moveReq.PoolID = poolB.ID
	moveReq.Status = domain.SystemPaused
	for _, dryRun := range []bool{true, false} {
		beforeWrites := h.store.writes
		_, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{
			Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
			DryRun:       dryRun,
		}, moveReq)
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
			t.Fatalf("online pool change (dryRun=%v) err=%v, want 409 ERR_STATE_CONFLICT", dryRun, err)
		}
		if h.store.writes != beforeWrites {
			t.Fatalf("rejected pool change mutated store (dryRun=%v)", dryRun)
		}
	}

	// 2. Same-pool PutSystem on an online system with reserved slots still succeeds.
	h.store.mu.Lock()
	h.store.poolReserved[poolA.ID+":"+sys.ID] = 1
	h.store.mu.Unlock()
	samePool := sys
	samePool.MaxConcurrency = 8
	sys, rev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, samePool)
	if err != nil || rev != 2 || sys.MaxConcurrency != 8 {
		t.Fatalf("same-pool update failed: rev=%d err=%v", rev, err)
	}

	// 3. Draining/paused system that still holds reserved slots in pool-a is rejected with 409.
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-busy"}, sys.ID); err != nil {
		t.Fatalf("DrainSystem: %v", err)
	}
	sys, rev, err = h.svc.GetSystem(ctx, sys.ID)
	if err != nil || rev != 3 || sys.Status != domain.SystemDraining {
		t.Fatalf("GetSystem after drain: status=%s rev=%d err=%v", sys.Status, rev, err)
	}
	moveBusy := sys
	moveBusy.PoolID = poolB.ID
	_, _, err = h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)}}, moveBusy)
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("reserved-slot pool change err=%v, want 409 ERR_STATE_CONFLICT", err)
	}
	if got := h.store.poolSys[poolA.ID+":"+sys.ID]; got == string(domain.SystemDecommissioned) {
		t.Fatalf("rejected move decommissioned old pool")
	}

	// 4. Once reserved slots drain to 0, pool reassignment succeeds.
	h.store.mu.Lock()
	h.store.poolReserved[poolA.ID+":"+sys.ID] = 0
	h.store.mu.Unlock()
	moved, rev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)}}, moveBusy)
	if err != nil || rev != 4 || moved.PoolID != poolB.ID {
		t.Fatalf("drained pool change failed: got=%+v rev=%d err=%v", moved, rev, err)
	}
	if got := h.store.poolSys[poolA.ID+":"+sys.ID]; got != string(domain.SystemDecommissioned) {
		t.Fatalf("old pool status=%q, want decommissioned", got)
	}
}

func TestPublishMutationJournalsReplaysPoolReassignmentDecommission(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolA, poolB, sys := seedPoolReassignmentFixture(t, h, domain.SystemPaused)

	// Rev 2: reassign system from pool-a to pool-b.
	rev2Sys := sys
	rev2Sys.PoolID = poolB.ID
	rev2Sys.Status = domain.SystemPaused
	rev2Sys, rev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, rev2Sys)
	if err != nil || rev != 2 {
		t.Fatalf("rev2 put rev=%d err=%v", rev, err)
	}
	rev2JournalID := onlyJournalID(t, h, domain.KindSystem)

	oldKey := poolA.ID + ":" + sys.ID
	newKey := poolB.ID + ":" + sys.ID

	// Case 1: Crash recovery while rev 2 is still current.
	h.store.mu.Lock()
	h.store.poolSys[oldKey] = string(domain.SystemPaused)
	h.store.poolSysRev[oldKey] = 1
	delete(h.store.poolSys, newKey)
	delete(h.store.poolSysRev, newKey)
	h.store.journalPend[domain.KindSystem][rev2JournalID] = true
	h.store.mu.Unlock()

	if published, err := h.svc.PublishMutationJournals(ctx, 10); err != nil || published != 1 {
		t.Fatalf("current replay published=%d err=%v", published, err)
	}
	if got := h.store.poolSys[oldKey]; got != string(domain.SystemDecommissioned) || h.store.poolSysRev[oldKey] != 2 {
		t.Fatalf("current replay old pool=(%q, rev=%d), want (decommissioned, rev=2)", got, h.store.poolSysRev[oldKey])
	}
	if got := h.store.poolSys[newKey]; got != string(domain.SystemPaused) || h.store.poolSysRev[newKey] != 2 {
		t.Fatalf("current replay new pool=(%q, rev=%d), want (paused, rev=2)", got, h.store.poolSysRev[newKey])
	}

	// Case 2: Later rev 3 updates system in pool-b to online; rev 2 journal
	// replay must still decommission pool-a without rolling back pool-b.
	rev3Sys := rev2Sys
	rev3Sys.Status = domain.SystemOnline
	if _, rev, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, rev3Sys); err != nil || rev != 3 {
		t.Fatalf("rev3 put rev=%d err=%v", rev, err)
	}
	h.store.mu.Lock()
	h.store.poolSys[oldKey] = string(domain.SystemPaused)
	h.store.poolSysRev[oldKey] = 1
	h.store.journalPend[domain.KindSystem][rev2JournalID] = true
	h.store.mu.Unlock()

	if published, err := h.svc.PublishMutationJournals(ctx, 10); err != nil || published != 1 {
		t.Fatalf("superseded replay published=%d err=%v", published, err)
	}
	if got := h.store.poolSys[oldKey]; got != string(domain.SystemDecommissioned) || h.store.poolSysRev[oldKey] != 2 {
		t.Fatalf("superseded replay old pool=(%q, rev=%d), want (decommissioned, rev=2)", got, h.store.poolSysRev[oldKey])
	}
	if got := h.store.poolSys[newKey]; got != string(domain.SystemOnline) || h.store.poolSysRev[newKey] != 3 {
		t.Fatalf("superseded replay clobbered new pool=(%q, rev=%d), want (online, rev=3)", got, h.store.poolSysRev[newKey])
	}

	// Case 3: Corrupt PreviousPayload on systemPutProjection is rejected and quarantined.
	if projectionPayloadDecodable(entityMutationJournal{
		Version:         1,
		Op:              "put",
		Kind:            string(domain.KindSystem),
		PreviousPayload: json.RawMessage(`{invalid`),
		ResponsePayload: json.RawMessage(`{}`),
	}) {
		t.Fatal("projectionPayloadDecodable accepted malformed PreviousPayload for systemPutProjection")
	}
	if projectionPayloadDecodable(entityMutationJournal{
		Version:         1,
		Op:              "put",
		Kind:            string(domain.KindSystem),
		ResponsePayload: json.RawMessage(`{}`),
	}) {
		t.Fatal("projectionPayloadDecodable accepted missing PreviousPayload for systemPutProjection")
	}
}
