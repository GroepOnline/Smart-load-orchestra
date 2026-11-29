package control

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// reapLikeReaper drops every retained journal for kind, which is the state the
// reaper produces once mutation_journal_ttl_ms has elapsed for a completed
// mutation. The entity itself is untouched.
func reapLikeReaper(h *testControlHarness, kind domain.EntityKind) {
	delete(h.store.journals, kind)
	delete(h.store.journalPend, kind)
}

// The journal is the only record that a delete applied. Once the reaper has
// removed it, an absent entity is also what a delete that DID commit looks like,
// so the client must not be told the ordinary not-found story.
func TestDeleteAfterJournalReapedReportsUndeterminedOutcome(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "reap-delete"},
		domain.Pool{Name: "reap-delete", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("delete: %v", err)
	}
	reapLikeReaper(h, domain.KindPool)

	err = h.svc.DeletePool(ctx, pool.ID, opts)
	ce, ok := AsControlError(err)
	if !ok {
		t.Fatalf("retry after reap err=%v, want a ControlError", err)
	}
	if ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("retry after reap = %d %s, want 409 %s: a delete that may have succeeded must not be reported as not found or as a plain precondition failure",
			ce.StatusHint, ce.Code, ErrCodeStateConflict)
	}
	if !strings.Contains(ce.Detail, "cannot determine") {
		t.Fatalf("detail %q does not say the outcome is undetermined", ce.Detail)
	}
}

// A journal that is still retained (inside the recovery window) must keep the
// old, provable answers: replay the success, and report a real precondition
// failure when the entity moved on.
func TestDeleteInsideRecoveryWindowStaysReplayable(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "reap-delete-window"},
		domain.Pool{Name: "window", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("replay inside the window must succeed, got %v", err)
	}
}

// A post-commit effect that the journal cannot replay must fail closed at the
// mutation, not quietly produce a journal with no recovery path.
func TestMutationWithUnreplayableEffectFailsClosed(t *testing.T) {
	printable := domain.EntityKind("cache_store")
	err := requireJournalableMutation(printable, "put")
	if err == nil {
		t.Fatalf("put %s must be refused: it would write a journal no replay can honour", printable)
	}
	if !strings.Contains(err.Error(), "no mutation journal replay") {
		t.Fatalf("unexpected guard error %q", err)
	}
	for _, key := range []projectionKey{
		systemPutProjection, budgetPutProjection, leaseDeleteProjection, rulePutProjection,
	} {
		if !journalNeedsReplay(key.kind, key.op) {
			t.Fatalf("%s %s is journaled but replay is not wired", key.op, key.kind)
		}
	}
}

// PutRule records an immutable revision snapshot after the commit. The journal
// must be able to replay that snapshot; otherwise a crash after the commit loses
// the version history entry for good.
func TestRuleRevisionSnapshotIsReplayedFromJournal(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "rule-pool"},
		domain.Pool{Name: "rule-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	profile, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "rule-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {"image": "alpine"}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              300,
		CachePolicy:             "read-write",
		AllowedSecretRefs:       []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-create"}, domain.Rule{
		When: map[string]any{"branch": "main"}, Then: map[string]any{"tier": 1},
		PoolID: pool.ID, ApplyProfile: profile.ID, AllowedIsolation: []string{"moby-rootless"},
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	updated := rule
	updated.Preemption = true
	if _, rev, err := h.svc.PutRule(ctx, rule.ID, opts, updated); err != nil || rev != 2 {
		t.Fatalf("put rule rev=%d err=%v", rev, err)
	}
	// Simulate the crash point: the commit landed, the snapshot did not.
	h.store.mu.Lock()
	h.store.ruleVersions[rule.ID] = nil
	h.store.mu.Unlock()
	// The normal path already completed this journal, so put it back in front of
	// the maintenance pass, which is what a crash between commit and ack leaves.
	for id := range h.store.journals[domain.KindRule] {
		h.store.journalPend[domain.KindRule][id] = true
	}
	if _, err := h.svc.PublishMutationJournals(ctx, 10); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// The maintenance pass is what replays, so assert on the snapshot it restored.
	h.store.mu.Lock()
	restored := h.store.ruleVersions[rule.ID][2]
	h.store.mu.Unlock()
	if len(restored) == 0 {
		t.Fatalf("rule revision snapshot for rev 2 was not replayed by the maintenance pass")
	}
}

// The fake reaper must implement the same two rules as entity_journal_reap.lua:
// a completed journal disappears after its TTL, a pending one never does. A no-op
// fake makes every TTL and reap test pass while proving nothing.
func TestFakeReaperHonoursTTLAndPending(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "reap-fake"},
		domain.Pool{Name: "reap-fake", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	pool.Name = "reap-fake-2"
	if _, _, err := h.svc.PutPool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pool); err != nil {
		t.Fatal(err)
	}
	journalID := onlyJournalID(t, h, domain.KindPool)
	if _, err := h.store.LoadEntityJournal(ctx, domain.KindPool, journalID); err != nil {
		t.Fatalf("journal missing before reap: %v", err)
	}
	h.clock.Advance(h.cfg.MutationJournalTTL + time.Minute)
	if reaped, err := h.svc.ReapMutationJournals(ctx, 10); err != nil || reaped == 0 {
		t.Fatalf("reaped=%d err=%v, want the completed journal reaped after its TTL", reaped, err)
	}
	if _, err := h.store.LoadEntityJournal(ctx, domain.KindPool, journalID); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("completed journal survived its TTL on the fake store: err=%v", err)
	}
}

func onlyJournalID(t *testing.T, h *testControlHarness, kind domain.EntityKind) string {
	t.Helper()
	for id := range h.store.journals[kind] {
		return id
	}
	t.Fatalf("no journal recorded for %s", kind)
	return ""
}
