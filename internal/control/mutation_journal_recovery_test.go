package control

import (
	"context"
	"encoding/json"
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

// Inside the recovery window a retained delete journal replays the success.
// Once the reaper has removed it, the documented delete contract is the ordinary
// 404: "committed and reaped" and "never existed" are indistinguishable, and
// every delete operation declares 404, not an undocumented 409.
func TestDeleteAfterJournalReapedReturnsNotFound(t *testing.T) {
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

	outboxBefore := len(h.store.outbox)
	err = h.svc.DeletePool(ctx, pool.ID, opts)
	ce, ok := AsControlError(err)
	if !ok {
		t.Fatalf("retry after reap err=%v, want a ControlError", err)
	}
	if ce.StatusHint != 404 || ce.Code != ErrCodeNotFound {
		t.Fatalf("retry after reap = %d %s, want the documented 404 %s",
			ce.StatusHint, ce.Code, ErrCodeNotFound)
	}
	if len(h.store.outbox) != outboxBefore {
		t.Fatalf("404 retry appended %d outbox events", len(h.store.outbox)-outboxBefore)
	}
	if _, _, err := h.svc.GetPool(ctx, pool.ID); err == nil {
		t.Fatal("deleted pool is visible after the 404 retry")
	}
}

// A delete of an id that never existed must stay the documented 404. The
// journal only widens exactly-once recovery inside its TTL; it must not turn a
// plain missing resource into a 409.
func TestDeleteOfNeverExistingEntityReturnsNotFound(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	missing, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	err = h.svc.DeletePool(ctx, missing, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}})
	ce, ok := AsControlError(err)
	if !ok {
		t.Fatalf("delete of never-existing pool err=%v, want a ControlError", err)
	}
	if ce.StatusHint != 404 || ce.Code != ErrCodeNotFound {
		t.Fatalf("delete of never-existing pool = %d %s, want 404 %s",
			ce.StatusHint, ce.Code, ErrCodeNotFound)
	}
	if len(h.store.outbox) != 0 {
		t.Fatalf("absent delete appended %d outbox events", len(h.store.outbox))
	}
	if len(h.store.journals[domain.KindPool]) != 0 {
		t.Fatalf("absent delete wrote %d journals", len(h.store.journals[domain.KindPool]))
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

// Immutable rule history is not a live projection: even when a newer revision
// has superseded the journaled revision, the older revision snapshot must still
// be replayed or rollback/history permanently loses that committed version.
func TestSupersededRuleRevisionSnapshotIsStillReplayed(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "superseded-rule-pool"},
		domain.Pool{Name: "superseded-rule-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	profile, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "superseded-rule-prf"}, domain.ExecutionProfile{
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
	rule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "superseded-rule-create"}, domain.Rule{
		When: map[string]any{"branch": "main"}, Then: map[string]any{"tier": 1},
		PoolID: pool.ID, ApplyProfile: profile.ID, AllowedIsolation: []string{"moby-rootless"},
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rev2 := rule
	rev2.Preemption = true
	if _, rev, err := h.svc.PutRule(ctx, rule.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, rev2); err != nil || rev != 2 {
		t.Fatalf("put rule rev2 rev=%d err=%v", rev, err)
	}
	rev3 := rev2
	rev3.Weights = map[string]float64{"fit": 2}
	if _, rev, err := h.svc.PutRule(ctx, rule.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, rev3); err != nil || rev != 3 {
		t.Fatalf("put rule rev3 rev=%d err=%v", rev, err)
	}

	journalID := ""
	for id, raw := range h.store.journals[domain.KindRule] {
		var journal entityMutationJournal
		if err := json.Unmarshal(raw, &journal); err != nil {
			t.Fatal(err)
		}
		if journal.Op == "put" && journal.NextRevision == 2 {
			journalID = id
		}
		h.store.journalPend[domain.KindRule][id] = false
	}
	if journalID == "" {
		t.Fatal("revision-2 rule journal not found")
	}
	h.store.mu.Lock()
	delete(h.store.ruleVersions[rule.ID], 2)
	h.store.journalPend[domain.KindRule][journalID] = true
	h.store.mu.Unlock()

	if _, err := h.svc.PublishMutationJournals(ctx, 10); err != nil {
		t.Fatalf("publish: %v", err)
	}
	h.store.mu.Lock()
	restored := h.store.ruleVersions[rule.ID][2]
	h.store.mu.Unlock()
	if len(restored) == 0 {
		t.Fatal("superseded rule revision-2 snapshot was not replayed")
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

// A crash after the lease delete committed but before the Redis release must
// replay the release from the journal's PreviousPayload. This is the only
// replay branch that reads PreviousPayload instead of ResponsePayload, so a
// regression there would leave a lease held after recovery.
func TestPublishMutationJournalsReplaysLeaseDeleteProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "journal-lease-replay"}, domain.ExclusiveLease{
		Key: "deploy:staging:journal", HolderID: "holder-journal", FenceToken: 1, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeleteExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatal(err)
	}
	if got := h.store.leases[exl.Key].state; got != "released" {
		t.Fatalf("inline delete left lease state %q, want released", got)
	}
	journalID := onlyJournalID(t, h, domain.KindExclusiveLease)
	// Simulate the crash: the atomic delete removed the entity and wrote the
	// journal, but the post-commit Release never ran. Restore the held lease and
	// the pending journal the recovery pass must repair.
	h.store.leases[exl.Key] = memLeaseEntry{
		holder: exl.HolderID, fence: exl.FenceToken, lastFence: exl.FenceToken,
		exp: h.clock.Now().Add(time.Minute), state: "held",
	}
	h.store.journalPend[domain.KindExclusiveLease][journalID] = true
	h.store.outbox = nil
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if got := h.store.leases[exl.Key].state; got != "released" {
		t.Fatalf("journal replay left lease state %q, want released", got)
	}
	if h.store.journalPend[domain.KindExclusiveLease][journalID] {
		t.Fatal("lease journal stayed pending after replay")
	}
	if len(h.store.outbox) != 1 || h.store.outbox[0].Type != string(domain.KindExclusiveLease)+".deleted" {
		t.Fatalf("outbox=%+v, want one %s.deleted event", h.store.outbox, domain.KindExclusiveLease)
	}
}

// A pending system put journal must restore the pool status projection after a
// crash between the atomic commit and the post-commit sync.
func TestPublishMutationJournalsReplaysSystemPutProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "journal-sys-pool"},
		domain.Pool{Name: "journal-sys", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "journal-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"amd64"},
		TrustPolicy:        "trusted",
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	})
	if err != nil {
		t.Fatal(err)
	}
	sys.MaxConcurrency = 8
	if _, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sys); err != nil {
		t.Fatal(err)
	}
	projectionKey := pool.ID + ":" + sys.ID
	if got := h.store.poolSys[projectionKey]; got != string(domain.SystemOnline) {
		t.Fatalf("inline projection=%q, want %q", got, domain.SystemOnline)
	}
	journalID := onlyJournalID(t, h, domain.KindSystem)
	// Make the live row differ from the journaled payload at the same revision:
	// replay must project the journal, not the live entity.
	live := sys
	live.Status = domain.SystemPaused
	live.Revision = 2
	liveRaw, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	h.store.entities[domain.KindSystem][sys.ID] = memEntry{rev: 2, payload: liveRaw, lifecycle: h.store.entities[domain.KindSystem][sys.ID].lifecycle}
	// The crash lost the post-commit sync; the journal must restore it.
	h.store.poolSys[projectionKey] = "stale"
	h.store.journalPend[domain.KindSystem][journalID] = true
	h.store.outbox = nil
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if got := h.store.poolSys[projectionKey]; got != string(domain.SystemOnline) {
		t.Fatalf("journal replay left projection=%q, want %q", got, domain.SystemOnline)
	}
	if len(h.store.outbox) != 1 {
		t.Fatalf("outbox=%+v, want the restored system.updated event", h.store.outbox)
	}
}

// A pending non-rule journal that a later put superseded must still publish its
// owed event, but must not replay its stale projection over newer live state.
func TestPublishMutationJournalsKeepsNewerProjectionForStalePendingJournal(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-stale-pending"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := bud
	first.Limit = 200
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil || rev != 2 {
		t.Fatalf("first put rev=%d err=%v", rev, err)
	}
	second := first
	second.Limit = 300
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, second); err != nil || rev != 3 {
		t.Fatalf("second put rev=%d err=%v", rev, err)
	}
	if got := h.store.budLimits[bud.ID]; got != 300 {
		t.Fatalf("projection limit=%d, want 300", got)
	}
	var staleID string
	for id, raw := range h.store.journals[domain.KindBudget] {
		var journal entityMutationJournal
		if err := json.Unmarshal(raw, &journal); err != nil {
			t.Fatalf("decode journal %q: %v", id, err)
		}
		if journal.NextRevision == 2 {
			staleID = id
		}
	}
	if staleID == "" {
		t.Fatal("missing rev-2 mutation journal")
	}
	// The crash left the rev-2 journal pending while the rev-3 put committed
	// afterwards. Replay must not roll the live projection back to 200.
	h.store.journalPend[domain.KindBudget][staleID] = true
	h.store.outbox = nil
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if got := h.store.budLimits[bud.ID]; got != 300 {
		t.Fatalf("stale pending replay rolled projection back to %d", got)
	}
	if len(h.store.outbox) != 1 {
		t.Fatalf("outbox=%+v, want the superseded journal's one owed event", h.store.outbox)
	}
	if h.store.journalPend[domain.KindBudget][staleID] {
		t.Fatal("superseded journal stayed pending after its event was published")
	}
}

// A malformed same-kind journal is quarantined out of the pending prefix, so a
// batch size of one no longer hides the healthy journal behind it forever.
func TestPublishMutationJournalsQuarantinesMalformedSameKindPrefix(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-quarantine"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud); err != nil {
		t.Fatal(err)
	}
	healthyID := onlyJournalID(t, h, domain.KindBudget)
	healthy := append(json.RawMessage(nil), h.store.journals[domain.KindBudget][healthyID]...)
	delete(h.store.journals[domain.KindBudget], healthyID)
	delete(h.store.journalPend[domain.KindBudget], healthyID)
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(healthy, &doc); err != nil {
		t.Fatal(err)
	}
	doc["mutation_id"], _ = json.Marshal("zz-health")
	healthy, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	h.store.journals[domain.KindBudget]["zz-health"] = healthy
	h.store.journalPend[domain.KindBudget]["zz-health"] = true
	h.store.journals[domain.KindBudget]["aa-corrupt"] = json.RawMessage(`{"version":`)
	h.store.journalPend[domain.KindBudget]["aa-corrupt"] = true

	published, err := h.svc.PublishMutationJournals(ctx, 1)
	if err != nil || published != 0 {
		t.Fatalf("first pass published=%d err=%v, want corrupt entry quarantined without publication", published, err)
	}
	if h.store.journalPend[domain.KindBudget]["aa-corrupt"] {
		t.Fatal("corrupt journal stayed in the pending prefix")
	}
	published, err = h.svc.PublishMutationJournals(ctx, 1)
	if err != nil || published != 1 {
		t.Fatalf("second pass published=%d err=%v, want healthy journal after quarantine", published, err)
	}
	if h.store.journalPend[domain.KindBudget]["zz-health"] {
		t.Fatal("healthy journal stayed pending")
	}
}

// A parseable but structurally invalid journal must be skipped without
// starving healthy journals or emitting an event with an empty id.
func TestPublishMutationJournalsSkipsStructurallyMalformedEntry(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-structured"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud); err != nil {
		t.Fatal(err)
	}
	journalID := onlyJournalID(t, h, domain.KindBudget)
	h.store.journalPend[domain.KindBudget][journalID] = true

	malformedEvent := json.RawMessage(`{"version":1,"mutation_id":"bad-event","op":"put","kind":"` + string(domain.KindAdapterType) + `","entity_id":"x","event":{"id":""}}`)
	malformedEntity := json.RawMessage(`{"version":1,"mutation_id":"bad-entity","op":"put","kind":"` + string(domain.KindAdapterType) + `","entity_id":"","event":{"id":"evt-bad-entity"}}`)
	h.store.journals[domain.KindAdapterType] = map[string]json.RawMessage{
		"bad-event":  malformedEvent,
		"bad-entity": malformedEntity,
	}
	h.store.journalPend[domain.KindAdapterType] = map[string]bool{"bad-event": true, "bad-entity": true}
	if pendingJournalValid(domain.KindAdapterType, entityMutationJournal{
		Version: 1, Kind: string(domain.KindAdapterType), MutationID: "x", EntityID: "",
		Event: domain.Event{ID: "evt"},
	}) {
		t.Fatal("pendingJournalValid accepted an empty entity id")
	}

	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v, want only the healthy journal", published, err)
	}
	if h.store.journalPend[domain.KindBudget][journalID] {
		t.Fatal("healthy journal stayed pending after malformed entry")
	}
	for _, ev := range h.store.outbox {
		if ev.ID == "" {
			t.Fatalf("outbox contains an event with an empty id: %+v", ev)
		}
	}
}

// A retried delete that finds a still-pending journal must finish the
// delete-time replay: publish the owed event and, where the kind has one, run
// the post-delete projection, then complete the journal.
func TestDeleteRetryReplaysPendingJournal(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pending-delete"},
		domain.Pool{Name: "pending-delete", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("delete: %v", err)
	}
	journalID := onlyJournalID(t, h, domain.KindPool)
	h.store.journalPend[domain.KindPool][journalID] = true
	h.store.outbox = nil
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("pending delete retry: %v", err)
	}
	if h.store.journalPend[domain.KindPool][journalID] {
		t.Fatal("pending delete journal stayed pending after retry")
	}
	if len(h.store.outbox) != 1 || h.store.outbox[0].Type != string(domain.KindPool)+".deleted" {
		t.Fatalf("outbox=%+v, want one %s.deleted event", h.store.outbox, domain.KindPool)
	}

	// Same path for a kind with an afterDelete projection: the retry must
	// release the lease as well as publish the event.
	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "pending-delete-lease"}, domain.ExclusiveLease{
		Key: "deploy:staging:pending", HolderID: "holder-pending", FenceToken: 1, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	leaseOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeleteExclusiveLease(ctx, exl.ID, leaseOpts); err != nil {
		t.Fatalf("delete lease: %v", err)
	}
	leaseJournal := onlyJournalID(t, h, domain.KindExclusiveLease)
	h.store.journalPend[domain.KindExclusiveLease][leaseJournal] = true
	h.store.leases[exl.Key] = memLeaseEntry{
		holder: exl.HolderID, fence: exl.FenceToken, lastFence: exl.FenceToken,
		exp: h.clock.Now().Add(time.Minute), state: "held",
	}
	h.store.outbox = nil
	if err := h.svc.DeleteExclusiveLease(ctx, exl.ID, leaseOpts); err != nil {
		t.Fatalf("pending lease delete retry: %v", err)
	}
	if got := h.store.leases[exl.Key].state; got != "released" {
		t.Fatalf("pending lease delete retry left lease state %q, want released", got)
	}
	if h.store.journalPend[domain.KindExclusiveLease][leaseJournal] {
		t.Fatal("pending lease journal stayed pending after retry")
	}
	if len(h.store.outbox) != 1 || h.store.outbox[0].Type != string(domain.KindExclusiveLease)+".deleted" {
		t.Fatalf("outbox=%+v, want one %s.deleted event", h.store.outbox, domain.KindExclusiveLease)
	}
}
