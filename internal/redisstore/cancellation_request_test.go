package redisstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestRequestAttemptCancellationMarkerAndCompletionArbitration(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatal(err)
	}
	state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "j1", Pin{})
	if err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("request state=%q err=%v, want offered", state, err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); ok || marker == "1" {
		t.Fatalf("pending cancel marker=%q ok=%v, must not be runner-visible before canonical commit", marker, ok)
	}
	if pending, ok := env.attemptField(t, "p1", "a1", "cancel_pending"); !ok || pending != "1" {
		t.Fatalf("pending cancel marker=%q ok=%v, want exact 1", pending, ok)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("activate state=%q err=%v, want offered", state, err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); !ok || marker != "1" {
		t.Fatalf("active cancel marker=%q ok=%v, want exact 1", marker, ok)
	}
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a1", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a1", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "natural completion", "", 1, nil, nil, "", Pin{}); !errors.Is(err, ErrCancellationRequired) {
		t.Fatalf("natural completion after cancellation marker err=%v, want cancellation-required fail closed", err)
	}
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "claimed" {
		t.Fatalf("rejected natural completion state=%q, want claimed", state)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a1", fence, OutcomeCancelled, domain.OutcomeClassCancelled, "cancel requested", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("cancelled completion after marker: %v", err)
	}
	if class, _ := env.attemptField(t, "p1", "a1", "outcome_class"); class != "cancelled" {
		t.Fatalf("cancelled outcome_class=%q", class)
	}
	if pending, err := env.store.PendingCancellationActions(ctx, "p1", 10); err != nil || len(pending) != 0 {
		t.Fatalf("cancelled completion left cancellation obligations=%v err=%v", pending, err)
	}
}

func TestRequestAttemptCancellationBoundaries(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-missing", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing request state=%q err=%v", state, err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-missing", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing activation state=%q err=%v", state, err)
	}
	pending, err := env.store.PendingCancellationActions(ctx, "p1", 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("missing cancellation must not enqueue cancel_actions: pending=%v err=%v", pending, err)
	}
	attKey, err := PoolAttemptKey("p1", "a-missing")
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := env.fake.db[attKey]; exists {
		t.Fatalf("missing cancellation created placeholder hash %q", attKey)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "other-job", Pin{}); !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("wrong job err=%v, want exact ownership conflict", err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); ok || marker != "" {
		t.Fatalf("wrong-job marker=%q ok=%v, want no partial write", marker, ok)
	}
}

func TestAttemptCancellationInputAndPoolRuntimeBoundaries(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	if active, err := env.store.HasPoolRuntimeState(ctx, "p-cancel-only"); err != nil || active {
		t.Fatalf("empty pool runtime state=%v err=%v", active, err)
	}
	if state, err := env.store.RequestAttemptCancellation(ctx, "p-cancel-only", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("cancellation-only request state=%q err=%v", state, err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p-cancel-only", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("cancellation-only activate state=%q err=%v", state, err)
	}
	if active, err := env.store.HasPoolRuntimeState(ctx, "p-cancel-only"); err != nil || active {
		t.Fatalf("missing-attempt pool runtime state=%v err=%v, want false", active, err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "bad{", "a1", "j1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad cancellation pool err=%v, want ErrKey", err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "bad{", "j1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad cancellation attempt err=%v, want ErrKey", err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("empty cancellation job err=%v, want ErrKey", err)
	}
	if _, err := env.store.ActivateAttemptCancellation(ctx, "bad{", "a1", "j1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad activation pool err=%v, want ErrKey", err)
	}
}

func TestCancellationActionRepeatDoesNotOverwriteDeferredRetry(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	retryAt := env.store.NowMs() + 60_000
	key, err := PoolCancelActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("offered activation state=%q err=%v", state, err)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "a1", retryAt, Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("repeated offered activation state=%q err=%v", state, err)
	}
	if score := env.fake.zset(key)["a1"]; score != retryAt {
		t.Fatalf("repeated offered activation overwrote deferred score=%d, want %d", score, retryAt)
	}
}

func TestCleanupCancellationPlaceholderRemovesStatelessAndPreservesStateful(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()

	// Seed a legacy stateless placeholder hash and cancel_actions entry.
	attKey, err := PoolAttemptKey("p1", "a-legacy")
	if err != nil {
		t.Fatal(err)
	}
	cancelKey, err := PoolCancelActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	env.fake.hash(attKey)["job"] = "j-legacy"
	env.fake.hash(attKey)["cancel_pending"] = "1"
	env.fake.zset(cancelKey)["a-legacy"] = env.store.NowMs()

	if active, err := env.store.HasPoolRuntimeState(ctx, "p1"); err != nil || !active {
		t.Fatalf("pool runtime state before cleanup=%v err=%v, want true", active, err)
	}
	cleaned, err := env.store.CleanupCancellationPlaceholder(ctx, "p1", "a-legacy", Pin{})
	if err != nil || !cleaned {
		t.Fatalf("CleanupCancellationPlaceholder(legacy) cleaned=%v err=%v, want true", cleaned, err)
	}
	if _, exists := env.fake.db[attKey]; exists {
		t.Fatalf("legacy placeholder hash %q was not deleted", attKey)
	}
	if _, exists := env.fake.zset(cancelKey)["a-legacy"]; exists {
		t.Fatal("legacy cancel_actions entry was not acknowledged")
	}
	if active, err := env.store.HasPoolRuntimeState(ctx, "p1"); err != nil || active {
		t.Fatalf("pool runtime state after cleanup=%v err=%v, want false", active, err)
	}

	// Stateful attempts must never be deleted or unqueued by placeholder cleanup.
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a-live", "j-live"), Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-live", "j-live", Pin{}); err != nil {
		t.Fatal(err)
	}
	cleaned, err = env.store.CleanupCancellationPlaceholder(ctx, "p1", "a-live", Pin{})
	if err != nil || cleaned {
		t.Fatalf("CleanupCancellationPlaceholder(live) cleaned=%v err=%v, want false", cleaned, err)
	}
	if state, ok := env.attemptField(t, "p1", "a-live", "state"); !ok || state != "offered" {
		t.Fatalf("stateful attempt state=%q ok=%v, want preserved offered", state, ok)
	}
	if _, exists := env.fake.zset(cancelKey)["a-live"]; !exists {
		t.Fatal("stateful cancel_actions entry was unexpectedly removed")
	}
}
