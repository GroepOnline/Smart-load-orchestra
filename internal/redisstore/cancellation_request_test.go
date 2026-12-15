package redisstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestRequestAttemptCancellationMarkerAndCompletionArbitration(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{})
	if err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("request state=%q err=%v, want offered", state, err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); ok || marker == "1" {
		t.Fatalf("pending cancel marker=%q ok=%v, must not be runner-visible before canonical commit", marker, ok)
	}
	if pending, ok := env.attemptField(t, "p1", "a1", "cancel_pending"); !ok || pending != "1" {
		t.Fatalf("pending cancel marker=%q ok=%v, want exact 1", pending, ok)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("activate state=%q err=%v, want offered", state, err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); !ok || marker != "1" {
		t.Fatalf("active cancel marker=%q ok=%v, want exact 1", marker, ok)
	}
	fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttempt(ctx, "p1", "s1", "a1", fence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "natural completion", "", 1, redisstore.Pin{}); !errors.Is(err, redisstore.ErrCancellationRequired) {
		t.Fatalf("natural completion after cancellation marker err=%v, want cancellation-required fail closed", err)
	}
	if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "claimed" {
		t.Fatalf("rejected natural completion state=%q, want claimed", state)
	}
	if err := env.store.CompleteAttempt(ctx, "p1", "s1", "a1", fence, redisstore.OutcomeCancelled, domain.OutcomeClassCancelled, "cancel requested", "", 1, redisstore.Pin{}); err != nil {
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
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-missing", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing request state=%q err=%v", state, err)
	}
	pending, err := env.store.PendingCancellationActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a-missing" {
		t.Fatalf("missing cancellation obligation pending=%v err=%v", pending, err)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "other-job", redisstore.Pin{}); !errors.Is(err, redisstore.ErrAttemptConflict) {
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
	if state, err := env.store.RequestAttemptCancellation(ctx, "p-cancel-only", "a1", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("cancellation-only request state=%q err=%v", state, err)
	}
	if active, err := env.store.HasPoolRuntimeState(ctx, "p-cancel-only"); err != nil || !active {
		t.Fatalf("cancellation-only pool runtime state=%v err=%v, want active", active, err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "bad{", "a1", "j1", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad cancellation pool err=%v, want ErrKey", err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "bad{", "j1", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad cancellation attempt err=%v, want ErrKey", err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("empty cancellation job err=%v, want ErrKey", err)
	}
	if _, err := env.store.ActivateAttemptCancellation(ctx, "bad{", "a1", "j1", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad activation pool err=%v, want ErrKey", err)
	}
}

func TestCancellationActionRepeatDoesNotOverwriteDeferredRetry(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-missing", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing request state=%q err=%v", state, err)
	}
	retryAt := env.store.NowMs() + 60_000
	if err := env.store.DeferCancellationAction(ctx, "p1", "a-missing", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-missing", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing activation state=%q err=%v", state, err)
	}
	key, err := redisstore.PoolCancelActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if score, _ := env.fake.ZSetScore(key, "a-missing"); score >= retryAt {
		t.Fatalf("first missing activation score=%d, want immediate reconciliation evidence before deferred retry %d", score, retryAt)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "a-missing", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-missing", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("repeated missing activation state=%q err=%v", state, err)
	}
	if score, _ := env.fake.ZSetScore(key, "a-missing"); score != retryAt {
		t.Fatalf("repeated missing activation overwrote deferred score=%d, want %d", score, retryAt)
	}

	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("offered activation state=%q err=%v", state, err)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "a1", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("repeated offered activation state=%q err=%v", state, err)
	}
	if score, _ := env.fake.ZSetScore(key, "a1"); score != retryAt {
		t.Fatalf("repeated offered activation overwrote deferred score=%d, want %d", score, retryAt)
	}
}

func TestCancellationRequestBeforeOfferSurvivesOfferCreation(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer request state=%q err=%v", state, err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer activation state=%q err=%v", state, err)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); !ok || marker != "1" {
		t.Fatalf("post-offer cancel marker=%q ok=%v, want exact propagation", marker, ok)
	}
	conflictInput := dispatchOfferInput("p1", "s1", "a2", "other-job")
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a2", "j2", redisstore.Pin{}); err != nil || state != "missing" {
		t.Fatalf("second pre-offer request state=%q err=%v", state, err)
	}
	if _, err := env.store.OfferAttempt(ctx, conflictInput, redisstore.Pin{}); !errors.Is(err, redisstore.ErrAttemptConflict) {
		t.Fatalf("mismatched pre-offer cancellation ownership err=%v, want conflict", err)
	}
}
