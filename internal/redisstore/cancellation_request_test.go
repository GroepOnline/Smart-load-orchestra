package redisstore

import (
	"context"
	"errors"
	"strconv"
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
	pending, err := env.store.PendingCancellationActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a-missing" {
		t.Fatalf("missing cancellation obligation pending=%v err=%v", pending, err)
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
	if active, err := env.store.HasPoolRuntimeState(ctx, "p-cancel-only"); err != nil || !active {
		t.Fatalf("cancellation-only pool runtime state=%v err=%v, want active", active, err)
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
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-missing", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing request state=%q err=%v", state, err)
	}
	retryAt := env.store.NowMs() + 60_000
	if err := env.store.DeferCancellationAction(ctx, "p1", "a-missing", retryAt, Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-missing", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("missing activation state=%q err=%v", state, err)
	}
	key, err := PoolCancelActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if score := env.fake.zset(key)["a-missing"]; score >= retryAt {
		t.Fatalf("first missing activation score=%d, want immediate reconciliation evidence before deferred retry %d", score, retryAt)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "a-missing", retryAt, Pin{}); err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a-missing", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("repeated missing activation state=%q err=%v", state, err)
	}
	if score := env.fake.zset(key)["a-missing"]; score != retryAt {
		t.Fatalf("repeated missing activation overwrote deferred score=%d, want %d", score, retryAt)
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

func TestCancellationRequestBeforeOfferSurvivesOfferCreation(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer request state=%q err=%v", state, err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer activation state=%q err=%v", state, err)
	}
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatal(err)
	}
	if marker, ok := env.attemptField(t, "p1", "a1", "cancel_requested"); !ok || marker != "1" {
		t.Fatalf("post-offer cancel marker=%q ok=%v, want exact propagation", marker, ok)
	}
	conflictInput := dispatchOfferInput("p1", "s1", "a2", "other-job")
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a2", "j2", Pin{}); err != nil || state != "missing" {
		t.Fatalf("second pre-offer request state=%q err=%v", state, err)
	}
	if _, err := env.store.OfferAttempt(ctx, conflictInput, Pin{}); !errors.Is(err, ErrAttemptConflict) {
		t.Fatalf("mismatched pre-offer cancellation ownership err=%v, want conflict", err)
	}
}

func TestCancellationPlaceholderSetsPendingMsBoundedTTLAndOfferPersists(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)

	if err := env.store.SetCancellationPlaceholderTTL(-time.Second); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative placeholder TTL err=%v, want ErrBadInput", err)
	}
	if err := env.store.SetCancellationPlaceholderTTL(500 * time.Microsecond); !errors.Is(err, ErrBadInput) {
		t.Fatalf("sub-ms placeholder TTL err=%v, want ErrBadInput", err)
	}
	if err := env.store.SetCancellationPlaceholderTTL(5 * time.Minute); err != nil {
		t.Fatalf("SetCancellationPlaceholderTTL: %v", err)
	}

	t0 := env.store.NowMs()
	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer request state=%q err=%v", state, err)
	}
	attKey, err := PoolAttemptKey("p1", "a1")
	if err != nil {
		t.Fatal(err)
	}
	if pendingMs, ok := env.attemptField(t, "p1", "a1", "pending_ms"); !ok || pendingMs != strconv.FormatInt(t0, 10) {
		t.Fatalf("pending_ms=%q ok=%v, want %d", pendingMs, ok, t0)
	}
	if gotTTL := env.fake.pttl[attKey]; gotTTL != (5 * time.Minute).Milliseconds() {
		t.Fatalf("placeholder pttl=%d, want %d", gotTTL, (5 * time.Minute).Milliseconds())
	}

	env.clock.Advance(2 * time.Second)
	if state, err := env.store.ActivateAttemptCancellation(ctx, "p1", "a1", "j1", Pin{}); err != nil || state != "missing" {
		t.Fatalf("pre-offer activate state=%q err=%v", state, err)
	}
	if pendingMs, ok := env.attemptField(t, "p1", "a1", "pending_ms"); !ok || pendingMs != strconv.FormatInt(t0, 10) {
		t.Fatalf("pending_ms after activate=%q ok=%v, want preserved %d", pendingMs, ok, t0)
	}
	if gotTTL := env.fake.pttl[attKey]; gotTTL != (5 * time.Minute).Milliseconds() {
		t.Fatalf("placeholder pttl after activate=%d, want %d", gotTTL, (5 * time.Minute).Milliseconds())
	}

	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a1", "j1"), Pin{}); err != nil {
		t.Fatalf("OfferAttempt promoting placeholder: %v", err)
	}
	if _, ok := env.attemptField(t, "p1", "a1", "pending_ms"); ok {
		t.Fatal("pending_ms remained after OfferAttempt promoted placeholder")
	}
	if _, hasTTL := env.fake.pttl[attKey]; hasTTL {
		t.Fatalf("OfferAttempt did not clear placeholder TTL: pttl=%d", env.fake.pttl[attKey])
	}
	if err := env.store.SetCancellationPlaceholderTTL(0); err != nil {
		t.Fatalf("reset placeholder TTL: %v", err)
	}
}

func TestCleanupCancellationPlaceholderAtomicity(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	seedDispatchAdmissionSystem(t, env, "p1", "s1", 1)

	if state, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-stale", "j-stale", Pin{}); err != nil || state != "missing" {
		t.Fatalf("request stale state=%q err=%v", state, err)
	}
	cleaned, err := env.store.CleanupCancellationPlaceholder(ctx, "p1", "a-stale", Pin{})
	if err != nil || !cleaned {
		t.Fatalf("cleanup stale placeholder cleaned=%v err=%v, want true", cleaned, err)
	}
	attKey, _ := PoolAttemptKey("p1", "a-stale")
	if _, exists := env.fake.db[attKey]; exists {
		t.Fatal("stale placeholder hash survived cleanup")
	}
	if active, err := env.store.HasPoolRuntimeState(ctx, "p1"); err != nil || active {
		t.Fatalf("pool runtime state after stale cleanup=%v err=%v, want false", active, err)
	}

	// TTL-expired hash (absent hash, orphaned cancel_actions entry) still cleans up.
	cancelKey, _ := PoolCancelActionsKey("p1")
	env.fake.mu.Lock()
	env.fake.zset(cancelKey)["a-expired"] = env.store.NowMs()
	env.fake.mu.Unlock()
	cleaned, err = env.store.CleanupCancellationPlaceholder(ctx, "p1", "a-expired", Pin{})
	if err != nil || !cleaned {
		t.Fatalf("cleanup expired placeholder cleaned=%v err=%v, want true", cleaned, err)
	}
	if active, err := env.store.HasPoolRuntimeState(ctx, "p1"); err != nil || active {
		t.Fatalf("pool runtime state after expired cleanup=%v err=%v, want false", active, err)
	}

	// A real offered attempt must never be deleted or dropped from cancel_actions.
	if _, err := env.store.OfferAttempt(ctx, dispatchOfferInput("p1", "s1", "a-live", "j-live"), Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.RequestAttemptCancellation(ctx, "p1", "a-live", "j-live", Pin{}); err != nil {
		t.Fatal(err)
	}
	cleaned, err = env.store.CleanupCancellationPlaceholder(ctx, "p1", "a-live", Pin{})
	if err != nil || cleaned {
		t.Fatalf("cleanup live attempt cleaned=%v err=%v, want false", cleaned, err)
	}
	if state, ok := env.attemptField(t, "p1", "a-live", "state"); !ok || state != "offered" {
		t.Fatalf("live attempt state=%q ok=%v, want offered", state, ok)
	}
	if pending, err := env.store.PendingCancellationActions(ctx, "p1", 10); err != nil || len(pending) != 1 || pending[0] != "a-live" {
		t.Fatalf("live attempt cancel_actions=%v err=%v, want [a-live]", pending, err)
	}

	if _, err := env.store.CleanupCancellationPlaceholder(ctx, "bad{", "a1", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if _, err := env.store.CleanupCancellationPlaceholder(ctx, "p1", "bad{", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad attempt err=%v, want ErrKey", err)
	}
}
