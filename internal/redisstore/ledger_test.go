package redisstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLedgerRetentionConfigValidation(t *testing.T) {
	env := newEnv(t, nil)
	if err := (LedgerRetentionConfig{MaxEntries: -1}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative MaxEntries err=%v, want ErrBadInput", err)
	}
	if err := (LedgerRetentionConfig{MinRetention: -time.Millisecond}).Validate(); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative MinRetention err=%v, want ErrBadInput", err)
	}
	if err := env.store.SetLedgerRetention(LedgerRetentionConfig{MaxEntries: -1}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Store.SetLedgerRetention err=%v, want ErrBadInput", err)
	}
	entities, err := NewEntityStore(NewStandalonePin(newClient(t, env.fake.addr)), env.clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.SetLedgerRetention(LedgerRetentionConfig{MinRetention: -time.Second}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("EntityStore.SetLedgerRetention err=%v, want ErrBadInput", err)
	}
}

func TestBudgetSettleIndexesAndPrunesWithIdempotencyWindow(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b1", 10000)
	if err := env.entities.SetLedgerRetention(LedgerRetentionConfig{
		MaxEntries:   3,
		MinRetention: 60 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	settledKey, err := BudgetSettledKey("b1")
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := BudgetSettledIndexKey("b1")
	if err != nil {
		t.Fatal(err)
	}

	settle := func(id string, units int64) (bool, int64) {
		t.Helper()
		if _, _, err := env.reserveWithTTL(ctx, "b1", id, units, time.Minute); err != nil {
			t.Fatalf("reserve %s: %v", id, err)
		}
		applied, spent, err := env.entities.SettleBudget(ctx, "b1", id, units)
		if err != nil {
			t.Fatalf("settle %s: %v", id, err)
		}
		return applied, spent
	}

	// Settle 4 reservations within the 60s idempotency window: none may be pruned despite MaxEntries=3.
	t0 := env.clock.Now().UnixMilli()
	for i := 1; i <= 4; i++ {
		applied, _ := settle(fmt.Sprintf("r%d", i), 10)
		if !applied {
			t.Fatalf("r%d applied=false, want true", i)
		}
		env.clock.Advance(2 * time.Second)
	}
	if got := len(env.fake.zsets[idxKey]); got != 4 {
		t.Fatalf("settled_idx len=%d, want 4 (protected by idempotency window)", got)
	}
	if got := len(env.fake.db[settledKey]); got != 4 {
		t.Fatalf("settled hash len=%d, want 4", got)
	}
	wantFirstMember := fmt.Sprintf("%016d:r1", t0)
	if score, ok := env.fake.zsets[idxKey][wantFirstMember]; !ok || score != 0 {
		t.Fatalf("missing or bad score for %q: ok=%v score=%d", wantFirstMember, ok, score)
	}

	// Idempotent replay of r1 must not double-charge spent or duplicate index entries.
	applied, spent, err := env.entities.SettleBudget(ctx, "b1", "r1", 10)
	if err != nil || applied || spent != 40 {
		t.Fatalf("replay r1: applied=%v spent=%d err=%v, want false/40/nil", applied, spent, err)
	}
	if got := len(env.fake.zsets[idxKey]); got != 4 {
		t.Fatalf("settled_idx len after replay=%d, want 4", got)
	}

	// Advance past the 60s idempotency window for r1..r4 and settle r5 -> r1 and r2 must be pruned.
	env.clock.Advance(65 * time.Second)
	applied, spent = settle("r5", 10)
	if !applied || spent != 50 {
		t.Fatalf("r5: applied=%v spent=%d, want true/50", applied, spent)
	}
	if got := len(env.fake.zsets[idxKey]); got != 3 {
		t.Fatalf("settled_idx len after prune=%d, want 3", got)
	}
	if got := len(env.fake.db[settledKey]); got != 3 {
		t.Fatalf("settled hash len after prune=%d, want 3", got)
	}
	for _, pruned := range []string{"r1", "r2"} {
		if _, ok := env.fake.db[settledKey][pruned]; ok {
			t.Fatalf("expected %s to be pruned from settled hash", pruned)
		}
	}
	for _, kept := range []string{"r3", "r4", "r5"} {
		if _, ok := env.fake.db[settledKey][kept]; !ok {
			t.Fatalf("expected %s to remain in settled hash", kept)
		}
	}
}

func TestBudgetSettlePruningIsBoundedPerWrite(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b2", 100000)
	if err := env.entities.SetLedgerRetention(LedgerRetentionConfig{
		MaxEntries:   5,
		MinRetention: 30 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	idxKey, err := BudgetSettledIndexKey("b2")
	if err != nil {
		t.Fatal(err)
	}
	settledKey, err := BudgetSettledKey("b2")
	if err != nil {
		t.Fatal(err)
	}

	// Accumulate 75 entries inside the retention window.
	for i := range 75 {
		id := fmt.Sprintf("r_%03d", i)
		if _, _, err := env.reserveWithTTL(ctx, "b2", id, 1, time.Minute); err != nil {
			t.Fatal(err)
		}
		if _, _, err := env.entities.SettleBudget(ctx, "b2", id, 1); err != nil {
			t.Fatal(err)
		}
		env.clock.Advance(10 * time.Millisecond)
	}
	if got := len(env.fake.zsets[idxKey]); got != 75 {
		t.Fatalf("accumulated idx len=%d, want 75", got)
	}

	// Advance past retention window and settle one more: at most 64 entries may be evicted in one call.
	env.clock.Advance(40 * time.Second)
	if _, _, err := env.reserveWithTTL(ctx, "b2", "r_trigger_1", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b2", "r_trigger_1", 1); err != nil {
		t.Fatal(err)
	}
	// 75 + 1 - 64 = 12 entries remaining after bounded batch of 64.
	if got := len(env.fake.zsets[idxKey]); got != 12 {
		t.Fatalf("idx len after first bounded prune=%d, want 12", got)
	}
	if got := len(env.fake.db[settledKey]); got != 12 {
		t.Fatalf("settled hash len after first bounded prune=%d, want 12", got)
	}

	// Next settle evicts the remaining excess (12 + 1 - 5 = 8 old entries) down to MaxEntries=5.
	env.clock.Advance(10 * time.Millisecond)
	if _, _, err := env.reserveWithTTL(ctx, "b2", "r_trigger_2", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b2", "r_trigger_2", 1); err != nil {
		t.Fatal(err)
	}
	if got := len(env.fake.zsets[idxKey]); got != 5 {
		t.Fatalf("idx len after second prune=%d, want 5", got)
	}
	if got := len(env.fake.db[settledKey]); got != 5 {
		t.Fatalf("settled hash len after second prune=%d, want 5", got)
	}
}

func TestEntityStoreSettleBudgetPopulatesIndexAndPrunes(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b3", 1000)
	entities, err := NewEntityStore(NewStandalonePin(newClient(t, env.fake.addr)), env.clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.SetLedgerRetention(LedgerRetentionConfig{
		MaxEntries:   2,
		MinRetention: 10 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	idxKey, _ := BudgetSettledIndexKey("b3")
	settledKey, _ := BudgetSettledKey("b3")
	for _, id := range []string{"e1", "e2", "e3"} {
		exp := env.clock.Now().Add(time.Minute).UnixMilli()
		if _, _, err := entities.ReserveBudget(ctx, "b3", id, 5, exp); err != nil {
			t.Fatal(err)
		}
		if applied, _, err := entities.SettleBudget(ctx, "b3", id, 5); err != nil || !applied {
			t.Fatalf("settle %s: applied=%v err=%v", id, applied, err)
		}
		env.clock.Advance(15 * time.Second)
	}
	if got := len(env.fake.zsets[idxKey]); got != 2 {
		t.Fatalf("idx len=%d, want 2", got)
	}
	if got := len(env.fake.db[settledKey]); got != 2 {
		t.Fatalf("settled len=%d, want 2", got)
	}
	if _, ok := env.fake.db[settledKey]["e1"]; ok {
		t.Fatalf("expected e1 to be pruned")
	}
}

func TestSetLedgerRetentionConcurrentSettle(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b_race", 100000)
	entities, err := NewEntityStore(NewStandalonePin(newClient(t, env.fake.addr)), env.clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}

	const iterations = 25
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range iterations {
			_ = env.store.SetLedgerRetention(LedgerRetentionConfig{
				MaxEntries:   int64(10 + i),
				MinRetention: time.Duration(i) * time.Second,
			})
			_ = env.entities.SetLedgerRetention(LedgerRetentionConfig{
				MaxEntries:   int64(10 + i),
				MinRetention: time.Duration(i) * time.Second,
			})
			_ = entities.SetLedgerRetention(LedgerRetentionConfig{
				MaxEntries:   int64(10 + i),
				MinRetention: time.Duration(i) * time.Second,
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := range iterations {
			id := fmt.Sprintf("s_%d", i)
			if _, _, err := env.reserveWithTTL(ctx, "b_race", id, 1, time.Minute); err != nil {
				t.Errorf("reserve %s: %v", id, err)
				return
			}
			if _, _, err := env.entities.SettleBudget(ctx, "b_race", id, 1); err != nil {
				t.Errorf("settle %s: %v", id, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range iterations {
			id := fmt.Sprintf("e_%d", i)
			exp := env.clock.Now().Add(time.Minute).UnixMilli()
			if _, _, err := entities.ReserveBudget(ctx, "b_race", id, 1, exp); err != nil {
				t.Errorf("entity reserve %s: %v", id, err)
				return
			}
			if _, _, err := entities.SettleBudget(ctx, "b_race", id, 1); err != nil {
				t.Errorf("entity settle %s: %v", id, err)
				return
			}
		}
	}()
	wg.Wait()
}
