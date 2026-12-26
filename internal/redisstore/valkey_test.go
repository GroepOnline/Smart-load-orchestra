package redisstore

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func mustPoolBudgetActionsKey(t *testing.T, poolID string) string {
	t.Helper()
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// TestRealValkey runs the embedded Lua against a real server when a binary is
// available (CHEF_TEST_VALKEY_BIN, then PATH). All mandated branch coverage
// lives in the fake tests; this run proves the Lua text itself is correct.
func TestRealValkey(t *testing.T) {
	bin := os.Getenv("CHEF_TEST_VALKEY_BIN")
	if bin == "" {
		for _, name := range []string{"valkey-server", "redis-server"} {
			if path, err := exec.LookPath(name); err == nil {
				bin = path
				break
			}
		}
	}
	if bin == "" {
		t.Skip("no valkey-server/redis-server binary available")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	dir := t.TempDir()
	portStr := strconv.Itoa(port)
	cmd := exec.CommandContext(t.Context(), bin,
		"--port", portStr,
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "yes",
		"--appendfsync", "always",
		"--dir", dir,
		"--daemonize", "no",
		"--enable-debug-command", "no",
		"--loglevel", "warning",
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

	addr := "127.0.0.1:" + portStr
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("valkey did not come up")
		case <-time.After(50 * time.Millisecond):
		}
	}

	clock := newTestClock()
	standalonePin := NewStandalonePin(client)
	store, err := NewStore(standalonePin, clock)
	if err != nil {
		t.Fatal(err)
	}
	entities, err := NewEntityStore(standalonePin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	durableEntities, err := NewEntityStore(standalonePin, clock, Pin{Local: 1, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	claimWithTTL := func(poolID, sysID, attemptID string, leaseTTL time.Duration, claimReq string, pin Pin) (int64, int64, error) {
		leaseExpiresAt, err := store.LeaseExpiryMs(leaseTTL)
		if err != nil {
			return 0, 0, err
		}
		return store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, leaseExpiresAt, claimReq, pin)
	}
	renewWithTTL := func(poolID, sysID, attemptID string, fence int64, leaseTTL time.Duration, pin Pin) (int64, error) {
		leaseExpiresAt, err := store.LeaseExpiryMs(leaseTTL)
		if err != nil {
			return 0, err
		}
		return store.RenewLeaseAt(ctx, poolID, sysID, attemptID, fence, leaseExpiresAt, pin)
	}

	sysKey, _ := PoolSystemKey("rv", "s1")
	attKey, _ := PoolAttemptKey("rv", "a1")
	budKey, _ := BudgetKey("rb")

	if err := client.HSet(ctx, sysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, attKey, "state", "offered", "kind", "cd", "lease_exp", clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, budKey, "limit", 100).Err(); err != nil {
		t.Fatal(err)
	}

	fence, exp, err := claimWithTTL("rv", "s1", "a1", 20*time.Second, "",
		Pin{Local: 1, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("real claim: %v", err)
	}
	if fence != 1 || exp != clock.Now().UnixMilli()+20_000 {
		t.Fatalf("fence=%d exp=%d", fence, exp)
	}
	actionsKey := mustPoolBudgetActionsKey(t, "rv")
	if got, err := client.ZScore(ctx, actionsKey, "a1").Result(); err != nil || int64(got) != clock.Now().UnixMilli() {
		t.Fatalf("claim lifecycle action score=%v err=%v, want %d", got, err, clock.Now().UnixMilli())
	}
	if acked, err := store.AckLifecycleAction(ctx, "rv", "a1", "offered", Pin{}); err != nil || acked {
		t.Fatalf("stale offered lifecycle ack=%v err=%v, want false nil", acked, err)
	}
	if acked, err := store.AckLifecycleAction(ctx, "rv", "a1", "claimed", Pin{}); err != nil || !acked {
		t.Fatalf("exact claimed lifecycle ack=%v err=%v, want true nil", acked, err)
	}
	if _, err := renewWithTTL("rv", "s1", "a1", fence, 45*time.Second, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatalf("real renew: %v", err)
	}
	if got, err := client.ZScore(ctx, actionsKey, "a1").Result(); err != nil || int64(got) != clock.Now().UnixMilli() {
		t.Fatalf("first renew lifecycle action score=%v err=%v, want %d", got, err, clock.Now().UnixMilli())
	}
	if _, err := renewWithTTL("rv", "s1", "a1", fence+9, time.Second, Pin{}); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("real stale renew: %v", err)
	}
	if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "rv", "s1", "a1", fence, OutcomeFailed, domain.OutcomeClassFailed, "boom", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("real complete: %v", err)
	}
	if got := client.HGet(ctx, attKey, "state").Val(); got != "failed" {
		t.Fatalf("state=%q", got)
	}
	if got := client.HGet(ctx, attKey, "outcome_class").Val(); got != "failed" {
		t.Fatalf("outcome_class=%q", got)
	}
	if got := client.HGet(ctx, sysKey, "err_streak").Val(); got != "1" {
		t.Fatalf("err_streak=%q", got)
	}

	cancelKey, _ := PoolAttemptKey("rv", "a-cancel")
	cancelLease := clock.Now().Add(time.Minute).UnixMilli()
	if err := client.HSet(ctx, cancelKey, "state", "offered", "kind", "cd", "job", "j-cancel", "sys", "s1", "capacity_reserved", "1", "lease_exp", cancelLease).Err(); err != nil {
		t.Fatal(err)
	}
	ctrKey, _ := PoolCtrKey("rv")
	if err := client.HSet(ctx, ctrKey, "reserved:s1", 1).Err(); err != nil {
		t.Fatal(err)
	}
	leasesKey, _ := PoolLeasesKey("rv")
	if err := client.ZAdd(ctx, leasesKey, redis.Z{Score: float64(cancelLease), Member: "a-cancel"}).Err(); err != nil {
		t.Fatal(err)
	}
	offersKey, _ := PoolSystemOffersKey("rv", "s1")
	if err := client.ZAdd(ctx, offersKey, redis.Z{Score: float64(cancelLease), Member: "a-cancel"}).Err(); err != nil {
		t.Fatal(err)
	}
	state, err := store.RequestAttemptCancellation(ctx, "rv", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "offered" {
		t.Fatalf("real cancellation request state=%q err=%v, want offered", state, err)
	}
	if got := client.HGet(ctx, cancelKey, "cancel_requested").Val(); got != "" {
		t.Fatalf("pending cancellation was runner-visible before activation: %q", got)
	}
	state, err = store.ActivateAttemptCancellation(ctx, "rv", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "offered" {
		t.Fatalf("real cancellation activation state=%q err=%v, want offered", state, err)
	}
	if got := client.HGet(ctx, cancelKey, "cancel_requested").Val(); got != "1" {
		t.Fatalf("real cancellation marker=%q", got)
	}
	cancelActionsKey, err := PoolCancelActionsKey("rv")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZScore(ctx, cancelActionsKey, "a-cancel").Err(); err != nil {
		t.Fatalf("real cancellation propagation obligation missing: %v", err)
	}
	state, err = store.CancelOfferedAttempt(ctx, "rv", "s1", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "cancelled" {
		t.Fatalf("real cancellation state=%q err=%v, want cancelled", state, err)
	}
	if got := client.HGet(ctx, cancelKey, "outcome_reason").Val(); got != "canonical_job_cancelled" {
		t.Fatalf("real cancellation reason=%q", got)
	}
	if got := client.HGet(ctx, ctrKey, "reserved:s1").Val(); got != "0" {
		t.Fatalf("real cancellation reserved capacity=%q", got)
	}
	if err := client.ZScore(ctx, actionsKey, "a-cancel").Err(); err != nil {
		t.Fatalf("real cancellation did not queue reconciliation: %v", err)
	}
	if err := client.ZScore(ctx, cancelActionsKey, "a-cancel").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("real fulfilled cancellation obligation err=%v, want redis.Nil", err)
	}
	if err := client.ZScore(ctx, offersKey, "a-cancel").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("real cancelled offer remained in offer index err=%v, want redis.Nil", err)
	}

	if _, _, err := entities.ReserveBudget(ctx, "rb", "r1", 30, clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatalf("real reserve: %v", err)
	}
	if _, _, err := durableEntities.SettleBudget(ctx, "rb", "r1", 25); err != nil {
		t.Fatalf("real settle: %v", err)
	}
	applied, spent, err := entities.SettleBudget(ctx, "rb", "r1", 25)
	if err != nil || applied || spent != 25 {
		t.Fatalf("real idempotent settle applied=%v spent=%d err=%v", applied, spent, err)
	}

	// NOSCRIPT path on a real server after SCRIPT FLUSH.
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	att2, _ := PoolAttemptKey("rv", "a2")
	if err := client.HSet(ctx, att2, "state", "offered", "kind", "cd", "lease_exp", clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := claimWithTTL("rv", "s1", "a2", time.Second, "", Pin{}); err != nil {
		t.Fatalf("claim after real SCRIPT FLUSH: %v", err)
	}
	clock.Advance(time.Second)
	reaped, err := store.ReapExpiredLeases(ctx, "rv", 1, Pin{})
	if err != nil || len(reaped) != 1 || reaped[0] != "a2" {
		t.Fatalf("reap %v: %v", reaped, err)
	}

	// Lease re-check and key/ARGV shape checks in the real Lua text.
	att3, _ := PoolAttemptKey("rv", "a3")
	if err := client.HSet(ctx, att3, "state", "offered", "kind", "cd", "lease_exp", clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := claimWithTTL("rv", "s1", "a3", time.Minute, "", Pin{}); err != nil {
		t.Fatalf("claim a3: %v", err)
	}
	ctr, sys, _, leases, err := poolKeys("rv", "s1", "a3")
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now().UnixMilli()
	live, err := store.pin.Run(ctx, ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3}, []any{now, "a3"}, Pin{})
	if items, ok := live.([]interface{}); err != nil || !ok || len(items) != 0 {
		t.Fatalf("reap of a live lease=%v err=%v, want none", live, err)
	}
	if got := client.HGet(ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("live lease state=%q, want claimed", got)
	}
	if err := client.ZAdd(ctx, leases, redis.Z{Score: float64(now - 1), Member: "bad{1}"}).Err(); err != nil {
		t.Fatal(err)
	}
	if reaped, err := store.ReapExpiredLeases(ctx, "rv", 1, Pin{}); err != nil || len(reaped) != 0 {
		t.Fatalf("reap of an unaddressable member=%v err=%v, want none", reaped, err)
	}
	if err := client.ZScore(ctx, leases, "bad{1}").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("unaddressable member still leased: %v", err)
	}
	if got := client.HGet(ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("a3 state=%q after dropping an unaddressable member, want claimed", got)
	}
	for name, call := range map[string]struct {
		script *Script
		keys   []string
		args   []any
	}{
		"reap":     {ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3}, []any{now, "a9"}},
		"strays":   {ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3}, []any{now, "a3", "a9"}},
		"claim":    {ClaimAttempt, []string{ctr, sys, att3, leases, actionsKey}, []any{now, 1000, "s1", "a9"}},
		"renew":    {RenewLease, []string{sys, att3, leases, actionsKey}, []any{now, 1000, 1, "s9", "a3"}},
		"complete": {CompleteAttempt, []string{ctr, att3, leases, sys, mustPoolBudgetActionsKey(t, "rv")}, []any{now, 1, "s1", "a9", "failed", "", 1, "failed", "", "", "", ""}},
	} {
		if _, err := store.pin.Run(ctx, call.script, call.keys, call.args, Pin{}); !errors.Is(err, ErrBadInput) {
			t.Fatalf("real %s shape mismatch err=%v, want ErrBadInput", name, err)
		}
	}

	for _, id := range []string{"r2", "r3"} {
		if _, _, err := entities.ReserveBudget(ctx, "rb", id, 10, clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if released, err := store.BudgetRelease(ctx, "rb", "r2", Pin{}); err != nil || !released {
		t.Fatalf("release %v: %v", released, err)
	}
	clock.Advance(time.Second)
	if count, err := store.ReapExpiredReservations(ctx, "rb", 1, Pin{}); err != nil || count != 1 {
		t.Fatalf("reap %d: %v", count, err)
	}

	t.Run("legacy completion snapshots and queues budget once", func(t *testing.T) {
		const pool, attempt, budget = "legacy", "a1", "rb"
		sys, _ := PoolSystemKey(pool, "s1")
		att, _ := PoolAttemptKey(pool, attempt)
		if err := client.HSet(ctx, sys, "status", "online").Err(); err != nil {
			t.Fatal(err)
		}
		if err := client.HSet(ctx, att, "state", "offered", "kind", "cd", "lease_exp", clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
			t.Fatal(err)
		}
		fence, _, err := claimWithTTL(pool, "s1", attempt, time.Minute, "", Pin{})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, "s1", attempt, fence+1, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, budget, Pin{}); !errors.Is(err, ErrFenceMismatch) {
			t.Fatalf("stale completion = %v, want fence mismatch", err)
		}
		if err := client.HGet(ctx, att, "budget_id").Err(); !errors.Is(err, redis.Nil) {
			t.Fatalf("stale completion wrote a budget snapshot: %v", err)
		}
		if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, "s1", attempt, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, budget, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
			t.Fatal(err)
		}
		if got, err := client.HGet(ctx, att, "budget_id").Result(); err != nil || got != budget {
			t.Fatalf("budget snapshot = %q, err = %v, want %q", got, err, budget)
		}
		if pending, err := store.PendingBudgetActions(ctx, pool, 10); err != nil || len(pending) != 1 || pending[0] != attempt {
			t.Fatalf("pending actions = %v, err = %v, want %q", pending, err, attempt)
		}
		if err := store.AckBudgetAction(ctx, pool, attempt, Pin{}); err != nil {
			t.Fatal(err)
		}
		if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, "s1", attempt, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "changed", Pin{}); err != nil {
			t.Fatal(err)
		}
		if pending, err := store.PendingBudgetActions(ctx, pool, 10); err != nil || len(pending) != 0 {
			t.Fatalf("replayed completion queued actions: %v, err = %v", pending, err)
		}
		if got, err := client.HGet(ctx, att, "budget_id").Result(); err != nil || got != budget {
			t.Fatalf("replay changed budget snapshot to %q, err = %v", got, err)
		}
	})

	t.Run("claimed budget survives generic expiry and replays", func(t *testing.T) {
		const pool = "rv-budget"
		sysKey, _ := PoolSystemKey(pool, "s1")
		if err := client.HSet(ctx, sysKey, "status", "online").Err(); err != nil {
			t.Fatal(err)
		}
		const completed, interrupted = "a-budget-done", "a-budget-interrupted"
		pin := Pin{Local: 1, Timeout: time.Second}
		pinnedEntities, err := NewEntityStore(standalonePin, clock, pin)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{completed, interrupted} {
			key, _ := PoolAttemptKey(pool, id)
			if err := client.HSet(ctx, key, "state", "offered", "kind", "cd", "lease_exp", clock.Now().Add(time.Minute).UnixMilli(), "budget_id", "rb").Err(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := pinnedEntities.ReserveBudget(ctx, "rb", id, 1, clock.Now().Add(time.Second).UnixMilli()); err != nil {
				t.Fatal(err)
			}
			fence, expiry, err := claimWithTTL(pool, "s1", id, 2*time.Second, "request-"+id, pin)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := store.ExtendBudgetReservation(ctx, "rb", id, expiry, pin); err != nil || got != expiry {
				t.Fatalf("promoted expiry=%d want=%d err=%v", got, expiry, err)
			}
			if got, err := store.ExtendBudgetReservation(ctx, "rb", id, expiry-1, pin); err != nil || got != expiry {
				t.Fatalf("monotonic expiry=%d want=%d err=%v", got, expiry, err)
			}
			if id == completed {
				if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, "s1", id, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", pin); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, _, err := pinnedEntities.ReserveBudget(ctx, "rb", "unclaimed", 1, clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		clock.Advance(3 * time.Second)
		if got, err := store.ReapExpiredReservations(ctx, "rb", 10, pin); err != nil || got != 1 {
			t.Fatalf("generic reap=%d err=%v, want only unclaimed", got, err)
		}
		if ids, err := store.ReapExpiredLeases(ctx, pool, 10, pin); err != nil || len(ids) != 1 || ids[0] != interrupted {
			t.Fatalf("fenced leases=%v, err=%v", ids, err)
		}
		if pending, err := store.PendingBudgetActions(ctx, pool, 10); err != nil || len(pending) != 2 {
			t.Fatalf("pending actions=%v, err=%v", pending, err)
		}
		if applied, _, err := pinnedEntities.SettleBudget(ctx, "rb", completed, 1); err != nil || !applied {
			t.Fatalf("settle applied=%v, err=%v", applied, err)
		}
		if applied, _, err := pinnedEntities.SettleBudget(ctx, "rb", completed, 1); err != nil || applied {
			t.Fatalf("settle replay applied=%v, err=%v", applied, err)
		}
		if released, err := store.BudgetRelease(ctx, "rb", interrupted, pin); err != nil || !released {
			t.Fatalf("release=%v, err=%v", released, err)
		}
		for _, id := range []string{completed, interrupted} {
			if err := store.AckBudgetAction(ctx, pool, id, pin); err != nil {
				t.Fatal(err)
			}
		}
		if pending, err := store.PendingBudgetActions(ctx, pool, 10); err != nil || len(pending) != 0 {
			t.Fatalf("acked actions=%v, err=%v", pending, err)
		}
	})
}
