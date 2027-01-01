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

type realValkeyEnv struct {
	ctx             context.Context
	client          *redis.Client
	clock           *testClock
	standalonePin   *StandalonePin
	store           *Store
	entities        *EntityStore
	durableEntities *EntityStore
}

func findRealValkeyBin() string {
	if bin := os.Getenv("CHEF_TEST_VALKEY_BIN"); bin != "" {
		return bin
	}
	for _, name := range []string{"valkey-server", "redis-server"} {
		if path, err := exec.LookPath(name); err == nil {
			return path
		}
	}
	return ""
}

func startRealValkeyEnv(t *testing.T) *realValkeyEnv {
	t.Helper()
	bin := findRealValkeyBin()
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

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:" + portStr})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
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
	return &realValkeyEnv{
		ctx:             ctx,
		client:          client,
		clock:           clock,
		standalonePin:   standalonePin,
		store:           store,
		entities:        entities,
		durableEntities: durableEntities,
	}
}

func (e *realValkeyEnv) claimWithTTL(poolID, sysID, attemptID string, leaseTTL time.Duration, claimReq string, pin Pin) (int64, int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, 0, err
	}
	return e.store.ClaimAttemptWithRecoveryAt(e.ctx, poolID, sysID, attemptID, leaseExpiresAt, claimReq, pin)
}

func (e *realValkeyEnv) renewWithTTL(poolID, sysID, attemptID string, fence int64, leaseTTL time.Duration, pin Pin) (int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, err
	}
	return e.store.RenewLeaseAt(e.ctx, poolID, sysID, attemptID, fence, leaseExpiresAt, pin)
}

// TestRealValkey runs the embedded Lua against a real server when a binary is
// available (CHEF_TEST_VALKEY_BIN, then PATH). All mandated branch coverage
// lives in the fake tests; this run proves the Lua text itself is correct.
func TestRealValkey(t *testing.T) {
	env := startRealValkeyEnv(t)
	actionsKey := testRealValkeyClaimRenewComplete(t, env)
	testRealValkeyCancellationLifecycle(t, env, actionsKey)
	testRealValkeyBudgetAndScriptFlush(t, env)
	testRealValkeyReapAndShapeChecks(t, env, actionsKey)
	t.Run("legacy completion snapshots and queues budget once", func(t *testing.T) {
		testRealValkeyLegacyBudgetSnapshot(t, env)
	})
	t.Run("claimed budget survives generic expiry and replays", func(t *testing.T) {
		testRealValkeyClaimedBudgetReplay(t, env)
	})
}

func testRealValkeyClaimRenewComplete(t *testing.T, env *realValkeyEnv) string {
	t.Helper()
	sysKey, _ := PoolSystemKey("rv", "s1")
	attKey, _ := PoolAttemptKey("rv", "a1")
	budKey, _ := BudgetKey("rb")

	if err := env.client.HSet(env.ctx, sysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	if err := env.client.HSet(env.ctx, attKey, "state", "offered", "kind", "cd", "lease_exp", env.clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := env.client.HSet(env.ctx, budKey, "limit", 100).Err(); err != nil {
		t.Fatal(err)
	}

	fence, exp, err := env.claimWithTTL("rv", "s1", "a1", 20*time.Second, "",
		Pin{Local: 1, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("real claim: %v", err)
	}
	if fence != 1 || exp != env.clock.Now().UnixMilli()+20_000 {
		t.Fatalf("fence=%d exp=%d", fence, exp)
	}
	actionsKey := mustPoolBudgetActionsKey(t, "rv")
	if got, err := env.client.ZScore(env.ctx, actionsKey, "a1").Result(); err != nil || int64(got) != env.clock.Now().UnixMilli() {
		t.Fatalf("claim lifecycle action score=%v err=%v, want %d", got, err, env.clock.Now().UnixMilli())
	}
	if acked, err := env.store.AckLifecycleAction(env.ctx, "rv", "a1", "offered", Pin{}); err != nil || acked {
		t.Fatalf("stale offered lifecycle ack=%v err=%v, want false nil", acked, err)
	}
	if acked, err := env.store.AckLifecycleAction(env.ctx, "rv", "a1", "claimed", Pin{}); err != nil || !acked {
		t.Fatalf("exact claimed lifecycle ack=%v err=%v, want true nil", acked, err)
	}
	if _, err := env.renewWithTTL("rv", "s1", "a1", fence, 45*time.Second, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatalf("real renew: %v", err)
	}
	if got, err := env.client.ZScore(env.ctx, actionsKey, "a1").Result(); err != nil || int64(got) != env.clock.Now().UnixMilli() {
		t.Fatalf("first renew lifecycle action score=%v err=%v, want %d", got, err, env.clock.Now().UnixMilli())
	}
	if _, err := env.renewWithTTL("rv", "s1", "a1", fence+9, time.Second, Pin{}); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("real stale renew: %v", err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, "rv", "s1", "a1", fence, OutcomeFailed, domain.OutcomeClassFailed, "boom", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("real complete: %v", err)
	}
	if got := env.client.HGet(env.ctx, attKey, "state").Val(); got != "failed" {
		t.Fatalf("state=%q", got)
	}
	if got := env.client.HGet(env.ctx, attKey, "outcome_class").Val(); got != "failed" {
		t.Fatalf("outcome_class=%q", got)
	}
	if got := env.client.HGet(env.ctx, sysKey, "err_streak").Val(); got != "1" {
		t.Fatalf("err_streak=%q", got)
	}
	return actionsKey
}

func testRealValkeyCancellationLifecycle(t *testing.T, env *realValkeyEnv, actionsKey string) {
	t.Helper()
	cancelKey, _ := PoolAttemptKey("rv", "a-cancel")
	cancelLease := env.clock.Now().Add(time.Minute).UnixMilli()
	if err := env.client.HSet(env.ctx, cancelKey, "state", "offered", "kind", "cd", "job", "j-cancel", "sys", "s1", "capacity_reserved", "1", "lease_exp", cancelLease).Err(); err != nil {
		t.Fatal(err)
	}
	ctrKey, _ := PoolCtrKey("rv")
	if err := env.client.HSet(env.ctx, ctrKey, "reserved:s1", 1).Err(); err != nil {
		t.Fatal(err)
	}
	leasesKey, _ := PoolLeasesKey("rv")
	if err := env.client.ZAdd(env.ctx, leasesKey, redis.Z{Score: float64(cancelLease), Member: "a-cancel"}).Err(); err != nil {
		t.Fatal(err)
	}
	offersKey, _ := PoolSystemOffersKey("rv", "s1")
	if err := env.client.ZAdd(env.ctx, offersKey, redis.Z{Score: float64(cancelLease), Member: "a-cancel"}).Err(); err != nil {
		t.Fatal(err)
	}
	state, err := env.store.RequestAttemptCancellation(env.ctx, "rv", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "offered" {
		t.Fatalf("real cancellation request state=%q err=%v, want offered", state, err)
	}
	if got := env.client.HGet(env.ctx, cancelKey, "cancel_requested").Val(); got != "" {
		t.Fatalf("pending cancellation was runner-visible before activation: %q", got)
	}
	state, err = env.store.ActivateAttemptCancellation(env.ctx, "rv", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "offered" {
		t.Fatalf("real cancellation activation state=%q err=%v, want offered", state, err)
	}
	if got := env.client.HGet(env.ctx, cancelKey, "cancel_requested").Val(); got != "1" {
		t.Fatalf("real cancellation marker=%q", got)
	}
	cancelActionsKey, err := PoolCancelActionsKey("rv")
	if err != nil {
		t.Fatal(err)
	}
	if err := env.client.ZScore(env.ctx, cancelActionsKey, "a-cancel").Err(); err != nil {
		t.Fatalf("real cancellation propagation obligation missing: %v", err)
	}
	state, err = env.store.CancelOfferedAttempt(env.ctx, "rv", "s1", "a-cancel", "j-cancel", Pin{})
	if err != nil || state != "cancelled" {
		t.Fatalf("real cancellation state=%q err=%v, want cancelled", state, err)
	}
	if got := env.client.HGet(env.ctx, cancelKey, "outcome_reason").Val(); got != "canonical_job_cancelled" {
		t.Fatalf("real cancellation reason=%q", got)
	}
	if got := env.client.HGet(env.ctx, ctrKey, "reserved:s1").Val(); got != "0" {
		t.Fatalf("real cancellation reserved capacity=%q", got)
	}
	if err := env.client.ZScore(env.ctx, actionsKey, "a-cancel").Err(); err != nil {
		t.Fatalf("real cancellation did not queue reconciliation: %v", err)
	}
	if err := env.client.ZScore(env.ctx, cancelActionsKey, "a-cancel").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("real fulfilled cancellation obligation err=%v, want redis.Nil", err)
	}
	if err := env.client.ZScore(env.ctx, offersKey, "a-cancel").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("real cancelled offer remained in offer index err=%v, want redis.Nil", err)
	}
}

func testRealValkeyBudgetAndScriptFlush(t *testing.T, env *realValkeyEnv) {
	t.Helper()
	if _, _, err := env.entities.ReserveBudget(env.ctx, "rb", "r1", 30, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatalf("real reserve: %v", err)
	}
	if _, _, err := env.durableEntities.SettleBudget(env.ctx, "rb", "r1", 25); err != nil {
		t.Fatalf("real settle: %v", err)
	}
	applied, spent, err := env.entities.SettleBudget(env.ctx, "rb", "r1", 25)
	if err != nil || applied || spent != 25 {
		t.Fatalf("real idempotent settle applied=%v spent=%d err=%v", applied, spent, err)
	}

	// NOSCRIPT path on a real server after SCRIPT FLUSH.
	if err := env.client.ScriptFlush(env.ctx).Err(); err != nil {
		t.Fatal(err)
	}
	att2, _ := PoolAttemptKey("rv", "a2")
	if err := env.client.HSet(env.ctx, att2, "state", "offered", "kind", "cd", "lease_exp", env.clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.claimWithTTL("rv", "s1", "a2", time.Second, "", Pin{}); err != nil {
		t.Fatalf("claim after real SCRIPT FLUSH: %v", err)
	}
	env.clock.Advance(time.Second)
	reaped, err := env.store.ReapExpiredLeases(env.ctx, "rv", 1, Pin{})
	if err != nil || len(reaped) != 1 || reaped[0] != "a2" {
		t.Fatalf("reap %v: %v", reaped, err)
	}
}

func testRealValkeyReapAndShapeChecks(t *testing.T, env *realValkeyEnv, actionsKey string) {
	t.Helper()
	att3, _ := PoolAttemptKey("rv", "a3")
	if err := env.client.HSet(env.ctx, att3, "state", "offered", "kind", "cd", "lease_exp", env.clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.claimWithTTL("rv", "s1", "a3", time.Minute, "", Pin{}); err != nil {
		t.Fatalf("claim a3: %v", err)
	}
	ctr, sys, _, leases, err := poolKeys("rv", "s1", "a3")
	if err != nil {
		t.Fatal(err)
	}
	now := env.clock.Now().UnixMilli()
	sysLeasesKey, err := PoolSystemLeasesKey("rv", "s1")
	if err != nil {
		t.Fatal(err)
	}
	live, err := env.store.pin.Run(env.ctx, ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3, sysLeasesKey}, []any{now, 1, "a3", "s1"}, Pin{})
	if items, ok := live.([]any); err != nil || !ok || len(items) != 0 {
		t.Fatalf("reap of a live lease=%v err=%v, want none", live, err)
	}
	if got := env.client.HGet(env.ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("live lease state=%q, want claimed", got)
	}
	if err := env.client.ZAdd(env.ctx, leases, redis.Z{Score: float64(now - 1), Member: "bad{1}"}).Err(); err != nil {
		t.Fatal(err)
	}
	if reaped, err := env.store.ReapExpiredLeases(env.ctx, "rv", 1, Pin{}); err != nil || len(reaped) != 0 {
		t.Fatalf("reap of an unaddressable member=%v err=%v, want none", reaped, err)
	}
	if err := env.client.ZScore(env.ctx, leases, "bad{1}").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("unaddressable member still leased: %v", err)
	}
	if got := env.client.HGet(env.ctx, att3, "state").Val(); got != "claimed" {
		t.Fatalf("a3 state=%q after dropping an unaddressable member, want claimed", got)
	}
	offersKey, err := PoolSystemOffersKey("rv", "s1")
	if err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]struct {
		script *Script
		keys   []string
		args   []any
	}{
		"reap":     {ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3}, []any{now, 1, "a9"}},
		"strays":   {ReapExpiredLeases, []string{ctr, leases, mustPoolBudgetActionsKey(t, "rv"), att3}, []any{now, 1, "a3", "a9"}},
		"claim":    {ClaimAttempt, []string{ctr, sys, att3, leases, actionsKey, offersKey, sysLeasesKey}, []any{now, 1000, "s1", "a9"}},
		"renew":    {RenewLease, []string{sys, att3, leases, actionsKey, sysLeasesKey}, []any{now, 1000, 1, "s9", "a3"}},
		"complete": {CompleteAttempt, []string{ctr, att3, leases, sys, mustPoolBudgetActionsKey(t, "rv"), sysLeasesKey}, []any{now, 1, "s1", "a9", "failed", "", 1, "failed", "", "", "", ""}},
	} {
		if _, err := env.store.pin.Run(env.ctx, call.script, call.keys, call.args, Pin{}); !errors.Is(err, ErrBadInput) {
			t.Fatalf("real %s shape mismatch err=%v, want ErrBadInput", name, err)
		}
	}

	for _, id := range []string{"r2", "r3"} {
		if _, _, err := env.entities.ReserveBudget(env.ctx, "rb", id, 10, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if released, err := env.store.BudgetRelease(env.ctx, "rb", "r2", Pin{}); err != nil || !released {
		t.Fatalf("release %v: %v", released, err)
	}
	env.clock.Advance(time.Second)
	if count, err := env.store.ReapExpiredReservations(env.ctx, "rb", 1, Pin{}); err != nil || count != 1 {
		t.Fatalf("reap %d: %v", count, err)
	}
}

func testRealValkeyLegacyBudgetSnapshot(t *testing.T, env *realValkeyEnv) {
	t.Helper()
	const pool, attempt, budget = "legacy", "a1", "rb"
	sys, _ := PoolSystemKey(pool, "s1")
	att, _ := PoolAttemptKey(pool, attempt)
	if err := env.client.HSet(env.ctx, sys, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	if err := env.client.HSet(env.ctx, att, "state", "offered", "kind", "cd", "lease_exp", env.clock.Now().Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	fence, _, err := env.claimWithTTL(pool, "s1", attempt, time.Minute, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, pool, "s1", attempt, fence+1, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, budget, Pin{}); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("stale completion = %v, want fence mismatch", err)
	}
	if err := env.client.HGet(env.ctx, att, "budget_id").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("stale completion wrote a budget snapshot: %v", err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, pool, "s1", attempt, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, budget, Pin{Local: 1, Timeout: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if got, err := env.client.HGet(env.ctx, att, "budget_id").Result(); err != nil || got != budget {
		t.Fatalf("budget snapshot = %q, err = %v, want %q", got, err, budget)
	}
	if pending, err := env.store.PendingBudgetActions(env.ctx, pool, 10); err != nil || len(pending) != 1 || pending[0] != attempt {
		t.Fatalf("pending actions = %v, err = %v, want %q", pending, err, attempt)
	}
	if err := env.store.AckBudgetAction(env.ctx, pool, attempt, Pin{}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, pool, "s1", attempt, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "changed", Pin{}); err != nil {
		t.Fatal(err)
	}
	if pending, err := env.store.PendingBudgetActions(env.ctx, pool, 10); err != nil || len(pending) != 0 {
		t.Fatalf("replayed completion queued actions: %v, err = %v", pending, err)
	}
	if got, err := env.client.HGet(env.ctx, att, "budget_id").Result(); err != nil || got != budget {
		t.Fatalf("replay changed budget snapshot to %q, err = %v", got, err)
	}
}

func seedAndClaimBudgetedAttempt(t *testing.T, env *realValkeyEnv, pinnedEntities *EntityStore, pool, id string, complete bool, pin Pin) {
	t.Helper()
	key, _ := PoolAttemptKey(pool, id)
	if err := env.client.HSet(env.ctx, key, "state", "offered", "kind", "cd", "lease_exp", env.clock.Now().Add(time.Minute).UnixMilli(), "budget_id", "rb").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := pinnedEntities.ReserveBudget(env.ctx, "rb", id, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	fence, expiry, err := env.claimWithTTL(pool, "s1", id, 2*time.Second, "request-"+id, pin)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := env.store.ExtendBudgetReservation(env.ctx, "rb", id, expiry, pin); err != nil || got != expiry {
		t.Fatalf("promoted expiry=%d want=%d err=%v", got, expiry, err)
	}
	if got, err := env.store.ExtendBudgetReservation(env.ctx, "rb", id, expiry-1, pin); err != nil || got != expiry {
		t.Fatalf("monotonic expiry=%d want=%d err=%v", got, expiry, err)
	}
	if complete {
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, pool, "s1", id, fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", pin); err != nil {
			t.Fatal(err)
		}
	}
}

func testRealValkeyClaimedBudgetReplay(t *testing.T, env *realValkeyEnv) {
	t.Helper()
	const pool = "rv-budget"
	sysKey, _ := PoolSystemKey(pool, "s1")
	if err := env.client.HSet(env.ctx, sysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}
	const completed, interrupted = "a-budget-done", "a-budget-interrupted"
	pin := Pin{Local: 1, Timeout: time.Second}
	pinnedEntities, err := NewEntityStore(env.standalonePin, env.clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	seedAndClaimBudgetedAttempt(t, env, pinnedEntities, pool, completed, true, pin)
	seedAndClaimBudgetedAttempt(t, env, pinnedEntities, pool, interrupted, false, pin)
	if _, _, err := pinnedEntities.ReserveBudget(env.ctx, "rb", "unclaimed", 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(3 * time.Second)
	if got, err := env.store.ReapExpiredReservations(env.ctx, "rb", 10, pin); err != nil || got != 1 {
		t.Fatalf("generic reap=%d err=%v, want only unclaimed", got, err)
	}
	if ids, err := env.store.ReapExpiredLeases(env.ctx, pool, 10, pin); err != nil || len(ids) != 1 || ids[0] != interrupted {
		t.Fatalf("fenced leases=%v, err=%v", ids, err)
	}
	if pending, err := env.store.PendingBudgetActions(env.ctx, pool, 10); err != nil || len(pending) != 2 {
		t.Fatalf("pending actions=%v, err=%v", pending, err)
	}
	if applied, _, err := pinnedEntities.SettleBudget(env.ctx, "rb", completed, 1); err != nil || !applied {
		t.Fatalf("settle applied=%v, err=%v", applied, err)
	}
	if applied, _, err := pinnedEntities.SettleBudget(env.ctx, "rb", completed, 1); err != nil || applied {
		t.Fatalf("settle replay applied=%v, err=%v", applied, err)
	}
	if released, err := env.store.BudgetRelease(env.ctx, "rb", interrupted, pin); err != nil || !released {
		t.Fatalf("release=%v, err=%v", released, err)
	}
	for _, id := range []string{completed, interrupted} {
		if err := env.store.AckBudgetAction(env.ctx, pool, id, pin); err != nil {
			t.Fatal(err)
		}
	}
	if pending, err := env.store.PendingBudgetActions(env.ctx, pool, 10); err != nil || len(pending) != 0 {
		t.Fatalf("acked actions=%v, err=%v", pending, err)
	}
}
