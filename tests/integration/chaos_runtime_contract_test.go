//go:build integration

package integration

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

func flushAndProveEmpty(ctx context.Context, node *redis.Client) error {
	sentinel, err := node.ScriptLoad(ctx, "return 43").Result()
	if err != nil {
		return err
	}
	if err := node.ScriptFlush(ctx).Err(); err != nil {
		return err
	}
	present, err := node.ScriptExists(ctx, sentinel).Result()
	if err != nil {
		return err
	}
	if len(present) != 1 || present[0] {
		return errors.New("sentinel script remained after flush")
	}
	return nil
}

type chaosHashes interface {
	HSet(context.Context, string, ...any) *redis.IntCmd
	HGetAll(context.Context, string) *redis.MapStringStringCmd
	ZAdd(context.Context, string, ...redis.Z) *redis.IntCmd
}

func runM7ScriptFlushAndZombieFence(t *testing.T, admin chaosHashes, store *redisstore.Store,
	clock *integrationClock, flush func(context.Context) error,
) {
	t.Helper()
	ctx := t.Context()
	mk := keyMaker(t)
	pin := a14Pin()
	const pool, system = "m7-chaos", "sys-chaos"
	const zombie, next = "attempt-zombie", "attempt-successor"
	sysKey := mk(redisstore.PoolSystemKey(pool, system))
	zombieKey := mk(redisstore.PoolAttemptKey(pool, zombie))
	nextKey := mk(redisstore.PoolAttemptKey(pool, next))
	if err := admin.HSet(ctx, sysKey, "status", "online", "err_streak", 0).Err(); err != nil {
		t.Fatal(err)
	}
	leasesKey := mk(redisstore.PoolLeasesKey(pool))
	seedOffered := func(attemptKey, attemptID string, ttl time.Duration) {
		t.Helper()
		expiresAt := clock.now.Add(ttl).UnixMilli()
		if err := admin.HSet(ctx, attemptKey, "state", "offered", "kind", "ci", "lease_exp", expiresAt).Err(); err != nil {
			t.Fatal(err)
		}
		if err := admin.ZAdd(ctx, leasesKey, redis.Z{Score: float64(expiresAt), Member: attemptID}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	leaseExp := func(ttl time.Duration) int64 {
		t.Helper()
		exp, err := store.LeaseExpiryMs(ttl)
		if err != nil {
			t.Fatal(err)
		}
		return exp
	}
	seedOffered(zombieKey, zombie, 2*time.Second)
	zombieFence, _, err := store.ClaimAttemptWithRecoveryAt(ctx, pool, system, zombie, leaseExp(2*time.Second), "", pin)
	if err != nil || zombieFence < 1 {
		t.Fatalf("initial claim fence=%d err=%v", zombieFence, err)
	}
	if err := flush(ctx); err != nil {
		t.Fatalf("flush disposable script caches: %v", err)
	}
	clock.now = clock.now.Add(time.Second)
	until, err := store.RenewLeaseAt(ctx, pool, system, zombie, zombieFence, leaseExp(2*time.Second), pin)
	if err != nil || until != clock.now.Add(2*time.Second).UnixMilli() {
		t.Fatalf("renew after SCRIPT FLUSH expiry=%d err=%v", until, err)
	}

	clock.now = clock.now.Add(3 * time.Second)
	reaped, err := store.ReapExpiredLeases(ctx, pool, 5, pin)
	if err != nil || len(reaped) != 1 || reaped[0] != zombie {
		t.Fatalf("reap=%v err=%v; expected old attempt only", reaped, err)
	}
	confirmed, err := admin.HGetAll(ctx, zombieKey).Result()
	fence, parseErr := strconv.ParseInt(confirmed["fence"], 10, 64)
	if err != nil || parseErr != nil || confirmed["state"] != "reconciling" || fence <= zombieFence {
		t.Fatalf("old attempt was not fenced and held for reconciliation: state=%q fence=%d err=%v", confirmed["state"], fence, err)
	}
	// Explicitly seed a separately offered attempt; this proves the fencing
	// invariant across generations, not automatic retry policy.
	seedOffered(nextKey, next, 3*time.Second)
	newFence, _, err := store.ClaimAttemptWithRecoveryAt(ctx, pool, system, next, leaseExp(3*time.Second), "", pin)
	if err != nil || newFence <= fence {
		t.Fatalf("successor fence=%d err=%v; want new generation after %d", newFence, err, fence)
	}
	if _, err := store.RenewLeaseAt(ctx, pool, system, zombie, zombieFence, leaseExp(time.Second), pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("zombie renew=%v; want fence mismatch", err)
	}
	if err := store.AppendAttemptLogs(ctx, pool, system, zombie, zombieFence, 0, []string{"stale"}, 10, time.Minute, pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("zombie log write=%v; want fence mismatch", err)
	}
	if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, system, zombie, zombieFence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "stale completion", "", 1, nil, nil, "", pin); !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("zombie completion=%v; want fence mismatch", err)
	}
	if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, pool, system, next, newFence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "replacement completed", "", 1, nil, nil, "", pin); err != nil {
		t.Fatal(err)
	}
	successor, err := admin.HGetAll(ctx, nextKey).Result()
	if err != nil || successor["state"] != "succeeded" {
		t.Fatalf("successor did not reach terminal success: state=%q err=%v", successor["state"], err)
	}
	old, err := admin.HGetAll(ctx, zombieKey).Result()
	if err != nil || old["state"] != "reconciling" || old["fence"] != confirmed["fence"] {
		t.Fatalf("stale calls changed the old projection: state=%q fence=%s err=%v", old["state"], old["fence"], err)
	}
}
