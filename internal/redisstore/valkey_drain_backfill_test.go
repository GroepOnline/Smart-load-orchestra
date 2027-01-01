package redisstore

import (
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// TestRealValkeyPoolSystemLeasesBackfillAndMixedWriters exercises the embedded
// pool_system_leases_backfill_entry.lua and reap_draining_system_leases.lua
// scripts plus ZSCAN backfill against a real Valkey/Redis server when available.
func TestRealValkeyPoolSystemLeasesBackfillAndMixedWriters(t *testing.T) {
	env := startRealValkeyEnv(t)
	const poolID = "rv-drain-bf"
	const sysID = "s1"

	sysKey, _ := PoolSystemKey(poolID, sysID)
	leasesKey, _ := PoolLeasesKey(poolID)
	sysLeasesKey, _ := PoolSystemLeasesKey(poolID, sysID)
	if err := env.client.HSet(env.ctx, sysKey, "status", "online").Err(); err != nil {
		t.Fatal(err)
	}

	// Seed two legacy leases directly into {pool:rv-drain-bf}:leases without derived index.
	initialExp := env.clock.Now().Add(time.Minute).UnixMilli()
	attRenewKey, _ := PoolAttemptKey(poolID, "a-renew")
	attDoneKey, _ := PoolAttemptKey(poolID, "a-done")
	for _, pair := range []struct{ aid, key string }{
		{"a-renew", attRenewKey},
		{"a-done", attDoneKey},
	} {
		if err := env.client.HSet(env.ctx, pair.key, "state", "offered", "kind", "cd", "sys", sysID, "lease_exp", initialExp).Err(); err != nil {
			t.Fatal(err)
		}
		if err := env.client.ZAdd(env.ctx, leasesKey, redis.Z{Score: float64(initialExp), Member: pair.aid}).Err(); err != nil {
			t.Fatal(err)
		}
	}

	// Claim and renew a-renew so its authoritative score advances; complete a-done so it is no longer active.
	fenceRenew, renewedExp, err := env.claimWithTTL(poolID, sysID, "a-renew", 5*time.Minute, "", Pin{})
	if err != nil {
		t.Fatalf("claim a-renew: %v", err)
	}
	if _, err := env.renewWithTTL(poolID, sysID, "a-renew", fenceRenew, 10*time.Minute, Pin{}); err != nil {
		t.Fatalf("renew a-renew: %v", err)
	}
	_ = renewedExp
	wantRenewScore, err := env.client.ZScore(env.ctx, leasesKey, "a-renew").Result()
	if err != nil {
		t.Fatalf("zscore a-renew: %v", err)
	}
	fenceDone, _, err := env.claimWithTTL(poolID, sysID, "a-done", time.Minute, "", Pin{})
	if err != nil {
		t.Fatalf("claim a-done: %v", err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(env.ctx, poolID, sysID, "a-done", fenceDone, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("complete a-done: %v", err)
	}

	// Clear derived index to simulate pre-upgrade state, then run ZSCAN + atomic Lua backfill.
	if err := env.client.Del(env.ctx, sysLeasesKey).Err(); err != nil {
		t.Fatal(err)
	}
	report, err := env.entities.BackfillPoolSystemLeases(env.ctx, poolID, 1)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	if report.IndexedLeases != 1 {
		t.Fatalf("report=%+v, want IndexedLeases=1", report)
	}
	gotScore, err := env.client.ZScore(env.ctx, sysLeasesKey, "a-renew").Result()
	if err != nil || gotScore != wantRenewScore {
		t.Fatalf("derived index score=%v err=%v, want %v", gotScore, err, wantRenewScore)
	}
	if _, err := env.client.ZScore(env.ctx, sysLeasesKey, "a-done").Result(); err == nil {
		t.Fatal("completed lease a-done unexpectedly present in derived index")
	}

	// Mixed writer: insert a legacy lease after marker is set, then drain system and verify both are fenced.
	attLegacyKey, _ := PoolAttemptKey(poolID, "a-legacy")
	legacyExp := env.clock.Now().Add(time.Hour).UnixMilli()
	if err := env.client.HSet(env.ctx, attLegacyKey, "state", "offered", "sys", sysID, "job", "j-leg", "fence", "1", "lease_exp", legacyExp, "revision", "1").Err(); err != nil {
		t.Fatal(err)
	}
	if err := env.client.ZAdd(env.ctx, leasesKey, redis.Z{Score: float64(legacyExp), Member: "a-legacy"}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := env.client.HSet(env.ctx, sysKey, "status", "draining").Err(); err != nil {
		t.Fatal(err)
	}

	r1, err := env.store.ReapDrainingSystemLeases(env.ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(r1, []string{"a-renew"}) {
		t.Fatalf("drain reap 1=%v err=%v, want [a-renew]", r1, err)
	}
	r2, err := env.store.ReapDrainingSystemLeases(env.ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(r2, []string{"a-legacy"}) {
		t.Fatalf("drain reap 2=%v err=%v, want [a-legacy]", r2, err)
	}
}
