package authstore

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

var valkeyRevocationTestKeys = []string{
	RevocationEpochKey,
	RevocationSubjectsKey,
	RevocationResumedKey,
	RevocationJTIsKey,
	RevocationSubjectsExpKey,
	RevocationResumedExpKey,
	RevocationJTIsExpKey,
	RevocationChangesKey,
}

func validateValkeyTestAddr(addr string, allowRemote bool) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid VALKEY_TEST_ADDR %q: %w", addr, err)
	}
	if allowRemote {
		return nil
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("refusing non-loopback VALKEY_TEST_ADDR %q without VALKEY_TEST_ALLOW_REMOTE=1", addr)
}

func resetValkeyRevocationKeys(tb testing.TB, client *redis.Client) {
	tb.Helper()
	if err := client.Del(context.Background(), valkeyRevocationTestKeys...).Err(); err != nil {
		tb.Fatalf("DEL revocation keys: %v", err)
	}
}

func TestValidateValkeyTestAddr(t *testing.T) {
	for _, okAddr := range []string{"127.0.0.1:6379", "[::1]:6379", "localhost:6379"} {
		if err := validateValkeyTestAddr(okAddr, false); err != nil {
			t.Fatalf("expected loopback %q allowed, got %v", okAddr, err)
		}
	}
	if err := validateValkeyTestAddr("10.0.0.5:6379", false); err == nil {
		t.Fatal("expected non-loopback VALKEY_TEST_ADDR without opt-in to fail")
	}
	if err := validateValkeyTestAddr("10.0.0.5:6379", true); err != nil {
		t.Fatalf("expected non-loopback with allowRemote=true to pass, got %v", err)
	}
}

type directValkeySlots struct {
	client *redis.Client
}

func (d *directValkeySlots) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return d.client, nil
}

func (d *directValkeySlots) RangeByScore(_ context.Context, _ string, _ int64, _ int) ([]string, error) {
	return nil, nil
}

func (d *directValkeySlots) ScanSlot(_ context.Context, _, _ string, _ int64) ([]string, error) {
	return nil, nil
}

func (d *directValkeySlots) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, _ redisstore.Pin) (any, error) {
	if err := redisstore.AssertSameSlot(keys); err != nil {
		return nil, err
	}
	return d.client.Eval(ctx, script.Src, keys, args...).Result()
}

func TestValkeyLuaParityZeroHGetAllAndRollingUpgrade(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("VALKEY_TEST_ADDR"))
	if addr == "" {
		t.Skip("VALKEY_TEST_ADDR not set")
	}
	if err := validateValkeyTestAddr(addr, os.Getenv("VALKEY_TEST_ALLOW_REMOTE") == "1"); err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() {
		_ = client.Del(context.Background(), valkeyRevocationTestKeys...).Err()
		_ = client.Close()
	})

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	slots := &directValkeySlots{client: client}

	t.Run("parity", func(t *testing.T) {
		assertValkeyLuaParity(t, client, slots, now)
	})
	t.Run("rolling_upgrade", func(t *testing.T) {
		assertValkeyRollingUpgrade(t, client, slots, now)
	})
	t.Run("mixed_version_partial_index", func(t *testing.T) {
		assertValkeyMixedVersionPartialIndex(t, client, slots, now)
	})
	t.Run("expired_subject_drain_over_prune_limit", func(t *testing.T) {
		assertValkeyExpiredSubjectDrainOverPruneLimit(t, client, slots, now)
	})
	t.Run("expired_resume_prune_early_return", func(t *testing.T) {
		assertValkeyExpiredResumePruneEarlyReturn(t, client, slots, now)
	})
	t.Run("zero_hgetall_and_delta_sync_4096", func(t *testing.T) {
		assertValkeyZeroHGetAllAndDeltaAt4096(t, client, slots, now)
	})
}

func assertValkeyLuaParity(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	resetValkeyRevocationKeys(t, client)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    2,
		ChangesMaxLen: 64,
		Timeout:       2 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := auth.NewRevocationDenylist(2, nowFn)
	t100 := now.Add(-10 * time.Second)
	t200 := now.Add(-5 * time.Second)

	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_1", 5*time.Minute, t100); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt sub_1: ok=%v err=%v", ok, err)
	}
	ref.RevokeSubjectAt("sub_1", 5*time.Minute, t100)
	if ok, _, err := store.RevokeJTI(ctx, "jti_1", 5*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI jti_1: ok=%v err=%v", ok, err)
	}
	ref.RevokeJTI("jti_1", 5*time.Minute)

	// Tie-break prefers evicting jti_1 over sub_1 on equal expiry.
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_2", 10*time.Minute, t200); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt sub_2: ok=%v err=%v", ok, err)
	}
	ref.RevokeSubjectAt("sub_2", 10*time.Minute, t200)

	// JTI must never evict an active subject revocation.
	jtiOK, _, err := store.RevokeJTI(ctx, "jti_blocked", 20*time.Minute)
	if err != nil {
		t.Fatalf("RevokeJTI jti_blocked: %v", err)
	}
	refOK := ref.RevokeJTI("jti_blocked", 20*time.Minute)
	if jtiOK || refOK {
		t.Fatalf("JTI eviction invariant violated: valkey=%v ref=%v", jtiOK, refOK)
	}
	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snap.Subjects) != 2 || len(snap.JTIs) != 0 {
		t.Fatalf("unexpected parity snapshot: subjects=%d jtis=%d; want 2, 0", len(snap.Subjects), len(snap.JTIs))
	}
}

func assertValkeyRollingUpgrade(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	resetValkeyRevocationKeys(t, client)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    2,
		ChangesMaxLen: 64,
		Timeout:       2 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	t100 := now.Add(-10 * time.Second)
	t200 := now.Add(-5 * time.Second)
	if err := client.HSet(ctx, RevocationSubjectsKey,
		"sub_old_1", fmt.Sprintf("%d:0:0", now.Add(2*time.Minute).UnixMilli()),
		"sub_old_2", fmt.Sprintf("%d:0:0", now.Add(8*time.Minute).UnixMilli()),
	).Err(); err != nil {
		t.Fatalf("seed legacy subjects: %v", err)
	}
	if err := client.HSet(ctx, RevocationResumedKey,
		"res_old_1", fmt.Sprintf("%d:%d:0", now.Add(2*time.Minute).UnixMilli(), t100.Unix()),
		"res_old_2", fmt.Sprintf("%d:%d:0", now.Add(8*time.Minute).UnixMilli(), t100.Unix()),
	).Err(); err != nil {
		t.Fatalf("seed legacy resumed: %v", err)
	}
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_new", 15*time.Minute, t200); err != nil || !ok {
		t.Fatalf("rolling RevokeSubjectAt: ok=%v err=%v", ok, err)
	}
	if _, ok, _, err := store.UnrevokeSubjectAt(ctx, "res_new", 15*time.Minute, t200); err != nil || !ok {
		t.Fatalf("rolling UnrevokeSubjectAt: ok=%v err=%v", ok, err)
	}
}

func assertValkeyExpiredSubjectDrainOverPruneLimit(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	resetValkeyRevocationKeys(t, client)

	pipe := client.Pipeline()
	expiredMs := now.Add(-time.Minute).UnixMilli()
	for i := range 100 {
		sub := fmt.Sprintf("sub_expired_%d", i)
		pipe.HSet(ctx, RevocationSubjectsKey, sub, fmt.Sprintf("%d:0:0", expiredMs))
		pipe.ZAdd(ctx, RevocationSubjectsExpKey, redis.Z{Score: float64(expiredMs), Member: sub})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed expired subjects: %v", err)
	}
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    10,
		ChangesMaxLen: 64,
		Timeout:       2 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _, err := store.RevokeJTI(ctx, "jti_after_expired_drain", 10*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI with >64 expired subjects: ok=%v err=%v", ok, err)
	}
}

func assertValkeyMixedVersionPartialIndex(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	resetValkeyRevocationKeys(t, client)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    2,
		ChangesMaxLen: 64,
		Timeout:       2 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Seed one indexed subject and inject a legacy unindexed subject with earlier expiry.
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_indexed", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("seed indexed subject: ok=%v err=%v", ok, err)
	}
	if err := client.HSet(ctx, RevocationSubjectsKey, "sub_legacy_unindexed", fmt.Sprintf("%d:0:0", now.Add(2*time.Minute).UnixMilli())).Err(); err != nil {
		t.Fatalf("seed legacy unindexed subject: %v", err)
	}
	// New subject with 5m TTL should rebuild index and evict sub_legacy_unindexed (2m), NOT reject against sub_indexed (10m).
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_new_5m", 5*time.Minute, now); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt with partial subject index: ok=%v err=%v", ok, err)
	}
	if exists, err := client.HExists(ctx, RevocationSubjectsKey, "sub_legacy_unindexed").Result(); err != nil || exists {
		t.Fatalf("expected sub_legacy_unindexed evicted after partial-index rebuild: exists=%v err=%v", exists, err)
	}

	// Repeat for JTIs: seed one indexed JTI and inject a legacy unindexed JTI with earlier expiry.
	resetValkeyRevocationKeys(t, client)
	if ok, _, err := store.RevokeJTI(ctx, "jti_indexed", 10*time.Minute); err != nil || !ok {
		t.Fatalf("seed indexed jti: ok=%v err=%v", ok, err)
	}
	if err := client.HSet(ctx, RevocationJTIsKey, "jti_legacy_unindexed", fmt.Sprintf("%d", now.Add(2*time.Minute).UnixMilli())).Err(); err != nil {
		t.Fatalf("seed legacy unindexed jti: %v", err)
	}
	if ok, _, err := store.RevokeJTI(ctx, "jti_new_5m", 5*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI with partial jti index: ok=%v err=%v", ok, err)
	}
	if exists, err := client.HExists(ctx, RevocationJTIsKey, "jti_legacy_unindexed").Result(); err != nil || exists {
		t.Fatalf("expected jti_legacy_unindexed evicted after partial-index rebuild: exists=%v err=%v", exists, err)
	}
}

func assertValkeyExpiredResumePruneEarlyReturn(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	curNow := now
	nowFn := func() time.Time { return curNow }
	resetValkeyRevocationKeys(t, client)

	seedStore, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots: slots, WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries: 4, ChangesMaxLen: 64, Timeout: 2 * time.Second, Now: nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _, err := seedStore.UnrevokeSubjectAt(ctx, "res_short", time.Minute, curNow); err != nil || !ok {
		t.Fatalf("seed res_short: ok=%v err=%v", ok, err)
	}
	if _, ok, _, err := seedStore.UnrevokeSubjectAt(ctx, "res_long_1", 10*time.Minute, curNow); err != nil || !ok {
		t.Fatalf("seed res_long_1: ok=%v err=%v", ok, err)
	}
	_, ok, prevEpoch, err := seedStore.UnrevokeSubjectAt(ctx, "res_long_2", 10*time.Minute, curNow)
	if err != nil || !ok {
		t.Fatalf("seed res_long_2: ok=%v err=%v", ok, err)
	}
	denylist := auth.NewRevocationDenylist(4, nowFn)
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store: seedStore, Denylist: denylist, SyncInterval: time.Second, StaleThreshold: 5 * time.Second,
		Metrics: auth.NewRevocationMetrics(), Now: nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate: %v", err)
	}

	curNow = curNow.Add(2 * time.Minute)
	capStore, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots: slots, WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries: 2, ChangesMaxLen: 64, Timeout: 2 * time.Second, Now: nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, newEpoch, err := capStore.UnrevokeSubjectAt(ctx, "res_rejected", 5*time.Minute, curNow)
	if err != nil || ok {
		t.Fatalf("expected capacity rejection after pruning expired resume: ok=%v err=%v", ok, err)
	}
	if newEpoch <= prevEpoch {
		t.Fatalf("expected epoch bump when expired resume pruned before early return: prev=%d new=%d", prevEpoch, newEpoch)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce after expired resume prune: %v", err)
	}
	if !denylist.RevokeSubjectAt("res_short", 5*time.Minute, curNow.Add(-time.Minute)) {
		t.Fatal("expected delta consumer to prune expired res_short on cleanup event")
	}
}

func assertValkeyZeroHGetAllAndDeltaAt4096(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	resetValkeyRevocationKeys(t, client)
	capStore, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    auth.DefaultDenylistMaxEntries,
		ChangesMaxLen: auth.DefaultRevocationChangesMaxLen,
		Timeout:       5 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	seedValkeyCapacity4096(t, client, now)

	if err := client.ConfigResetStat(ctx).Err(); err != nil {
		t.Fatalf("CONFIG RESETSTAT: %v", err)
	}
	if _, ok, _, err := capStore.RevokeSubjectAt(ctx, "sub_cap_new", 24*time.Hour, now.Add(-5*time.Second)); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt at 4096: ok=%v err=%v", ok, err)
	}
	if ok, _, err := capStore.RevokeJTI(ctx, "jti_cap_new", 24*time.Hour); err != nil || !ok {
		t.Fatalf("RevokeJTI at 4096: ok=%v err=%v", ok, err)
	}
	if _, ok, _, err := capStore.UnrevokeSubjectAt(ctx, "sub_cap_new", 24*time.Hour, now); err != nil || !ok {
		t.Fatalf("UnrevokeSubjectAt at 4096: ok=%v err=%v", ok, err)
	}
	assertNoHGetAllStat(t, client, "writes at 4096")

	mirror := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nowFn)
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          capStore,
		Denylist:       mirror,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        auth.NewRevocationMetrics(),
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("real Valkey Hydrate: %v", err)
	}
	if err := client.ConfigResetStat(ctx).Err(); err != nil {
		t.Fatalf("CONFIG RESETSTAT delta: %v", err)
	}
	if _, ok, _, err := capStore.RevokeSubjectAt(ctx, "sub_stream_e2e", 24*time.Hour, now.Add(time.Second)); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt e2e: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("real Valkey SyncOnce delta: %v", err)
	}
	if !mirror.IsRevoked("sub_stream_e2e", "") {
		t.Fatal("expected sub_stream_e2e to be revoked in mirror after real Valkey delta sync")
	}
	assertNoHGetAllStat(t, client, "delta SyncOnce")
}

func seedValkeyCapacity4096(t *testing.T, client *redis.Client, now time.Time) {
	t.Helper()
	ctx := context.Background()
	t100 := now.Add(-10 * time.Second).Unix()
	pipe := client.Pipeline()
	for i := range 2048 {
		exp := now.Add(time.Duration(60+i) * time.Second).UnixMilli()
		pipe.HSet(ctx, RevocationSubjectsKey, fmt.Sprintf("sub_%d", i), fmt.Sprintf("%d:0:0", exp))
		pipe.ZAdd(ctx, RevocationSubjectsExpKey, redis.Z{Score: float64(exp), Member: fmt.Sprintf("sub_%d", i)})
		pipe.HSet(ctx, RevocationJTIsKey, fmt.Sprintf("jti_%d", i), strconv.FormatInt(exp, 10))
		pipe.ZAdd(ctx, RevocationJTIsExpKey, redis.Z{Score: float64(exp), Member: fmt.Sprintf("jti_%d", i)})
	}
	for i := range auth.DefaultDenylistMaxEntries {
		exp := now.Add(time.Duration(60+i) * time.Second).UnixMilli()
		pipe.HSet(ctx, RevocationResumedKey, fmt.Sprintf("res_%d", i), fmt.Sprintf("%d:%d:0", exp, t100))
		pipe.ZAdd(ctx, RevocationResumedExpKey, redis.Z{Score: float64(exp), Member: fmt.Sprintf("res_%d", i)})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed 4096 entries: %v", err)
	}
}

func assertNoHGetAllStat(t *testing.T, client *redis.Client, phase string) {
	t.Helper()
	stats, err := client.Info(context.Background(), "commandstats").Result()
	if err != nil {
		t.Fatalf("INFO commandstats (%s): %v", phase, err)
	}
	if strings.Contains(stats, "cmdstat_hgetall:") {
		t.Fatalf("expected ZERO HGETALL calls during %s, got commandstats:\n%s", phase, stats)
	}
}
