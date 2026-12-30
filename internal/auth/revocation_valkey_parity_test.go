package auth

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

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
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	slots := &directValkeySlots{client: client}

	t.Run("parity", func(t *testing.T) {
		assertValkeyLuaParity(t, client, slots, now)
	})
	t.Run("rolling_upgrade", func(t *testing.T) {
		assertValkeyRollingUpgrade(t, client, slots, now)
	})
	t.Run("zero_hgetall_and_delta_sync_4096", func(t *testing.T) {
		assertValkeyZeroHGetAllAndDeltaAt4096(t, client, slots, now)
	})
}

func assertValkeyLuaParity(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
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
	ref := NewRevocationDenylist(2, nowFn)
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
	if jtiOK || ref.RevokeJTI("jti_blocked", 20*time.Minute) {
		t.Fatalf("JTI eviction invariant violated: valkey=%v", jtiOK)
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
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB rolling: %v", err)
	}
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

func assertValkeyZeroHGetAllAndDeltaAt4096(t *testing.T, client *redis.Client, slots redisstore.SlotClientProvider, now time.Time) {
	t.Helper()
	ctx := context.Background()
	nowFn := func() time.Time { return now }
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB cap4096: %v", err)
	}
	capStore, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    DefaultDenylistMaxEntries,
		ChangesMaxLen: DefaultRevocationChangesMaxLen,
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

	mirror := NewRevocationDenylist(DefaultDenylistMaxEntries, nowFn)
	syncer, err := NewRevocationSyncer(RevocationSyncConfig{
		Store:          capStore,
		Denylist:       mirror,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        NewRevocationMetrics(),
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
	for i := range DefaultDenylistMaxEntries {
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

func BenchmarkValkeyRevokeSubjectAt4096(b *testing.B) {
	addr := strings.TrimSpace(os.Getenv("VALKEY_TEST_ADDR"))
	if addr == "" {
		b.Skip("VALKEY_TEST_ADDR not set")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	b.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	if err := client.FlushDB(ctx).Err(); err != nil {
		b.Fatal(err)
	}

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	slots := &directValkeySlots{client: client}
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    DefaultDenylistMaxEntries,
		ChangesMaxLen: DefaultRevocationChangesMaxLen,
		Timeout:       5 * time.Second,
		Now:           nowFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	pipe := client.Pipeline()
	for i := range 2048 {
		exp := now.Add(time.Duration(60+i) * time.Second).UnixMilli()
		pipe.HSet(ctx, RevocationSubjectsKey, fmt.Sprintf("sub_%d", i), fmt.Sprintf("%d:0:0", exp))
		pipe.ZAdd(ctx, RevocationSubjectsExpKey, redis.Z{Score: float64(exp), Member: fmt.Sprintf("sub_%d", i)})
		pipe.HSet(ctx, RevocationJTIsKey, fmt.Sprintf("jti_%d", i), strconv.FormatInt(exp, 10))
		pipe.ZAdd(ctx, RevocationJTIsExpKey, redis.Z{Score: float64(exp), Member: fmt.Sprintf("jti_%d", i)})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		ttl := time.Duration(10000+i) * time.Second
		if _, ok, _, err := store.RevokeSubjectAt(ctx, fmt.Sprintf("bench_sub_%d", i), ttl, now); err != nil || !ok {
			b.Fatalf("RevokeSubjectAt %d: ok=%v err=%v", i, ok, err)
		}
	}
}
