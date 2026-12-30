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

func BenchmarkRevocationDenylistReplaceSnapshot4096(b *testing.B) {
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	snap := buildBenchSnapshot(now, auth.DefaultDenylistMaxEntries)
	d := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nowFn)
	d.ReplaceSnapshot(snap)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		d.ReplaceSnapshot(snap)
	}
}

func BenchmarkRevocationDenylistApplyDelta4096(b *testing.B) {
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	snap := buildBenchSnapshot(now, auth.DefaultDenylistMaxEntries)
	d := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nowFn)
	d.ReplaceSnapshot(snap)

	delta := []auth.RevocationChange{
		{
			ID:          "1700000000000-4097",
			Epoch:       4097,
			Op:          auth.RevocationOpSubjectSet,
			Key:         "sub_0",
			ExpiresAt:   now.Add(20 * time.Minute),
			EventAt:     now,
			EvictedKey:  "jti_0",
			EvictedType: "jti",
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		d.ApplyDelta(delta)
	}
}

func BenchmarkRevocationSyncerSnapshotTick4096(b *testing.B) {
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	fake := newBenchFakeRevocationValkey(b, nowFn, auth.DefaultDenylistMaxEntries)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fake,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    auth.DefaultDenylistMaxEntries,
		ChangesMaxLen: auth.DefaultRevocationChangesMaxLen,
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	d := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nowFn)
	ctx := context.Background()

	fake.mu.Lock()
	fake.bytesSent = 0
	fake.mu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		snap, err := store.Snapshot(ctx)
		if err != nil {
			b.Fatal(err)
		}
		d.ReplaceSnapshot(snap)
	}
	b.StopTimer()
	fake.mu.Lock()
	bytesPerTick := float64(fake.bytesSent) / float64(b.N)
	fake.mu.Unlock()
	b.ReportMetric(bytesPerTick, "wire-B/tick")
}

func BenchmarkRevocationSyncerDeltaTick4096(b *testing.B) {
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	fake := newBenchFakeRevocationValkey(b, nowFn, auth.DefaultDenylistMaxEntries)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fake,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    auth.DefaultDenylistMaxEntries,
		ChangesMaxLen: auth.DefaultRevocationChangesMaxLen,
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	d := auth.NewRevocationDenylist(auth.DefaultDenylistMaxEntries, nowFn)
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       d,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Now:            nowFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := syncer.Hydrate(ctx); err != nil {
		b.Fatal(err)
	}

	fake.mu.Lock()
	fake.bytesSent = 0
	fake.mu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		fake.mu.Lock()
		fake.epoch++
		fake.appendChangeLocked([]string{
			"ep", fmt.Sprintf("%d", fake.epoch),
			"op", string(auth.RevocationOpSubjectSet),
			"k", fmt.Sprintf("sub_%d", i%2048),
			"exp", fmt.Sprintf("%d", now.Add(20*time.Minute).UnixMilli()),
			"es", fmt.Sprintf("%d", now.Unix()),
			"en", "0",
		}, auth.DefaultRevocationChangesMaxLen)
		fake.mu.Unlock()

		if err := syncer.SyncOnce(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	fake.mu.Lock()
	bytesPerTick := float64(fake.bytesSent) / float64(b.N)
	fake.mu.Unlock()
	b.ReportMetric(bytesPerTick, "wire-B/tick")
}

func buildBenchSnapshot(now time.Time, total int) auth.RevocationSnapshot {
	half := total / 2
	subs := make(map[string]auth.SubjectRevocationEntry, half)
	resumed := make(map[string]auth.SubjectRevocationEntry, half/2)
	jtis := make(map[string]time.Time, total-half)
	for i := range half {
		subs[fmt.Sprintf("sub_%d", i)] = auth.SubjectRevocationEntry{
			ExpiresAt: now.Add(time.Duration(10+i) * time.Second),
			EventAt:   now,
		}
	}
	for i := range half / 2 {
		resumed[fmt.Sprintf("res_%d", i)] = auth.SubjectRevocationEntry{
			ExpiresAt: now.Add(time.Duration(10+i) * time.Second),
			EventAt:   now,
		}
	}
	for i := range total - half {
		jtis[fmt.Sprintf("jti_%d", i)] = now.Add(time.Duration(10+i) * time.Second)
	}
	return auth.RevocationSnapshot{
		Epoch:     int64(total),
		StreamID:  fmt.Sprintf("1700000000000-%d", total),
		Subjects:  subs,
		ResumedAt: resumed,
		JTIs:      jtis,
	}
}

func newBenchFakeRevocationValkey(b *testing.B, now func() time.Time, total int) *fakeRevocationValkey {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	snap := buildBenchSnapshot(now(), total)
	f := &fakeRevocationValkey{
		epoch:    snap.Epoch,
		subjects: make(map[string]string, len(snap.Subjects)),
		resumed:  make(map[string]string, len(snap.ResumedAt)),
		jtis:     make(map[string]string, len(snap.JTIs)),
		webhooks: map[string]time.Time{},
		now:      now,
		ln:       ln,
	}
	for k, v := range snap.Subjects {
		s, n := encodeEventTimestamp(v.EventAt)
		f.subjects[k] = fmt.Sprintf("%d:%d:%d", v.ExpiresAt.UnixMilli(), s, n)
	}
	for k, v := range snap.ResumedAt {
		s, n := encodeEventTimestamp(v.EventAt)
		f.resumed[k] = fmt.Sprintf("%d:%d:%d", v.ExpiresAt.UnixMilli(), s, n)
	}
	for k, v := range snap.JTIs {
		f.jtis[k] = fmt.Sprintf("%d", v.UnixMilli())
	}
	f.appendChangeLocked([]string{
		"ep", fmt.Sprintf("%d", f.epoch),
		"op", string(auth.RevocationOpSubjectSet),
		"k", "sub_0",
		"exp", fmt.Sprintf("%d", now().Add(10*time.Minute).UnixMilli()),
		"es", fmt.Sprintf("%d", now().Unix()),
		"en", "0",
	}, auth.DefaultRevocationChangesMaxLen)

	go f.serve()
	f.client = redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: 0})
	b.Cleanup(func() {
		_ = f.client.Close()
		_ = ln.Close()
	})
	return f
}

func BenchmarkValkeyRevokeSubjectAt4096(b *testing.B) {
	addr := strings.TrimSpace(os.Getenv("VALKEY_TEST_ADDR"))
	if addr == "" {
		b.Skip("VALKEY_TEST_ADDR not set")
	}
	if err := validateValkeyTestAddr(addr, os.Getenv("VALKEY_TEST_ALLOW_REMOTE") == "1"); err != nil {
		b.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	b.Cleanup(func() {
		_ = client.Del(context.Background(), valkeyRevocationTestKeys...).Err()
		_ = client.Close()
	})
	ctx := context.Background()
	resetValkeyRevocationKeys(b, client)

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	slots := &directValkeySlots{client: client}
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         slots,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    auth.DefaultDenylistMaxEntries,
		ChangesMaxLen: auth.DefaultRevocationChangesMaxLen,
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
