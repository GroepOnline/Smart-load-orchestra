package authstore

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestRevocationSyncerDeltaSyncAvoidsSnapshotAndTracksMetrics(t *testing.T) {
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fakeValkey,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    64,
		ChangesMaxLen: 64,
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	for i := range 10 {
		if _, ok, _, err := store.RevokeSubjectAt(ctx, fmt.Sprintf("sub_%d", i), 10*time.Minute, now); err != nil || !ok {
			t.Fatalf("seed revoke %d: ok=%v err=%v", i, ok, err)
		}
	}

	denylist := auth.NewRevocationDenylist(64, nowFn)
	metrics := auth.NewRevocationMetrics()
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       denylist,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        metrics,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate: %v", err)
	}

	fakeValkey.mu.Lock()
	hgetallAfterHydrate := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfterHydrate != 3 {
		t.Fatalf("hgetall after Hydrate = %d; want 3", hgetallAfterHydrate)
	}

	// Single revocation write followed by SyncOnce must use delta stream with zero HGETALL calls.
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_delta_1", 10*time.Minute, now.Add(time.Second)); err != nil || !ok {
		t.Fatalf("RevokeSubjectAt: ok=%v err=%v", ok, err)
	}
	if ok, _, err := store.RevokeJTI(ctx, "jti_delta_1", 10*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce delta: %v", err)
	}

	fakeValkey.mu.Lock()
	hgetallAfterDelta := fakeValkey.hgetallCount
	xrangeAfterDelta := fakeValkey.xrangeCount
	fakeValkey.mu.Unlock()
	if hgetallAfterDelta != hgetallAfterHydrate {
		t.Fatalf("expected zero HGETALL calls on delta SyncOnce; before=%d after=%d", hgetallAfterHydrate, hgetallAfterDelta)
	}
	if xrangeAfterDelta == 0 {
		t.Fatal("expected XRANGE to be called on delta SyncOnce")
	}
	if !denylist.IsRevoked("sub_delta_1", "") || !denylist.IsRevoked("", "jti_delta_1") {
		t.Fatal("expected delta-synced subject and JTI to be active in denylist")
	}

	// Unrevoke via delta stream clears subject in place.
	if cleared, ok, _, err := store.UnrevokeSubjectAt(ctx, "sub_delta_1", 10*time.Minute, now.Add(2*time.Second)); err != nil || !ok || !cleared {
		t.Fatalf("UnrevokeSubjectAt: cleared=%v ok=%v err=%v", cleared, ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce unrevoke delta: %v", err)
	}
	if denylist.IsRevoked("sub_delta_1", "") {
		t.Fatal("expected sub_delta_1 to be cleared by delta sync")
	}

	var prom strings.Builder
	metrics.WritePrometheus(ctx, &prom)
	out := prom.String()
	if !strings.Contains(out, "chef_orchestrator_revocation_sync_refreshes_total 1") {
		t.Fatalf("expected refreshes_total 1 (hydrate only, not delta syncs), got:\n%s", out)
	}
	if !strings.Contains(out, "chef_orchestrator_revocation_sync_deltas_total 2") {
		t.Fatalf("expected deltas_total 2, got:\n%s", out)
	}
	if !strings.Contains(out, "chef_orchestrator_revocation_sync_snapshot_fallbacks_total 0") {
		t.Fatalf("expected snapshot_fallbacks_total 0, got:\n%s", out)
	}
}

func TestRevocationSyncerStreamGapFallsBackToSnapshotAndResumesDelta(t *testing.T) {
	now := time.Date(2026, 8, 1, 13, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fakeValkey,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    64,
		ChangesMaxLen: 4, // tiny window to force gap
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_initial", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("initial revoke: ok=%v err=%v", ok, err)
	}

	denylist := auth.NewRevocationDenylist(64, nowFn)
	metrics := auth.NewRevocationMetrics()
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       denylist,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        metrics,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate: %v", err)
	}

	// Overflow the stream window (4) so the hydrated stream cursor is trimmed out.
	for i := range 8 {
		if _, ok, _, err := store.RevokeSubjectAt(ctx, fmt.Sprintf("sub_burst_%d", i), 10*time.Minute, now); err != nil || !ok {
			t.Fatalf("burst revoke %d: ok=%v err=%v", i, ok, err)
		}
	}

	fakeValkey.mu.Lock()
	hgetallBeforeGap := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()

	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce after gap: %v", err)
	}

	fakeValkey.mu.Lock()
	hgetallAfterGap := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfterGap != hgetallBeforeGap+3 {
		t.Fatalf("expected Snapshot fallback on stream gap (+3 HGETALL), got before=%d after=%d", hgetallBeforeGap, hgetallAfterGap)
	}
	if !denylist.IsRevoked("sub_burst_7", "") || !denylist.IsRevoked("sub_burst_0", "") {
		t.Fatal("expected snapshot fallback to recover all burst revocations")
	}

	// Next single write must resume delta sync cleanly without Snapshot.
	if ok, _, err := store.RevokeJTI(ctx, "jti_after_gap", 10*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI after gap: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce resume delta: %v", err)
	}

	fakeValkey.mu.Lock()
	hgetallAfterResume := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfterResume != hgetallAfterGap {
		t.Fatalf("expected zero HGETALL after resuming delta sync; before=%d after=%d", hgetallAfterGap, hgetallAfterResume)
	}
	if !denylist.IsRevoked("", "jti_after_gap") {
		t.Fatal("expected jti_after_gap to be applied via resumed delta sync")
	}

	var prom strings.Builder
	metrics.WritePrometheus(ctx, &prom)
	out := prom.String()
	if !strings.Contains(out, "chef_orchestrator_revocation_sync_snapshot_fallbacks_total 1") {
		t.Fatalf("expected snapshot_fallbacks_total 1, got:\n%s", out)
	}
	if !strings.Contains(out, "chef_orchestrator_revocation_sync_deltas_total 1") {
		t.Fatalf("expected deltas_total 1, got:\n%s", out)
	}
}

func TestRevocationSyncerRollingUpgradePreStreamFallback(t *testing.T) {
	now := time.Date(2026, 8, 1, 14, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	// Simulate pre-existing hashes without a delta stream (legacy replica writing).
	fakeValkey.mu.Lock()
	fakeValkey.epoch = 5
	fakeValkey.subjects["sub_legacy"] = fmt.Sprintf("%d:0:0", now.Add(10*time.Minute).UnixMilli())
	fakeValkey.disableStream = true
	fakeValkey.mu.Unlock()

	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:    fakeValkey,
		WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		Timeout:  time.Second,
		Now:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	denylist := auth.NewRevocationDenylist(64, nowFn)
	metrics := auth.NewRevocationMetrics()
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       denylist,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        metrics,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate rolling upgrade: %v", err)
	}
	if !denylist.IsRevoked("sub_legacy", "") {
		t.Fatal("expected pre-existing legacy subject to be hydrated")
	}

	// Legacy replica writes without emitting to stream -> SyncOnce falls back cleanly to Snapshot.
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_legacy_2", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("legacy revoke: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce rolling fallback: %v", err)
	}
	if !denylist.IsRevoked("sub_legacy_2", "") {
		t.Fatal("expected legacy write to converge via snapshot fallback")
	}

	// Once upgraded replica enables stream writes, SyncOnce switches to delta sync automatically.
	fakeValkey.mu.Lock()
	fakeValkey.disableStream = false
	hgetallBefore := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()

	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_upgraded", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("upgraded revoke: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce upgraded delta: %v", err)
	}
	fakeValkey.mu.Lock()
	hgetallAfter := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfter != hgetallBefore {
		t.Fatalf("expected delta sync after upgrade without Snapshot; before=%d after=%d", hgetallBefore, hgetallAfter)
	}
	if !denylist.IsRevoked("sub_upgraded", "") {
		t.Fatal("expected sub_upgraded to be revoked via delta sync")
	}
}

func TestRevocationDenylistApplyDeltaOrderingEvictionAndPruning(t *testing.T) {
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	d := auth.NewRevocationDenylist(16, nowFn)

	t100 := now.Add(-10 * time.Second)
	t200 := now.Add(-5 * time.Second)
	t300 := now

	d.ApplyDelta([]auth.RevocationChange{
		{
			Epoch:     1,
			Op:        auth.RevocationOpSubjectSet,
			Key:       "sub_a",
			ExpiresAt: now.Add(5 * time.Minute),
			EventAt:   t200,
		},
		{
			Epoch:     2,
			Op:        auth.RevocationOpJTISet,
			Key:       "jti_old",
			ExpiresAt: now.Add(1 * time.Minute),
		},
		// Older unrevoke (t100 < t200) must NOT clear sub_a.
		{
			Epoch:   3,
			Op:      auth.RevocationOpSubjectDel,
			Key:     "sub_a",
			Cleared: true,
			EventAt: t100,
		},
	})
	if !d.IsRevoked("sub_a", "") || !d.IsRevoked("", "jti_old") {
		t.Fatal("expected sub_a and jti_old to be active")
	}

	// Eviction of jti_old + newer resume watermark for sub_a + stale suspension ignored.
	d.ApplyDelta([]auth.RevocationChange{
		{
			Epoch:       4,
			Op:          auth.RevocationOpJTISet,
			Key:         "jti_new",
			ExpiresAt:   now.Add(10 * time.Minute),
			EvictedKey:  "jti_old",
			EvictedType: "jti",
		},
		{
			Epoch:           5,
			Op:              auth.RevocationOpSubjectDel,
			Key:             "sub_a",
			Cleared:         true,
			EventAt:         t300,
			HasResume:       true,
			ResumeExpiresAt: now.Add(10 * time.Minute),
			ResumeEventAt:   t300,
		},
		{
			Epoch:     6,
			Op:        auth.RevocationOpSubjectSet,
			Key:       "sub_a",
			ExpiresAt: now.Add(10 * time.Minute),
			EventAt:   t200, // older than t300 resume watermark
		},
	})
	if d.IsRevoked("", "jti_old") {
		t.Fatal("expected evicted jti_old to be removed")
	}
	if !d.IsRevoked("", "jti_new") {
		t.Fatal("expected jti_new to be active")
	}
	if d.IsRevoked("sub_a", "") {
		t.Fatal("expected sub_a to stay unrevoked against stale suspension")
	}

	// Advancing clock past expiry causes ApplyDelta to prune expired entries.
	now = now.Add(15 * time.Minute)
	d.ApplyDelta([]auth.RevocationChange{
		{
			Epoch:     7,
			Op:        auth.RevocationOpJTISet,
			Key:       "jti_fresh",
			ExpiresAt: now.Add(5 * time.Minute),
		},
	})
	if d.Len() != 1 || !d.IsRevoked("", "jti_fresh") {
		t.Fatalf("expected expired entries pruned leaving len=1, got len=%d", d.Len())
	}
}

func TestValkeySnapshotReadsStreamHeadBeforeHashes(t *testing.T) {
	now := time.Date(2026, 8, 1, 14, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fakeValkey,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    64,
		ChangesMaxLen: 64,
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_before", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("seed revoke: ok=%v err=%v", ok, err)
	}

	// Simulate a concurrent revocation landing immediately after HGETALL of subjects.
	// Because Snapshot reads the stream head before HGETALL, StreamID must remain at
	// or before the subjects snapshot so ReadChanges replays the concurrent revocation.
	interleaved := false
	fakeValkey.mu.Lock()
	fakeValkey.onHGetAll = func(key string) {
		if key != RevocationSubjectsKey || interleaved {
			return
		}
		interleaved = true
		_, _, _, _ = store.RevokeSubjectAt(ctx, "sub_concurrent", 10*time.Minute, now.Add(time.Second))
	}
	fakeValkey.mu.Unlock()

	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if !interleaved {
		t.Fatal("expected concurrent revocation hook to run during Snapshot")
	}
	if _, present := snap.Subjects["sub_concurrent"]; present {
		t.Fatal("expected sub_concurrent to be absent from subjects hash read before hook")
	}

	events, _, gap, err := store.ReadChanges(ctx, snap.StreamID, 10)
	if err != nil {
		t.Fatalf("ReadChanges after Snapshot: %v", err)
	}
	if gap {
		t.Fatal("unexpected stream gap reading changes after Snapshot")
	}
	found := false
	for _, ev := range events {
		if ev.Op == auth.RevocationOpSubjectSet && ev.Key == "sub_concurrent" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("delta consumer missed concurrent revocation after Snapshot; streamID=%q events=%+v", snap.StreamID, events)
	}
}
