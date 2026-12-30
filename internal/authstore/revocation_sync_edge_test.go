package authstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestRevocationSyncerMalformedStreamEntryRecoversWithoutLoop(t *testing.T) {
	now := time.Date(2026, 8, 1, 16, 0, 0, 0, time.UTC)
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
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_init", 10*time.Minute, now); err != nil || !ok {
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

	// Inject a malformed stream entry alongside an epoch bump.
	fakeValkey.mu.Lock()
	fakeValkey.epoch++
	fakeValkey.subjects["sub_corrupt_epoch"] = fmt.Sprintf("%d:0:0", now.Add(10*time.Minute).UnixMilli())
	fakeValkey.appendChangeLocked([]string{"ep", "not-an-int", "op", "sub_set"}, 64)
	hgetallBefore := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()

	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce malformed fallback: %v", err)
	}
	if !denylist.IsRevoked("sub_corrupt_epoch", "") {
		t.Fatal("expected snapshot fallback to recover state after malformed stream entry")
	}

	fakeValkey.mu.Lock()
	hgetallAfterFallback := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfterFallback != hgetallBefore+3 {
		t.Fatalf("expected one snapshot fallback (+3 HGETALL), got before=%d after=%d", hgetallBefore, hgetallAfterFallback)
	}

	// Subsequent valid write must resume incremental delta sync without re-parsing the bad entry.
	if ok, _, err := store.RevokeJTI(ctx, "jti_after_malformed", 10*time.Minute); err != nil || !ok {
		t.Fatalf("RevokeJTI after malformed: ok=%v err=%v", ok, err)
	}
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce after malformed recovery: %v", err)
	}
	fakeValkey.mu.Lock()
	hgetallAfterDelta := fakeValkey.hgetallCount
	fakeValkey.mu.Unlock()
	if hgetallAfterDelta != hgetallAfterFallback {
		t.Fatalf("expected zero HGETALL on subsequent delta sync, got before=%d after=%d", hgetallAfterFallback, hgetallAfterDelta)
	}
	if !denylist.IsRevoked("", "jti_after_malformed") {
		t.Fatal("expected jti_after_malformed to be applied via delta sync")
	}
}

func TestRevocationSyncerPartialPageFailurePersistsProgress(t *testing.T) {
	now := time.Date(2026, 8, 1, 17, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:         fakeValkey,
		WritePin:      redisstore.Pin{Local: 1, Timeout: time.Second},
		MaxEntries:    512,
		ChangesMaxLen: 1024,
		Timeout:       time.Second,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_base", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("base revoke: ok=%v err=%v", ok, err)
	}
	denylist := auth.NewRevocationDenylist(512, nowFn)
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       denylist,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Metrics:        auth.NewRevocationMetrics(),
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncer.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate: %v", err)
	}

	// Write > 1 page (auth.DefaultRevocationDeltaBatch=256) so SyncOnce needs 2 XRANGE calls.
	const totalWrites = auth.DefaultRevocationDeltaBatch + 10
	for i := range totalWrites {
		if _, ok, _, err := store.RevokeSubjectAt(ctx, fmt.Sprintf("sub_page_%d", i), 10*time.Minute, now); err != nil || !ok {
			t.Fatalf("write %d: ok=%v err=%v", i, ok, err)
		}
	}

	// Fail on the 2nd XRANGE call (page 2), then succeed on retry.
	fakeValkey.mu.Lock()
	fakeValkey.onXRange = func(call int) error {
		if call == 2 {
			return errors.New("injected page-2 read failure")
		}
		return nil
	}
	fakeValkey.mu.Unlock()

	if err := syncer.SyncOnce(ctx); err == nil {
		t.Fatal("expected SyncOnce to return page-2 error")
	}

	// Retry should only need 1 XRANGE call (page 2) and converge completely,
	// proving page-1 cursor progress was preserved across the page-2 error.
	fakeValkey.mu.Lock()
	xrangeBeforeRetry := fakeValkey.xrangeCount
	fakeValkey.mu.Unlock()
	if err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce retry: %v", err)
	}
	fakeValkey.mu.Lock()
	xrangeAfterRetry := fakeValkey.xrangeCount
	fakeValkey.mu.Unlock()
	if xrangeAfterRetry-xrangeBeforeRetry != 1 {
		t.Fatalf("expected retry to read only remaining page (1 XRANGE), got %d", xrangeAfterRetry-xrangeBeforeRetry)
	}
	if !denylist.IsRevoked(fmt.Sprintf("sub_page_%d", totalWrites-1), "") {
		t.Fatal("expected final page entry to be active after retry")
	}
}

func TestRevocationSyncerConcurrentSyncOnceSerialized(t *testing.T) {
	now := time.Date(2026, 8, 1, 18, 0, 0, 0, time.UTC)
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
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_c0", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("seed revoke: ok=%v err=%v", ok, err)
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

	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_c1", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("revoke sub_c1: ok=%v err=%v", ok, err)
	}

	inFirstXRange := make(chan struct{})
	releaseFirstXRange := make(chan struct{})
	fakeValkey.mu.Lock()
	fakeValkey.onXRange = func(call int) error {
		if call == 1 {
			close(inFirstXRange)
			<-releaseFirstXRange
		}
		return nil
	}
	fakeValkey.mu.Unlock()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Go(func() {
		errCh <- syncer.SyncOnce(ctx)
	})

	<-inFirstXRange
	// Advance epoch while first SyncOnce is in flight, then launch overlapping SyncOnce.
	if _, ok, _, err := store.RevokeSubjectAt(ctx, "sub_c2", 10*time.Minute, now); err != nil || !ok {
		t.Fatalf("revoke sub_c2: ok=%v err=%v", ok, err)
	}
	wg.Go(func() {
		errCh <- syncer.SyncOnce(ctx)
	})

	close(releaseFirstXRange)
	wg.Wait()
	close(errCh)
	for syncErr := range errCh {
		if syncErr != nil {
			t.Fatalf("concurrent SyncOnce error: %v", syncErr)
		}
	}

	var prom strings.Builder
	metrics.WritePrometheus(ctx, &prom)
	if !strings.Contains(prom.String(), "chef_orchestrator_revocation_sync_epoch 3\n") {
		t.Fatalf("final epoch metric mismatch after concurrent SyncOnce:\n%s", prom.String())
	}
	if !denylist.IsRevoked("sub_c1", "") || !denylist.IsRevoked("sub_c2", "") {
		t.Fatal("expected both sub_c1 and sub_c2 to be active after concurrent SyncOnce")
	}
}
