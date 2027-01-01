package cache

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fixedClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestLocalCacheManagerEvictionDoesNotBlockConcurrentAcquireRelease(t *testing.T) {
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "local-cache")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:           cacheRoot,
		TierQuotaBytes: map[string]int64{"trusted": 150},
		Clock:          clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Acquire("trusted", cacheEvictingPrefix+"bad", "tiered", t.TempDir()); err == nil {
		t.Fatal("expected Acquire to reject reserved .evicting- prefix")
	}

	oldLease, err := mgr.Acquire("trusted", "src_old", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldLease.GoBuildDir, "old.bin"), []byte(strings.Repeat("O", 80)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := oldLease.Release(); err != nil {
		t.Fatal(err)
	}

	deleteStarted := make(chan string, 1)
	allowDelete := make(chan struct{})
	mgr.removeDirFn = func(path string) error {
		deleteStarted <- path
		<-allowDelete
		return os.RemoveAll(path)
	}

	clk.Advance(10 * time.Second)
	newLease, err := mgr.Acquire("trusted", "src_new", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newLease.GoBuildDir, "new.bin"), []byte(strings.Repeat("N", 80)), 0o600); err != nil {
		t.Fatal(err)
	}

	releaseDone := make(chan error, 1)
	go func() {
		releaseDone <- newLease.Release()
	}()

	var stagedPath string
	select {
	case stagedPath = <-deleteStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for eviction deletion to start")
	}
	if !strings.HasPrefix(filepath.Base(stagedPath), cacheEvictingPrefix) {
		t.Fatalf("expected atomic tombstone with prefix %q, got %q", cacheEvictingPrefix, stagedPath)
	}

	concurrentDone := make(chan error, 1)
	go func() {
		otherLease, acqErr := mgr.Acquire("untrusted", "src_other", "tiered", t.TempDir())
		if acqErr != nil {
			concurrentDone <- acqErr
			return
		}
		concurrentDone <- otherLease.Release()
	}()
	select {
	case err := <-concurrentDone:
		if err != nil {
			t.Fatalf("concurrent Acquire/Release failed during eviction: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(allowDelete)
		t.Fatal("concurrent Acquire/Release blocked while eviction deletion was running")
	}

	for _, foreign := range mgr.foreignCacheRoots("trusted", "src_new") {
		if strings.HasPrefix(filepath.Base(foreign), cacheEvictingPrefix) {
			t.Fatalf("foreignCacheRoots leaked tombstone dir %q", foreign)
		}
	}

	close(allowDelete)
	if err := <-releaseDone; err != nil {
		t.Fatalf("eviction Release failed: %v", err)
	}
	if _, err := os.Stat(stagedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected tombstone %q to be deleted, stat err=%v", stagedPath, err)
	}
}

func TestLocalCacheManagerValidationAndQuotas(t *testing.T) {
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "relative"}); err == nil {
		t.Fatal("expected error for relative root")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "/tmp/bad\nroot"}); err == nil {
		t.Fatal("expected error for control char root")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: t.TempDir(), DefaultQuotaBytes: -1}); err == nil {
		t.Fatal("expected error for negative default quota")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: t.TempDir(), TierQuotaBytes: map[string]int64{"trusted": -1}}); err == nil {
		t.Fatal("expected error for negative tier quota")
	}
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: t.TempDir(), TierQuotaBytes: map[string]int64{"bad/tier": 100}}); err == nil {
		t.Fatal("expected error for invalid tier key")
	}

	var nilMgr *LocalCacheManager
	if nilMgr.Root() != "" {
		t.Fatal("expected empty root for nil manager")
	}
	lease, err := nilMgr.Acquire("trusted", "src", "tiered", t.TempDir())
	if err != nil || lease.Persistent {
		t.Fatalf("nil Acquire = (%+v, %v); want ephemeral", lease, err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:              filepath.Join(t.TempDir(), "cache"),
		DefaultQuotaBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	if mgr.Root() == "" {
		t.Fatal("expected non-empty root")
	}
	if mgr.quotaForTier("untrusted") != 1024 {
		t.Fatal("expected default quota fallback")
	}
	if _, err := mgr.Acquire("bad/tier", "src", "", t.TempDir()); err == nil {
		t.Fatal("expected error for invalid tier")
	}
	if _, err := mgr.Acquire("trusted", "..", "", t.TempDir()); err == nil {
		t.Fatal("expected error for invalid source")
	}
	eph, err := mgr.Acquire("trusted", "src", "ephemeral", t.TempDir())
	if err != nil || eph.Persistent {
		t.Fatalf("ephemeral policy = (%+v, %v)", eph, err)
	}
	if err := mgr.enforceTierQuota("nonexistent"); err != nil {
		t.Fatalf("enforceTierQuota nonexistent err=%v", err)
	}
	if ts := readPartitionLastUsed(t.TempDir()); ts == 0 {
		t.Fatal("expected mtime fallback for readPartitionLastUsed")
	}
}
