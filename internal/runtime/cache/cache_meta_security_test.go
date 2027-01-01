package cache

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLocalCacheManagerMetaSymlinkNoFollow(t *testing.T) {
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "cache-root")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:              cacheRoot,
		DefaultQuotaBytes: 10 << 20,
		Clock:             clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	canaryDir := t.TempDir()
	canaryPath := filepath.Join(canaryDir, "host-canary.txt")
	const canarySentinel = "SENTINEL_HOST_FILE_UNMODIFIED\n"
	if err := os.WriteFile(canaryPath, []byte(canarySentinel), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Replacing .lru-meta.json inside PartitionDir with a symlink to an
	// external canary must not clobber the canary on Release or subsequent Acquire.
	workspace := t.TempDir()
	lease, err := mgr.Acquire("untrusted", "repo-a", "", workspace)
	if err != nil {
		t.Fatal(err)
	}
	legacyMetaPath := filepath.Join(lease.PartitionDir, ".lru-meta.json")
	_ = os.Remove(legacyMetaPath)
	if err := os.Symlink(canaryPath, legacyMetaPath); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	gotCanary, err := os.ReadFile(canaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotCanary) != canarySentinel {
		t.Fatalf("canary overwritten after Release: got %q, want %q", string(gotCanary), canarySentinel)
	}

	clk.Advance(5 * time.Second)
	lease2, err := mgr.Acquire("untrusted", "repo-a", "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := lease2.Release(); err != nil {
		t.Fatal(err)
	}
	gotCanary, err = os.ReadFile(canaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotCanary) != canarySentinel {
		t.Fatalf("canary overwritten after re-Acquire/Release: got %q, want %q", string(gotCanary), canarySentinel)
	}

	// Host-only metadata file must exist under .meta/<tier>/<source>.json.
	hostMetaPath := filepath.Join(cacheRoot, cacheMetaDirName, "untrusted", "repo-a"+cacheMetaFileExt)
	if _, err := os.Lstat(hostMetaPath); err != nil {
		t.Fatalf("expected host metadata file %q to exist: %v", hostMetaPath, err)
	}

	// 2. Replacing the host-only metadata file itself with a symlink must be
	// rejected on write and ignored on read (falling back to partition mtime).
	jsonCanaryPath := filepath.Join(canaryDir, "json-canary.json")
	const forgedJSON = `{"last_used_unix_nano": 999999999999999999}`
	if err := os.WriteFile(jsonCanaryPath, []byte(forgedJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(hostMetaPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(jsonCanaryPath, hostMetaPath); err != nil {
		t.Fatal(err)
	}
	if err := mgr.touchMeta("untrusted", "repo-a"); err == nil {
		t.Fatal("expected touchMeta to reject symlinked host metadata file")
	}
	gotJSONCanary, err := os.ReadFile(jsonCanaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotJSONCanary) != forgedJSON {
		t.Fatalf("json canary modified by touchMeta: got %q, want %q", string(gotJSONCanary), forgedJSON)
	}
	if ts := mgr.readPartitionLastUsed("untrusted", "repo-a", lease.PartitionDir); ts == 999999999999999999 {
		t.Fatal("readPartitionLastUsed followed symlinked host metadata file")
	}

	// 3. Replacing .meta directory itself with a symlink must be rejected.
	metaDir := filepath.Join(cacheRoot, cacheMetaDirName)
	if err := os.RemoveAll(metaDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(canaryDir, metaDir); err != nil {
		t.Fatal(err)
	}
	if err := mgr.touchMeta("untrusted", "repo-a"); err == nil {
		t.Fatal("expected touchMeta to reject symlinked .meta directory")
	}
	if _, ok := mgr.readMetaFileNoFollow("untrusted", "repo-a"); ok {
		t.Fatal("expected readMetaFileNoFollow to reject symlinked .meta directory")
	}
}

func TestLocalCacheManagerEvictionRemovesMetadataAndSkipsMetaDir(t *testing.T) {
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "cache-root")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:           cacheRoot,
		TierQuotaBytes: map[string]int64{"trusted": 120},
		Clock:          clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.Acquire(cacheMetaDirName, "src_a", "tiered", t.TempDir()); err == nil {
		t.Fatal("expected Acquire to reject reserved .meta tier")
	}
	if _, err := mgr.Acquire("trusted", cacheMetaDirName, "tiered", t.TempDir()); err == nil {
		t.Fatal("expected Acquire to reject reserved .meta source")
	}

	oldLease, err := mgr.Acquire("trusted", "src_old", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldLease.GoBuildDir, "old.bin"), []byte(strings.Repeat("A", 80)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := oldLease.Release(); err != nil {
		t.Fatal(err)
	}

	// Verify ForeignTierRoots never lists .meta.
	for _, foreign := range mgr.ForeignTierRoots("untrusted") {
		if filepath.Base(foreign) == cacheMetaDirName {
			t.Fatalf("ForeignTierRoots leaked %q", foreign)
		}
	}

	// Seed a legacy partition with only a symlinked .lru-meta.json and no .meta entry.
	legacyDir := filepath.Join(cacheRoot, "trusted", "src_legacy")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	forgedFile := filepath.Join(t.TempDir(), "forged.json")
	if err := os.WriteFile(forgedFile, []byte(`{"last_used_unix_nano": 999999999999999999}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(forgedFile, filepath.Join(legacyDir, ".lru-meta.json")); err != nil {
		t.Fatal(err)
	}
	legacyTS := mgr.readPartitionLastUsed("trusted", "src_legacy", legacyDir)
	if legacyTS == 0 || legacyTS == 999999999999999999 {
		t.Fatalf("expected safe mtime fallback for legacy partition, got %d", legacyTS)
	}
	if err := os.RemoveAll(legacyDir); err != nil {
		t.Fatal(err)
	}

	// Trigger LRU eviction of src_old by adding src_new.
	clk.Advance(10 * time.Second)
	newLease, err := mgr.Acquire("trusted", "src_new", "tiered", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newLease.GoBuildDir, "new.bin"), []byte(strings.Repeat("B", 80)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := newLease.Release(); err != nil {
		t.Fatal(err)
	}

	oldMeta := filepath.Join(cacheRoot, cacheMetaDirName, "trusted", "src_old"+cacheMetaFileExt)
	if _, err := os.Lstat(oldMeta); !os.IsNotExist(err) {
		t.Fatalf("expected evicted partition metadata %q to be removed, stat err=%v", oldMeta, err)
	}
	newMeta := filepath.Join(cacheRoot, cacheMetaDirName, "trusted", "src_new"+cacheMetaFileExt)
	if _, err := os.Lstat(newMeta); err != nil {
		t.Fatalf("expected retained partition metadata %q to exist: %v", newMeta, err)
	}
}

func TestLocalCacheManagerTouchMetaCleansOrphanedTempFiles(t *testing.T) {
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "cache-root")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root:  cacheRoot,
		Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	metaTierDir := filepath.Join(cacheRoot, cacheMetaDirName, "untrusted")
	if err := os.MkdirAll(metaTierDir, 0o700); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(metaTierDir, ".tmp-repo-a-99999-1")
	sibling := filepath.Join(metaTierDir, ".tmp-repo-a-other-99999-1")
	for _, p := range []string{orphan, sibling} {
		if err := os.WriteFile(p, []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := mgr.touchMeta("untrusted", "repo-a"); err != nil {
		t.Fatalf("touchMeta: %v", err)
	}
	if _, err := os.Lstat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected orphaned temp file %q to be removed, stat err=%v", orphan, err)
	}
	if _, err := os.Lstat(sibling); err != nil {
		t.Fatalf("expected sibling source temp file %q to remain untouched: %v", sibling, err)
	}
	metaFile := filepath.Join(metaTierDir, "repo-a"+cacheMetaFileExt)
	if _, err := os.Lstat(metaFile); err != nil {
		t.Fatalf("expected metadata file %q to exist: %v", metaFile, err)
	}
}
