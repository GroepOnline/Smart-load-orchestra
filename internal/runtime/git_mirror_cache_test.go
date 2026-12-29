package runtime

import (
	"context"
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
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestExactRepoMaterializerReusesBareGitMirrorAndVerifiesIntegrity(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	mirrorRoot := filepath.Join(t.TempDir(), "mirrors")
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")

	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         remoteBase,
		MirrorRoot:         mirrorRoot,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	impact := validPrepareImpact(sha, tree, "true")
	impact.FreshnessRef = "refs/heads/main"

	// First checkout populates the host-local bare mirror.
	first, err := mat.Materialize(context.Background(), "att_mirror_1", impact)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(first.Dir, "checked.txt")); err != nil {
		t.Fatal(err)
	}
	if err := first.Cleanup(); err != nil {
		t.Fatal(err)
	}

	// Verify bare mirror exists and contains the commit without fetching again.
	mirrorPath, err := mat.mirrors.MirrorPath(impact.Repo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(mirrorPath, "HEAD")); err != nil {
		t.Fatalf("bare mirror missing HEAD: %v", err)
	}
	env, err := mat.gitEnv(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	remote, err := mat.remote(impact.Repo)
	if err != nil {
		t.Fatal(err)
	}
	_, fetched, err := mat.mirrors.EnsureCommit(context.Background(), mat, env, impact.Repo, remote, sha, 1)
	if err != nil {
		t.Fatal(err)
	}
	if fetched {
		t.Fatal("expected second EnsureCommit for same SHA to hit local bare mirror without remote fetch")
	}

	// Second checkout reuses the mirror and still verifies HeadSHA, TreeSHA, and FreshnessRef.
	second, err := mat.Materialize(context.Background(), "att_mirror_2", impact)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(second.Dir, "checked.txt")); err != nil {
		t.Fatal(err)
	}
	if err := second.Cleanup(); err != nil {
		t.Fatal(err)
	}

	// Concurrent multi-slot checkouts sharing the same mirror must stay race-free.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			co, err := mat.Materialize(context.Background(), "att_conc_"+string(rune('a'+idx)), impact)
			if err != nil {
				errCh <- err
				return
			}
			errCh <- co.Cleanup()
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent mirror materialize failed: %v", err)
		}
	}
}

func TestLocalCacheManagerTierIsolationWarmReuseAndLRUEviction(t *testing.T) {
	if _, err := NewLocalCacheManager(LocalCacheConfig{Root: "relative"}); err == nil {
		t.Fatal("expected error for relative cache root")
	}
	clk := &fixedClock{now: time.Unix(1700000000, 0).UTC()}
	cacheRoot := filepath.Join(t.TempDir(), "local-cache")
	mgr, err := NewLocalCacheManager(LocalCacheConfig{
		Root: cacheRoot,
		TierQuotaBytes: map[string]int64{
			"trusted":   150,
			"untrusted": 150,
		},
		Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Trusted attempt writes warm cache entries.
	ws1 := t.TempDir()
	trusted1, err := mgr.Acquire("trusted", "src_alpha", "tiered", ws1)
	if err != nil {
		t.Fatal(err)
	}
	if !trusted1.Persistent {
		t.Fatal("expected persistent lease for trusted src_alpha")
	}
	trustedMarker := filepath.Join(trusted1.GoBuildDir, "warm.bin")
	if err := os.WriteFile(trustedMarker, []byte(strings.Repeat("T", 100)), 0o600); err != nil {
		t.Fatal(err)
	}
	modMarker := filepath.Join(trusted1.GoModDir, "mod.zip")
	if err := os.WriteFile(modMarker, []byte("moddata"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. Concurrent attempt on the same partition falls back to isolated workspace cache.
	wsConcurrent := t.TempDir()
	concurrentLease, err := mgr.Acquire("trusted", "src_alpha", "tiered", wsConcurrent)
	if err != nil {
		t.Fatal(err)
	}
	if concurrentLease.Persistent || !strings.HasPrefix(concurrentLease.GoBuildDir, wsConcurrent) {
		t.Fatalf("expected isolated ephemeral cache for concurrent slot, got %+v", concurrentLease)
	}
	_ = concurrentLease.Release()
	if err := trusted1.Release(); err != nil {
		t.Fatal(err)
	}

	// 3. Untrusted attempt for the same SourceID gets a completely separate partition
	// and lists the trusted tier in ForeignTierRoots.
	wsUntrusted := t.TempDir()
	untrustedLease, err := mgr.Acquire("untrusted", "src_alpha", "tiered", wsUntrusted)
	if err != nil {
		t.Fatal(err)
	}
	if untrustedLease.GoBuildDir == trusted1.GoBuildDir {
		t.Fatal("untrusted attempt received trusted cache path")
	}
	if !strings.Contains(strings.Join(untrustedLease.ForeignTierRoots, "\n"), filepath.Join(cacheRoot, "trusted")) {
		t.Fatalf("expected trusted tier in ForeignTierRoots, got %v", untrustedLease.ForeignTierRoots)
	}
	// Writing poison data in untrusted partition must not alter trusted partition.
	if err := os.WriteFile(filepath.Join(untrustedLease.GoBuildDir, "warm.bin"), []byte("POISON"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := untrustedLease.Release(); err != nil {
		t.Fatal(err)
	}

	// 4. Second trusted attempt reuses warm cache untouched by untrusted attempt.
	clk.Advance(10 * time.Second)
	ws2 := t.TempDir()
	trusted2, err := mgr.Acquire("trusted", "src_alpha", "tiered", ws2)
	if err != nil {
		t.Fatal(err)
	}
	gotWarm, err := os.ReadFile(filepath.Join(trusted2.GoBuildDir, "warm.bin"))
	if err != nil || string(gotWarm) != strings.Repeat("T", 100) {
		t.Fatalf("trusted cache content=%q err=%v", string(gotWarm), err)
	}
	if err := trusted2.Release(); err != nil {
		t.Fatal(err)
	}

	// 5. LRU eviction: adding a newer trusted source pushing total > 150 bytes evicts older src_alpha.
	clk.Advance(10 * time.Second)
	ws3 := t.TempDir()
	trustedBeta, err := mgr.Acquire("trusted", "src_beta", "tiered", ws3)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trustedBeta.GoBuildDir, "beta.bin"), []byte(strings.Repeat("B", 100)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := trustedBeta.Release(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cacheRoot, "trusted", "src_alpha")); !os.IsNotExist(err) {
		t.Fatalf("expected LRU eviction of src_alpha, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(cacheRoot, "trusted", "src_beta", "go-build", "beta.bin")); err != nil {
		t.Fatalf("expected newer src_beta to remain after LRU eviction: %v", err)
	}

	// 6. Disabled cache policy returns ephemeral workspace cache.
	wsDisabled := t.TempDir()
	disabledLease, err := mgr.Acquire("trusted", "src_beta", "disabled", wsDisabled)
	if err != nil {
		t.Fatal(err)
	}
	if disabledLease.Persistent || !strings.HasPrefix(disabledLease.GoBuildDir, wsDisabled) {
		t.Fatalf("expected ephemeral cache when policy=disabled, got %+v", disabledLease)
	}
}
