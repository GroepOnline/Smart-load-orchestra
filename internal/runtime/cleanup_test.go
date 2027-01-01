package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRemoveAllWritablePreservesHardLinkedHostFileMode(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission enforcement test requires a non-root user")
	}

	hostDir := t.TempDir()
	hostFile := filepath.Join(hostDir, "shared-host.txt")
	if err := os.WriteFile(hostFile, []byte("immutable\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(hostFile, 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(hostFile, 0o600) })

	workspace := filepath.Join(hostDir, "workspace")
	roDir := filepath.Join(workspace, "cache", "go-mod", "mod@v1.0.0")
	if err := os.MkdirAll(roDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(hostFile, filepath.Join(roDir, "linked.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roDir, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(roDir), 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = removeAllWritable(workspace) })

	if err := removeAllWritable(workspace); err != nil {
		t.Fatalf("removeAllWritable failed: %v", err)
	}
	if _, err := os.Lstat(workspace); !os.IsNotExist(err) {
		t.Fatalf("workspace still exists: err=%v", err)
	}
	info, err := os.Stat(hostFile)
	if err != nil {
		t.Fatalf("host file missing: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o444 {
		t.Fatalf("hard-linked host file mode mutated to %04o, want 0444", got)
	}
}

func TestSweepOrphanWorkspacesPreservesNonRuntimeDirectories(t *testing.T) {
	remoteBase, _, _ := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	if err := os.MkdirAll(m.workspaceRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	unrelatedDir := filepath.Join(m.workspaceRoot, "logs")
	if err := os.MkdirAll(unrelatedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unrelatedDir, "keep.log"), []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	noMarkerDir := filepath.Join(m.workspaceRoot, workspaceDirPrefix+"without-marker")
	if err := os.MkdirAll(noMarkerDir, 0o700); err != nil {
		t.Fatal(err)
	}

	outsideFile := filepath.Join(t.TempDir(), "outside.lock")
	if err := os.WriteFile(outsideFile, []byte("outside\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkMarkerDir := filepath.Join(m.workspaceRoot, workspaceDirPrefix+"symlink-marker")
	if err := os.MkdirAll(symlinkMarkerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(symlinkMarkerDir, workspaceLockFileName)); err != nil {
		t.Fatal(err)
	}

	orphanDir := filepath.Join(m.workspaceRoot, workspacePrefix("att_stale")+"99999")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanDir, workspaceLockFileName), []byte("pid=999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	removed := m.SweepOrphanWorkspaces()
	if removed != 1 {
		t.Fatalf("SweepOrphanWorkspaces removed=%d, want 1", removed)
	}
	if _, err := os.Lstat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected runtime-owned orphan to be removed, err=%v", err)
	}
	for _, preserved := range []string{unrelatedDir, noMarkerDir, symlinkMarkerDir} {
		if _, err := os.Stat(preserved); err != nil {
			t.Fatalf("expected %s to be preserved, err=%v", preserved, err)
		}
	}
}

func TestSweepOrphanWorkspacesRespectsNormalizedRootAndCrossInstanceLock(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	baseDir := t.TempDir()
	unnormalizedRoot := filepath.Join(baseDir, "nested", "..", "workspaces") + string(filepath.Separator)

	m1, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      unnormalizedRoot,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(baseDir, "workspaces"),
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	checkout, err := m1.Materialize(context.Background(), "att_locked", testExactImpact("org/repo", sha, tree))
	if err != nil {
		t.Fatal(err)
	}

	// Same instance with normalized workspaceRoot must not sweep active workspace.
	if removed := m1.SweepOrphanWorkspaces(); removed != 0 {
		t.Fatalf("m1.SweepOrphanWorkspaces removed=%d, want 0", removed)
	}
	// Independent materializer (simulating a second chef-runner process) must respect flock.
	if removed := m2.SweepOrphanWorkspaces(); removed != 0 {
		t.Fatalf("m2.SweepOrphanWorkspaces removed=%d, want 0 while m1 holds lock", removed)
	}
	if _, err := os.Stat(checkout.Workspace); err != nil {
		t.Fatalf("active workspace was removed while locked: %v", err)
	}

	// Simulate an orphaned workspace whose lock was released (e.g. crashed process).
	orphanWorkspace, _, orphanLock, err := m1.prepareWorkspace("att_crashed")
	if err != nil {
		t.Fatal(err)
	}
	if err := orphanLock.Close(); err != nil {
		t.Fatal(err)
	}
	m1.untrackWorkspace(orphanWorkspace)

	if removed := m2.SweepOrphanWorkspaces(); removed != 1 {
		t.Fatalf("m2.SweepOrphanWorkspaces removed=%d, want 1 after lock release", removed)
	}
	if _, err := os.Lstat(orphanWorkspace); !os.IsNotExist(err) {
		t.Fatalf("unlocked orphan workspace still exists: err=%v", err)
	}
	if _, err := os.Stat(checkout.Workspace); err != nil {
		t.Fatalf("still-active workspace was removed during orphan sweep: %v", err)
	}

	if err := checkout.Cleanup(); err != nil {
		t.Fatalf("checkout.Cleanup failed: %v", err)
	}
}

func TestConcurrentMaterializeAndSweepNeverDeletesActiveWorkspace(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	root := filepath.Join(t.TempDir(), "workspaces")

	m1, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      root,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      root,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 6
	stopSweep := make(chan struct{})
	var sweepWG sync.WaitGroup
	sweepWG.Go(func() {
		for {
			select {
			case <-stopSweep:
				return
			default:
				m1.SweepOrphanWorkspaces()
				m2.SweepOrphanWorkspaces()
			}
		}
	})

	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			mat := m1
			if idx%2 == 1 {
				mat = m2
			}
			checkout, errMat := mat.Materialize(context.Background(), "att_conc", testExactImpact("org/repo", sha, tree))
			if errMat != nil {
				errCh <- errMat
				return
			}
			// Verify workspace stays intact while active under concurrent sweeps.
			if _, errStat := os.Stat(checkout.Dir); errStat != nil {
				errCh <- errStat
				_ = checkout.Cleanup()
				return
			}
			if errClean := checkout.Cleanup(); errClean != nil {
				errCh <- errClean
			}
		}(i)
	}

	wg.Wait()
	close(stopSweep)
	sweepWG.Wait()
	close(errCh)

	for errRun := range errCh {
		t.Fatalf("concurrent materialize/sweep error: %v", errRun)
	}
}

func TestConcurrentPrepareWorkspaceAndSweepNoTOCTOU(t *testing.T) {
	remoteBase, _, _ := createExactGitRemote(t)
	root := filepath.Join(t.TempDir(), "workspaces")

	m1, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      root,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      root,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		workers    = 8
		iterations = 25
	)
	stopSweep := make(chan struct{})
	var sweepWG sync.WaitGroup
	for range 2 {
		sweepWG.Go(func() {
			for {
				select {
				case <-stopSweep:
					return
				default:
					m1.SweepOrphanWorkspaces()
					m2.SweepOrphanWorkspaces()
				}
			}
		})
	}

	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			mat := m1
			if w%2 == 1 {
				mat = m2
			}
			for iter := range iterations {
				ws, repoDir, lock, errPrep := mat.prepareWorkspace(fmt.Sprintf("att_%d_%d", w, iter))
				if errPrep != nil {
					errCh <- errPrep
					return
				}
				if _, errStat := os.Stat(repoDir); errStat != nil {
					_ = lock.Close()
					mat.untrackWorkspace(ws)
					errCh <- fmt.Errorf("active workspace disappeared while locked: %w", errStat)
					return
				}
				lock.releaseBeforeRemove()
				errRm := removeAllWritable(ws)
				_ = lock.Close()
				mat.untrackWorkspace(ws)
				if errRm != nil {
					errCh <- errRm
					return
				}
			}
		})
	}

	wg.Wait()
	close(stopSweep)
	sweepWG.Wait()
	close(errCh)

	for errRun := range errCh {
		t.Fatalf("concurrent prepareWorkspace/sweep error: %v", errRun)
	}
}

func TestConcurrentAcquireDirLockSameDirNoCollision(t *testing.T) {
	dir := t.TempDir()
	const contenders = 16

	start := make(chan struct{})
	type result struct {
		lock *workspaceLock
		err  error
	}
	results := make(chan result, contenders)

	var wg sync.WaitGroup
	for range contenders {
		wg.Go(func() {
			<-start
			lock, err := acquireDirLock(dir, workspaceLockFileName)
			results <- result{lock: lock, err: err}
		})
	}
	close(start)
	wg.Wait()
	close(results)

	var winner *workspaceLock
	winners := 0
	for res := range results {
		if res.err == nil {
			winners++
			winner = res.lock
			continue
		}
		if !errors.Is(res.err, os.ErrExist) {
			t.Fatalf("expected contending acquireDirLock to fail with os.ErrExist, got: %v", res.err)
		}
	}
	if winner != nil {
		defer func() { _ = winner.Close() }()
	}
	if winners != 1 {
		t.Fatalf("expected exactly 1 winning lock holder, got %d", winners)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if isPendingLockFile(entry.Name(), workspaceLockFileName) {
			t.Fatalf("unexpected leftover pending lock file: %s", entry.Name())
		}
	}
	if orphanLock, ok := tryLockOrphanWorkspace(dir); ok {
		_ = orphanLock.Close()
		t.Fatal("orphan sweeper claimed directory while winner still held lock")
	}
}

func TestTryLockOrphanDirPendingMarkerLifecycle(t *testing.T) {
	remoteBase, _, _ := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	if err := os.MkdirAll(m.workspaceRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. A 0-byte unique pending file simulates a live creator between OpenFile and Flock+Write.
	// Sweeper must skip it to prevent TOCTOU deletion.
	inFlightDir := filepath.Join(m.workspaceRoot, workspacePrefix("att_inflight")+"1")
	if err := os.MkdirAll(inFlightDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inFlightDir, workspaceLockFileName+".pending.99999.1.deadbeef"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. A non-empty unlocked unique pending file simulates a creator that crashed after
	// flocking and writing its PID but before linking the canonical lock file.
	crashedDir := filepath.Join(m.workspaceRoot, workspacePrefix("att_crashed_pending")+"2")
	if err := os.MkdirAll(crashedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(crashedDir, workspaceLockFileName+".pending.99999.2.cafebabe"), []byte("pid=99999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. A directory with a live canonical lock plus a stale non-empty pending file must not be reaped.
	activeDir := filepath.Join(m.workspaceRoot, workspacePrefix("att_live_with_stale")+"3")
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	liveLock, err := acquireWorkspaceLock(activeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = liveLock.Close() }()
	if err := os.WriteFile(filepath.Join(activeDir, workspaceLockFileName+".pending.99999.3.feedface"), []byte("pid=99999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	removed := m.SweepOrphanWorkspaces()
	if removed != 1 {
		t.Fatalf("SweepOrphanWorkspaces removed=%d, want 1", removed)
	}
	if _, err := os.Lstat(crashedDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected crashed non-empty pending dir to be reaped, err=%v", err)
	}
	if _, err := os.Stat(inFlightDir); err != nil {
		t.Fatalf("expected 0-byte in-flight pending dir to be preserved, err=%v", err)
	}
	if _, err := os.Stat(activeDir); err != nil {
		t.Fatalf("expected active locked dir with stale pending file to be preserved, err=%v", err)
	}
}
