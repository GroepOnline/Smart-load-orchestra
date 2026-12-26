package runtime

import (
	"context"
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
	sweepWG.Add(1)
	go func() {
		defer sweepWG.Done()
		for {
			select {
			case <-stopSweep:
				return
			default:
				m1.SweepOrphanWorkspaces()
				m2.SweepOrphanWorkspaces()
			}
		}
	}()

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

func TestSweepOrphanWorkspacesIgnoresStagingDirectories(t *testing.T) {
	remoteBase, _, _ := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	if err := os.MkdirAll(m.workspaceRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	stagingDir, err := os.MkdirTemp(m.workspaceRoot, workspaceStagingPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, workspaceLockFileName), []byte("pid=999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if removed := m.SweepOrphanWorkspaces(); removed != 0 {
		t.Fatalf("SweepOrphanWorkspaces removed=%d, want 0 for staging directory", removed)
	}
	if _, err := os.Stat(stagingDir); err != nil {
		t.Fatalf("staging directory was unexpectedly removed: %v", err)
	}
}

func TestTryLockOrphanWorkspaceFailsClosedOnSymlinkAndReplacedInode(t *testing.T) {
	baseDir := t.TempDir()

	// Symlinked workspace directory must be rejected.
	realDir := filepath.Join(baseDir, "real-target")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(realDir, workspaceLockFileName), []byte("pid=1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkDir := filepath.Join(baseDir, workspaceDirPrefix+"symlink")
	if err := os.Symlink(realDir, symlinkDir); err != nil {
		t.Fatal(err)
	}
	if lock, ok := tryLockOrphanWorkspace(symlinkDir); ok || lock != nil {
		if lock != nil {
			_ = lock.Close()
		}
		t.Fatalf("tryLockOrphanWorkspace accepted symlinked workspace directory")
	}

	// Post-lock inode verification must fail closed if lock file is replaced or unlinked.
	orphanDir := filepath.Join(baseDir, workspaceDirPrefix+"replaced-inode")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(orphanDir, workspaceLockFileName)
	if err := os.WriteFile(lockPath, []byte("pid=1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(orphanDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()

	rootDirInfo, err := root.Stat(".")
	if err != nil {
		t.Fatal(err)
	}
	origFile, err := root.Open(workspaceLockFileName)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = origFile.Close() }()
	origLockInfo, err := origFile.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !verifyLockedOrphanWorkspace(orphanDir, root, rootDirInfo, origLockInfo) {
		t.Fatalf("verifyLockedOrphanWorkspace rejected unchanged directory and lock file")
	}

	// Replace lock file with a new inode while origFile stays open: verification must fail closed.
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lockPath, []byte("pid=2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if verifyLockedOrphanWorkspace(orphanDir, root, rootDirInfo, origLockInfo) {
		t.Fatalf("verifyLockedOrphanWorkspace accepted replaced lock file inode")
	}

	// Replace directory with a new directory at the same path: verification must fail closed.
	freshLockInfo, err := root.Lstat(workspaceLockFileName)
	if err != nil {
		t.Fatal(err)
	}
	movedDir := filepath.Join(baseDir, "moved-orphan")
	if err := os.Rename(orphanDir, movedDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if verifyLockedOrphanWorkspace(orphanDir, root, rootDirInfo, freshLockInfo) {
		t.Fatalf("verifyLockedOrphanWorkspace accepted replaced workspace directory")
	}
}

func TestHighContentionPrepareAndSweepAcrossIndependentInstances(t *testing.T) {
	remoteBase, _, _ := createExactGitRemote(t)
	root := filepath.Join(t.TempDir(), "workspaces")

	const (
		numInstances = 4
		workers      = 8
		iters        = 40
	)
	instances := make([]*ExactRepoMaterializer, numInstances)
	for i := range numInstances {
		m, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
			WorkspaceRoot:      root,
			RemoteBase:         remoteBase,
			MaterializeTimeout: 30 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		instances[i] = m
	}

	// Seed unlocked orphans so sweepers actively delete directories under contention.
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	const seededOrphans = 10
	seededPaths := make([]string, 0, seededOrphans)
	for i := range seededOrphans {
		orphanDir := filepath.Join(root, fmt.Sprintf("%sseed-%d", workspacePrefix("att_orphan"), i))
		if err := os.MkdirAll(orphanDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(orphanDir, workspaceLockFileName), []byte("pid=999999\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		seededPaths = append(seededPaths, orphanDir)
	}

	stopSweep := make(chan struct{})
	var sweepWG sync.WaitGroup
	for i := range numInstances {
		sweepWG.Add(1)
		go func(m *ExactRepoMaterializer) {
			defer sweepWG.Done()
			for {
				select {
				case <-stopSweep:
					return
				default:
					m.SweepOrphanWorkspaces()
				}
			}
		}(instances[i])
	}

	errCh := make(chan error, workers*iters)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			mat := instances[workerID%numInstances]
			for iter := range iters {
				ws, repoDir, lock, errPrep := mat.prepareWorkspace(fmt.Sprintf("att_stress_%d_%d", workerID, iter))
				if errPrep != nil {
					errCh <- errPrep
					return
				}
				// Workspace and repo subdir must remain intact while lock is held.
				if _, errStat := os.Stat(repoDir); errStat != nil {
					errCh <- fmt.Errorf("active workspace deleted while locked (%s): %w", ws, errStat)
					lock.releaseBeforeRemove()
					_ = removeAllWritable(ws)
					_ = lock.Close()
					mat.untrackWorkspace(ws)
					return
				}
				lock.releaseBeforeRemove()
				errRemove := removeAllWritable(ws)
				_ = lock.Close()
				mat.untrackWorkspace(ws)
				if errRemove != nil {
					errCh <- errRemove
					return
				}
			}
		}(w)
	}

	wg.Wait()
	close(stopSweep)
	sweepWG.Wait()
	close(errCh)

	for errRun := range errCh {
		t.Fatalf("high-contention prepare/sweep error: %v", errRun)
	}

	// Final sweep ensures all seeded orphans were cleaned up and no leftovers remain.
	instances[0].SweepOrphanWorkspaces()
	for _, orphanDir := range seededPaths {
		if _, err := os.Lstat(orphanDir); !os.IsNotExist(err) {
			t.Fatalf("seeded orphan %s still exists after sweeps: err=%v", orphanDir, err)
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected clean workspace root after stress test, found %d leftover entries", len(entries))
	}
}
