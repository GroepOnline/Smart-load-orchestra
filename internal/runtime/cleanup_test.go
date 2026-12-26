package runtime

import (
	"context"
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
