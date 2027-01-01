package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTryLockOrphanRejectsWorkspaceDirectorySymlink(t *testing.T) {
	dir := t.TempDir()
	actual := filepath.Join(dir, "outside")
	if err := os.Mkdir(actual, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(actual, workspaceLockFileName), []byte("pid=999999\n"), 0600); err != nil {
		t.Fatal(err)
	}
	candidate := filepath.Join(dir, workspaceDirPrefix+"link")
	if err := os.Symlink(actual, candidate); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	lock, ok := tryLockOrphanWorkspace(candidate)
	if lock != nil {
		_ = lock.Close()
	}
	if ok || lock != nil {
		t.Fatal("orphan claim followed workspace directory symlink")
	}
}

func TestVerifyLockedOrphanRejectsReplacedIdentity(t *testing.T) {
	t.Run("marker replacement", func(t *testing.T) {
		workspace := t.TempDir()
		marker := filepath.Join(workspace, workspaceLockFileName)
		if err := os.WriteFile(marker, []byte("old"), 0600); err != nil {
			t.Fatal(err)
		}
		root, dirInfo, ok := openOrphanWorkspaceRoot(workspace)
		if !ok {
			t.Fatal("valid workspace rejected")
		}
		defer func() { _ = root.Close() }()
		lockInfo, err := root.Lstat(workspaceLockFileName)
		if err != nil {
			t.Fatal(err)
		}
		if !verifyLockedOrphanDir(workspace, workspaceLockFileName, root, dirInfo, lockInfo) {
			t.Fatal("valid identity rejected")
		}
		if err := os.Rename(marker, marker+".original"); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(marker, []byte("replacement"), 0600); err != nil {
			t.Fatal(err)
		}
		if verifyLockedOrphanDir(workspace, workspaceLockFileName, root, dirInfo, lockInfo) {
			t.Fatal("replacement marker accepted")
		}
	})
	t.Run("directory replacement", func(t *testing.T) {
		base := t.TempDir()
		workspace := filepath.Join(base, "workspace")
		if err := os.Mkdir(workspace, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workspace, workspaceLockFileName), nil, 0600); err != nil {
			t.Fatal(err)
		}
		root, dirInfo, ok := openOrphanWorkspaceRoot(workspace)
		if !ok {
			t.Fatal("valid workspace rejected")
		}
		defer func() { _ = root.Close() }()
		lockInfo, err := root.Lstat(workspaceLockFileName)
		if err != nil {
			t.Fatal(err)
		}
		if !verifyLockedOrphanDir(workspace, workspaceLockFileName, root, dirInfo, lockInfo) {
			t.Fatal("valid identity rejected")
		}
		if err := os.Rename(workspace, workspace+".original"); err != nil {
			t.Skipf("directory rename unavailable: %v", err)
		}
		if err := os.Mkdir(workspace, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workspace, workspaceLockFileName), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if verifyLockedOrphanDir(workspace, workspaceLockFileName, root, dirInfo, lockInfo) {
			t.Fatal("replacement directory accepted")
		}
	})
}
