//go:build unix

package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTryLockOrphanDirSkipsPendingWhileDirLockHeld(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open root: %v", err)
	}
	defer func() { _ = root.Close() }()

	dirLock, err := lockDirExclusive(root, true)
	if err != nil {
		t.Fatalf("lockDirExclusive: %v", err)
	}

	// Simulate the window after OpenFile(.pending) and before Flock(.pending).
	if err := os.WriteFile(filepath.Join(dir, workspaceLockFileName+".pending"), []byte("pid=99999\n"), 0o600); err != nil {
		_ = dirLock.Close()
		t.Fatalf("write pending marker: %v", err)
	}

	if lock, ok := tryLockOrphanDir(dir, workspaceLockFileName); ok || lock != nil {
		_ = lock.Close()
		_ = dirLock.Close()
		t.Fatal("expected tryLockOrphanDir to skip directory while creator holds dir flock")
	}

	if err := dirLock.Close(); err != nil {
		t.Fatalf("close dirLock: %v", err)
	}

	// Once the creator exits (releasing dirLock without locking .pending), a
	// sweeper can recover the stale .pending marker.
	lock, ok := tryLockOrphanDir(dir, workspaceLockFileName)
	if !ok || lock == nil {
		t.Fatal("expected tryLockOrphanDir to claim stale .pending after dir flock release")
	}
	if err := lock.Close(); err != nil {
		t.Fatalf("close orphan lock: %v", err)
	}
}
