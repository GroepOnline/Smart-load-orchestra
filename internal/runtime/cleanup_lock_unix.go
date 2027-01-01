//go:build unix

package runtime

import (
	"fmt"
	"os"
	"syscall"
)

type workspaceLock struct {
	file *os.File
}

func acquireWorkspaceLock(workspace string) (*workspaceLock, error) {
	return acquireDirLock(workspace, workspaceLockFileName)
}

func acquireDirLock(dir, lockFileName string) (*workspaceLock, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	// Sweepers act only on the marker name, so publish it after the flock is held;
	// otherwise one can claim and delete the directory in between.
	pending := lockFileName + ".pending"
	f, err := root.OpenFile(pending, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		_ = f.Close()
		return nil, errLock
	}
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	if err := root.Rename(pending, lockFileName); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &workspaceLock{file: f}, nil
}

func tryLockOrphanWorkspace(workspace string) (*workspaceLock, bool) {
	return tryLockOrphanDir(workspace, workspaceLockFileName)
}

func tryLockOrphanDir(dir, lockFileName string) (*workspaceLock, bool) {
	root, rootDirInfo, ok := openOrphanWorkspaceRoot(dir)
	if !ok {
		return nil, false
	}
	defer func() { _ = root.Close() }()

	info, err := root.Lstat(lockFileName)
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	f, err := root.Open(lockFileName)
	if err != nil {
		return nil, false
	}
	fInfo, err := f.Stat()
	if err != nil || !fInfo.Mode().IsRegular() || !os.SameFile(info, fInfo) {
		_ = f.Close()
		return nil, false
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		_ = f.Close()
		return nil, false
	}
	if !verifyLockedOrphanDir(dir, lockFileName, root, rootDirInfo, fInfo) {
		_ = f.Close()
		return nil, false
	}
	return &workspaceLock{file: f}, true
}

func (l *workspaceLock) releaseBeforeRemove() {}

func (l *workspaceLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	return f.Close()
}
