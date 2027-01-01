//go:build unix

package runtime

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
)

var stagingLockSeq atomic.Uint64

type workspaceLock struct {
	file *os.File
}

func acquireWorkspaceLock(workspace string) (*workspaceLock, error) {
	return acquireDirLock(workspace, workspaceLockFileName)
}

func removeStalePendingLock(root *os.Root, pending string) bool {
	info, err := root.Lstat(pending)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	f, err := root.Open(pending)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	fInfo, err := f.Stat()
	if err != nil || !fInfo.Mode().IsRegular() || !os.SameFile(info, fInfo) {
		return false
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		return false
	}
	postInfo, err := root.Lstat(pending)
	if err != nil || !postInfo.Mode().IsRegular() || !os.SameFile(fInfo, postInfo) {
		return false
	}
	return root.Remove(pending) == nil
}

func acquireDirLock(dir, lockFileName string) (*workspaceLock, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	// Sweepers inspect lockFileName and legacy unlocked .pending markers.
	// Stage and flock a private per-call file first so lockFileName is never
	// visible unlocked and concurrent sweepers cannot reap the directory in
	// the window between OpenFile and Flock.
	staging := fmt.Sprintf("%s.staging.%d.%d", lockFileName, os.Getpid(), stagingLockSeq.Add(1))
	f, err := root.OpenFile(staging, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		_ = root.Remove(staging)
		_ = f.Close()
		return nil, errLock
	}
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	if err := root.Link(staging, lockFileName); err != nil {
		_ = root.Remove(staging)
		_ = f.Close()
		return nil, err
	}
	if err := root.Remove(staging); err != nil {
		_ = root.Remove(lockFileName)
		_ = f.Close()
		return nil, err
	}
	_ = removeStalePendingLock(root, lockFileName+".pending")
	return &workspaceLock{file: f}, nil
}

func tryLockOrphanWorkspace(workspace string) (*workspaceLock, bool) {
	return tryLockOrphanDir(workspace, workspaceLockFileName)
}

func tryLockOrphanMarker(dir, markerName string, root *os.Root, rootDirInfo os.FileInfo) (*workspaceLock, bool, bool) {
	info, err := root.Lstat(markerName)
	if err != nil {
		return nil, false, errors.Is(err, os.ErrNotExist)
	}
	if !info.Mode().IsRegular() {
		return nil, false, false
	}
	f, err := root.Open(markerName)
	if err != nil {
		return nil, false, errors.Is(err, os.ErrNotExist)
	}
	fInfo, err := f.Stat()
	if err != nil || !fInfo.Mode().IsRegular() || !os.SameFile(info, fInfo) {
		_ = f.Close()
		return nil, false, false
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		_ = f.Close()
		return nil, false, false
	}
	if !verifyLockedOrphanDir(dir, markerName, root, rootDirInfo, fInfo) {
		_ = f.Close()
		return nil, false, false
	}
	return &workspaceLock{file: f}, true, false
}

func tryLockOrphanDir(dir, lockFileName string) (*workspaceLock, bool) {
	root, rootDirInfo, ok := openOrphanWorkspaceRoot(dir)
	if !ok {
		return nil, false
	}
	defer func() { _ = root.Close() }()

	if lock, locked, notExist := tryLockOrphanMarker(dir, lockFileName, root, rootDirInfo); locked {
		return lock, true
	} else if !notExist {
		return nil, false
	}
	// Recover directories whose creator crashed after creating .pending but
	// before publishing lockFileName; live creators hold flock on .pending.
	lock, locked, _ := tryLockOrphanMarker(dir, lockFileName+".pending", root, rootDirInfo)
	return lock, locked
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
