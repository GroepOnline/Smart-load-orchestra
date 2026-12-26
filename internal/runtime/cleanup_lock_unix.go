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
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	f, err := root.OpenFile(workspaceLockInitFileName, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		_ = f.Close()
		_ = root.Remove(workspaceLockInitFileName)
		return nil, errLock
	}
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	if errRename := root.Rename(workspaceLockInitFileName, workspaceLockFileName); errRename != nil {
		_ = f.Close()
		_ = root.Remove(workspaceLockInitFileName)
		return nil, errRename
	}
	return &workspaceLock{file: f}, nil
}

func tryLockOrphanWorkspace(workspace string) (*workspaceLock, bool) {
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil, false
	}
	defer func() { _ = root.Close() }()

	info, err := root.Lstat(workspaceLockFileName)
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	f, err := root.Open(workspaceLockFileName)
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
