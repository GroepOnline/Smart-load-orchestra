//go:build !unix

package runtime

import (
	"fmt"
	"os"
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

	f, err := root.OpenFile(lockFileName, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	return &workspaceLock{file: f}, nil
}

func tryLockOrphanWorkspace(workspace string) (*workspaceLock, bool) {
	return tryLockOrphanDir(workspace, workspaceLockFileName)
}

// tryLockOrphanDir fails closed on non-Unix builds because no advisory flock(2)
// probe is available to distinguish an active sibling runner's marker file from
// an orphaned one. Skipping prevents wiping live runner workspaces or secrets.
func tryLockOrphanDir(_, _ string) (*workspaceLock, bool) {
	return nil, false
}

func (l *workspaceLock) releaseBeforeRemove() {
	_ = l.Close()
}

func (l *workspaceLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	return f.Close()
}
