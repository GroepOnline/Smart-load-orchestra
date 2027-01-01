//go:build unix

package runtime

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
)

var pendingLockSeq atomic.Uint64

type workspaceLock struct {
	file *os.File
}

func acquireWorkspaceLock(workspace string) (*workspaceLock, error) {
	return acquireDirLock(workspace, workspaceLockFileName)
}

func uniquePendingLockName(lockFileName string) string {
	var randBuf [8]byte
	_, _ = rand.Read(randBuf[:])
	return fmt.Sprintf("%s.pending.%d.%d.%s", lockFileName, os.Getpid(), pendingLockSeq.Add(1), hex.EncodeToString(randBuf[:]))
}

func acquireDirLock(dir, lockFileName string) (*workspaceLock, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	// Create a per-call pending file (0 bytes, ignored by sweepers until
	// written), acquire flock(2) before writing non-zero bytes, then atomically
	// publish lockFileName via linkat so sweepers never observe an unlocked
	// marker or collide on a shared .pending name.
	pending := uniquePendingLockName(lockFileName)
	f, err := root.OpenFile(pending, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	cleanupPending := func() {
		_ = root.Remove(pending)
		_ = f.Close()
	}
	if errLock := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errLock != nil {
		cleanupPending()
		return nil, errLock
	}
	if _, errWrite := fmt.Fprintf(f, "pid=%d\n", os.Getpid()); errWrite != nil {
		cleanupPending()
		return nil, errWrite
	}
	if errLink := root.Link(pending, lockFileName); errLink != nil {
		cleanupPending()
		return nil, errLink
	}
	if errRemove := root.Remove(pending); errRemove != nil {
		_ = root.Remove(lockFileName)
		_ = f.Close()
		return nil, errRemove
	}
	return &workspaceLock{file: f}, nil
}

func tryLockOrphanWorkspace(workspace string) (*workspaceLock, bool) {
	return tryLockOrphanDir(workspace, workspaceLockFileName)
}

func tryLockOrphanMarker(dir, markerName string, root *os.Root, rootDirInfo os.FileInfo, requireNonEmpty bool) (*workspaceLock, bool, bool) {
	info, err := root.Lstat(markerName)
	if err != nil {
		return nil, false, errors.Is(err, os.ErrNotExist)
	}
	if !info.Mode().IsRegular() {
		return nil, false, false
	}
	if requireNonEmpty && info.Size() == 0 {
		return nil, false, false
	}
	f, err := root.Open(markerName)
	if err != nil {
		return nil, false, errors.Is(err, os.ErrNotExist)
	}
	fInfo, err := f.Stat()
	if err != nil || !fInfo.Mode().IsRegular() || !os.SameFile(info, fInfo) || (requireNonEmpty && fInfo.Size() == 0) {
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

func tryLockOrphanPendingMarkers(dir, lockFileName string, root *os.Root, rootDirInfo os.FileInfo) (*workspaceLock, bool) {
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, false
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return nil, false
	}
	var pendingNames []string
	for _, entry := range entries {
		if isPendingLockFile(entry.Name(), lockFileName) {
			pendingNames = append(pendingNames, entry.Name())
		}
	}
	if len(pendingNames) == 0 {
		return nil, false
	}
	locks := make([]*workspaceLock, 0, len(pendingNames))
	closeAll := func() {
		for _, lock := range locks {
			_ = lock.Close()
		}
	}
	for _, name := range pendingNames {
		lock, locked, _ := tryLockOrphanMarker(dir, name, root, rootDirInfo, true)
		if !locked {
			closeAll()
			return nil, false
		}
		locks = append(locks, lock)
	}
	// Re-check canonical marker after locking pending files so we never reap a
	// directory whose creator published lockFileName concurrently.
	if _, err := root.Lstat(lockFileName); !errors.Is(err, os.ErrNotExist) {
		closeAll()
		return nil, false
	}
	for _, extra := range locks[1:] {
		_ = extra.Close()
	}
	return locks[0], true
}

func tryLockOrphanDir(dir, lockFileName string) (*workspaceLock, bool) {
	root, rootDirInfo, ok := openOrphanWorkspaceRoot(dir)
	if !ok {
		return nil, false
	}
	defer func() { _ = root.Close() }()

	if lock, locked, notExist := tryLockOrphanMarker(dir, lockFileName, root, rootDirInfo, false); locked {
		return lock, true
	} else if !notExist {
		return nil, false
	}
	// Recover directories whose creator crashed after flocking and writing a
	// pending marker but before publishing lockFileName. Live creators hold
	// flock(2) before writing non-zero bytes, so 0-byte or locked pending files
	// are skipped without racing acquireDirLock.
	return tryLockOrphanPendingMarkers(dir, lockFileName, root, rootDirInfo)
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
