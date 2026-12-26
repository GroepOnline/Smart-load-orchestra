package runtime

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Runtime-owned attempt workspace directory prefix, non-sweepable staging
// prefix, and flock(2) ownership marker.
// source: https://man7.org/linux/man-pages/man2/flock.2.html
// checked: 2026-12-26
const (
	workspaceDirPrefix     = "chef-runner-attempt-"
	workspaceStagingPrefix = ".chef-runner-staging-"
	workspaceLockFileName  = ".chef-runner-workspace.lock"
)

func publishStagedWorkspace(workspaceRoot, stagingDir, attemptID string) (string, error) {
	prefix := workspacePrefix(attemptID)
	var suffix [8]byte
	for range 8 {
		if _, err := rand.Read(suffix[:]); err != nil {
			return "", err
		}
		candidate := filepath.Clean(filepath.Join(workspaceRoot, prefix+hex.EncodeToString(suffix[:])))
		if _, err := os.Lstat(candidate); err == nil {
			continue
		} else if !os.IsNotExist(err) {
			return "", err
		}
		if err := os.Rename(stagingDir, candidate); err != nil {
			if os.IsExist(err) {
				continue
			}
			return "", err
		}
		return candidate, nil
	}
	return "", errors.New("could not allocate unique attempt workspace path")
}

func openOrphanWorkspaceRoot(workspace string) (*os.Root, os.FileInfo, bool) {
	preDirInfo, err := os.Lstat(workspace)
	if err != nil || preDirInfo.Mode()&os.ModeSymlink != 0 || !preDirInfo.IsDir() {
		return nil, nil, false
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil, nil, false
	}
	rootDirInfo, err := root.Stat(".")
	if err != nil || !rootDirInfo.IsDir() || !os.SameFile(preDirInfo, rootDirInfo) {
		_ = root.Close()
		return nil, nil, false
	}
	return root, rootDirInfo, true
}

func verifyLockedOrphanWorkspace(workspace string, root *os.Root, rootDirInfo, lockFileInfo os.FileInfo) bool {
	postDirInfo, err := os.Lstat(workspace)
	if err != nil || postDirInfo.Mode()&os.ModeSymlink != 0 || !postDirInfo.IsDir() || !os.SameFile(rootDirInfo, postDirInfo) {
		return false
	}
	postLockInfo, err := root.Lstat(workspaceLockFileName)
	if err != nil || !postLockInfo.Mode().IsRegular() || !os.SameFile(lockFileInfo, postLockInfo) {
		return false
	}
	return true
}

func workspacePrefix(attemptID string) string {
	var b strings.Builder
	for _, r := range attemptID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return workspaceDirPrefix + "attempt-"
	}
	return workspaceDirPrefix + b.String() + "-"
}

// removeAllWritable removes root and any children it contains, restoring owner
// directory permissions (such as Go's 0555 module cache or 0000 unreadable
// directories) when a direct os.RemoveAll fails. Regular files and symlinks
// are never chmodded so hard-linked host files and symlink targets outside
// workspaceRoot cannot have their permissions mutated.
func removeAllWritable(root string) error {
	err := os.RemoveAll(root)
	if err == nil {
		return nil
	}
	info, errLstat := os.Lstat(root)
	if os.IsNotExist(errLstat) {
		return nil
	}
	if errLstat != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return err
	}
	makeTreeWritable(root)
	return os.RemoveAll(root)
}

func (m *ExactRepoMaterializer) trackWorkspaceLocked(workspace string) {
	if m.active == nil {
		m.active = make(map[string]struct{})
	}
	m.active[filepath.Clean(workspace)] = struct{}{}
}

func (m *ExactRepoMaterializer) untrackWorkspace(workspace string) {
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	delete(m.active, filepath.Clean(workspace))
}

// SweepOrphanWorkspaces performs a best-effort cleanup of inactive, runtime-owned
// attempt directories left behind under workspaceRoot, using removeAllWritable so
// read-only Go module caches are deleted cleanly. Unrelated directories, symlinks,
// in-process active workspaces, and workspaces locked by another running process
// are skipped.
func (m *ExactRepoMaterializer) SweepOrphanWorkspaces() int {
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	return m.sweepOrphanWorkspacesLocked()
}

func (m *ExactRepoMaterializer) sweepOrphanWorkspacesLocked() int {
	entries, err := os.ReadDir(m.workspaceRoot)
	if err != nil {
		return 0
	}
	removed := 0
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		if !strings.HasPrefix(entry.Name(), workspaceDirPrefix) {
			continue
		}
		candidate := filepath.Clean(filepath.Join(m.workspaceRoot, entry.Name()))
		if _, active := m.active[candidate]; active {
			continue
		}
		lock, ok := tryLockOrphanWorkspace(candidate)
		if !ok {
			continue
		}
		lock.releaseBeforeRemove()
		errRemove := removeAllWritable(candidate)
		_ = lock.Close()
		if errRemove == nil {
			removed++
		}
	}
	return removed
}

func (r *AttemptRunner) reportCleanupError(err error) {
	if err == nil {
		return
	}
	r.cleanupFailures.Add(1)
	if r.cfg.OnCleanupError != nil {
		r.cfg.OnCleanupError(err)
		return
	}
	_, _ = fmt.Fprintf(os.Stderr, "runtime: %v\n", err)
}

// CleanupFailures returns the number of workspace or artifact cleanup failures
// observed by this AttemptRunner.
func (r *AttemptRunner) CleanupFailures() int64 {
	return r.cleanupFailures.Load()
}
