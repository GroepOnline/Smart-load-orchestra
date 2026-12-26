package runtime

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func workspacePrefix(attemptID string) string {
	var b strings.Builder
	for _, r := range attemptID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "attempt-"
	}
	return b.String() + "-"
}

// removeAllWritable removes root and any children it contains, restoring owner
// permissions on read-only directories (such as Go's 0555 module cache) and
// files when a direct os.RemoveAll fails. Symlinks are never passed to os.Chmod
// so a workload cannot alter permissions on host paths outside workspaceRoot.
func removeAllWritable(root string) error {
	err := os.RemoveAll(root)
	if err == nil {
		return nil
	}
	info, lstatErr := os.Lstat(root)
	if os.IsNotExist(lstatErr) {
		return nil
	}
	if lstatErr != nil || info.Mode()&os.ModeSymlink != 0 {
		return err
	}
	makeTreeWritable(root, info)
	return os.RemoveAll(root)
}

func ensureDirWritable(path string, mode fs.FileMode) bool {
	if mode.Perm()&0o700 == 0o700 {
		return false
	}
	return os.Chmod(path, mode.Perm()|0o700) == nil
}

func makeTreeWritable(root string, rootInfo fs.FileInfo) {
	if rootInfo.IsDir() {
		ensureDirWritable(root, rootInfo.Mode())
	} else if rootInfo.Mode().Perm()&0o200 == 0 {
		_ = os.Chmod(root, rootInfo.Mode().Perm()|0o200)
		return
	}
	for {
		progressed := false
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if recoverUnreadableDir(path) {
					progressed = true
				}
				return nil
			}
			if d.Type()&os.ModeSymlink != 0 {
				return nil
			}
			makeEntryWritable(path, d)
			return nil
		})
		if !progressed {
			return
		}
	}
}

func recoverUnreadableDir(path string) bool {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false
	}
	return ensureDirWritable(path, info.Mode())
}

func makeEntryWritable(path string, d fs.DirEntry) {
	info, err := d.Info()
	if err != nil {
		return
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return
	}
	if info.IsDir() {
		ensureDirWritable(path, info.Mode())
		return
	}
	if info.Mode().Perm()&0o200 == 0 {
		_ = os.Chmod(path, info.Mode().Perm()|0o200)
	}
}

func (m *ExactRepoMaterializer) trackWorkspace(workspace string) {
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	if m.active == nil {
		m.active = make(map[string]struct{})
	}
	m.active[workspace] = struct{}{}
}

func (m *ExactRepoMaterializer) untrackWorkspace(workspace string) {
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	delete(m.active, workspace)
}

func (m *ExactRepoMaterializer) isWorkspaceActive(workspace string) bool {
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	_, ok := m.active[workspace]
	return ok
}

// SweepOrphanWorkspaces performs a best-effort cleanup of inactive attempt
// directories left behind under workspaceRoot, using removeAllWritable so
// read-only Go module caches are deleted cleanly. Active attempt workspaces
// and symlinks are skipped.
func (m *ExactRepoMaterializer) SweepOrphanWorkspaces() int {
	entries, err := os.ReadDir(m.workspaceRoot)
	if err != nil {
		return 0
	}
	removed := 0
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		candidate := filepath.Join(m.workspaceRoot, entry.Name())
		if m.isWorkspaceActive(candidate) {
			continue
		}
		if err := removeAllWritable(candidate); err == nil {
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
