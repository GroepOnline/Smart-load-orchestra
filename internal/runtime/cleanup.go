package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// Runtime-owned attempt workspace directory prefix and flock(2) ownership marker.
// source: https://man7.org/linux/man-pages/man2/flock.2.html
// checked: 2026-12-26
const (
	workspaceDirPrefix    = "chef-runner-attempt-"
	workspaceLockFileName = ".chef-runner-workspace.lock"
)

func isPendingLockFile(name, lockFileName string) bool {
	pending := lockFileName + ".pending"
	return name == pending || strings.HasPrefix(name, pending+".")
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
	report, _ := m.SweepOrphanWorkspacesReport()
	return report.Reaped
}

// SweepOrphanWorkspacesReport sweeps inactive, runtime-owned attempt workspaces
// and returns structured reaped, skipped, and failed counts for startup
// reconciliation telemetry.
func (m *ExactRepoMaterializer) SweepOrphanWorkspacesReport() (BoundaryReport, error) {
	if m == nil {
		return BoundaryReport{Boundary: observability.OrphanBoundaryWorkspaces}, nil
	}
	m.activeMu.Lock()
	defer m.activeMu.Unlock()
	return m.sweepOrphanWorkspacesLocked()
}

func (m *ExactRepoMaterializer) sweepOrphanWorkspacesLocked() (BoundaryReport, error) {
	report := BoundaryReport{Boundary: observability.OrphanBoundaryWorkspaces}
	entries, err := os.ReadDir(m.workspaceRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return report, nil
		}
		report.Failed = 1
		report.Err = fmt.Errorf("runtime: read workspace root %q: %w", m.workspaceRoot, err)
		return report, report.Err
	}
	var errs []error
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		if !strings.HasPrefix(entry.Name(), workspaceDirPrefix) {
			continue
		}
		candidate := filepath.Clean(filepath.Join(m.workspaceRoot, entry.Name()))
		if _, active := m.active[candidate]; active {
			report.Skipped++
			continue
		}
		lock, ok := tryLockOrphanWorkspace(candidate)
		if !ok {
			report.Skipped++
			continue
		}
		lock.releaseBeforeRemove()
		errRemove := removeAllWritable(candidate)
		_ = lock.Close()
		if errRemove != nil {
			report.Failed++
			errs = append(errs, fmt.Errorf("runtime: remove orphan workspace %q: %w", candidate, errRemove))
			continue
		}
		report.Reaped++
	}
	report.Err = errors.Join(errs...)
	return report, report.Err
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
