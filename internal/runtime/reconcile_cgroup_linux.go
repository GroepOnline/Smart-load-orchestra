//go:build linux

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

const (
	// Class A prefix for per-attempt cgroup v2 leaf directories created by CgroupV2Manager.CreateLeaf.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#core-interface-files
	// checked: 2026-12-31
	cgroupAttemptLeafPrefix = "att-"
)

func (m *CgroupV2Manager) checkPIDAlive(pid int) bool {
	if m != nil && m.pidAlive != nil {
		return m.pidAlive(pid)
	}
	return isProcessAlive(pid)
}

// SweepOrphanLeaves scans the delegated cgroup v2 root for
// att-<attemptID>-<pid>-<seq> leaf directories whose embedded runner PID is no
// longer live, killing surviving tasks and removing each orphaned leaf via
// CgroupLeaf.Cleanup. Symlinks, unrelated directories, and leaves owned by a
// live sibling runner process are skipped.
func (m *CgroupV2Manager) SweepOrphanLeaves() (BoundaryReport, error) {
	report := BoundaryReport{Boundary: observability.OrphanBoundaryCgroups}
	if m == nil || strings.TrimSpace(m.root) == "" {
		return report, nil
	}
	entries, err := os.ReadDir(m.root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return report, nil
		}
		report.Failed = 1
		report.Err = fmt.Errorf("runtime: read cgroup v2 root %q: %w", m.root, err)
		return report, report.Err
	}
	var errs []error
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		pid, ok := parseCgroupLeafPID(entry.Name())
		if !ok {
			continue
		}
		if m.checkPIDAlive(pid) {
			report.Skipped++
			continue
		}
		leaf := &CgroupLeaf{
			path:      filepath.Join(m.root, entry.Name()),
			mountRoot: m.mountRoot,
		}
		if cleanErr := leaf.Cleanup(); cleanErr != nil {
			report.Failed++
			errs = append(errs, fmt.Errorf("runtime: sweep orphan cgroup leaf %q: %w", entry.Name(), cleanErr))
			continue
		}
		report.Reaped++
	}
	report.Err = errors.Join(errs...)
	return report, report.Err
}

// parseCgroupLeafPID parses the embedded runner PID from a leaf directory named
// "att-<attemptID>-<pid>-<seq>", scanning from the right so hyphens inside
// <attemptID> are handled unambiguously.
func parseCgroupLeafPID(name string) (int, bool) {
	rest, ok := strings.CutPrefix(name, cgroupAttemptLeafPrefix)
	if !ok || rest == "" {
		return 0, false
	}
	lastDash := strings.LastIndexByte(rest, '-')
	if lastDash <= 0 || lastDash == len(rest)-1 {
		return 0, false
	}
	seqStr := rest[lastDash+1:]
	if seq, err := strconv.ParseUint(seqStr, 10, 64); err != nil || seq == 0 {
		return 0, false
	}
	beforeSeq := rest[:lastDash]
	pidDash := strings.LastIndexByte(beforeSeq, '-')
	if pidDash <= 0 || pidDash == len(beforeSeq)-1 {
		return 0, false
	}
	pid, err := strconv.Atoi(beforeSeq[pidDash+1:])
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}
