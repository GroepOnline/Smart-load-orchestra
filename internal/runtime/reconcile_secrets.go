package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// SweepOrphanSecretDirs scans tmpfsRoot for unlocked runtime-owned
// chef-secrets-* directories, overwrites every regular file inside each orphan
// directory with zero bytes, and removes the directory. Symlinks, unrelated
// host directories, and directories locked by a live sibling runner process
// are skipped.
func SweepOrphanSecretDirs(tmpfsRoot string) (BoundaryReport, error) {
	report := BoundaryReport{Boundary: observability.OrphanBoundarySecrets}
	root := strings.TrimSpace(tmpfsRoot)
	if root == "" {
		resolved, err := resolveSecretTmpfsRoot("")
		if err != nil {
			report.Failed = 1
			report.Err = err
			return report, report.Err
		}
		root = resolved
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return report, nil
		}
		report.Failed = 1
		report.Err = fmt.Errorf("runtime: read secret tmpfs root %q: %w", root, err)
		return report, report.Err
	}
	var errs []error
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		if !strings.HasPrefix(entry.Name(), secretDirPrefix) {
			continue
		}
		candidate := filepath.Clean(filepath.Join(root, entry.Name()))
		lock, ok := tryLockOrphanDir(candidate, secretLockFileName)
		if !ok {
			report.Skipped++
			continue
		}
		lock.releaseBeforeRemove()
		wipeErr := zeroAndRemoveSecretDir(candidate)
		closeErr := lock.Close()
		if err := errors.Join(wipeErr, closeErr); err != nil {
			report.Failed++
			errs = append(errs, fmt.Errorf("runtime: sweep orphan secret dir %q: %w", candidate, err))
			continue
		}
		report.Reaped++
	}
	report.Err = errors.Join(errs...)
	return report, report.Err
}
