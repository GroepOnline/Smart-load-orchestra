// Package cloudchrome manages persistent Chrome profiles for cloud agents without Python.
package cloudchrome

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

const userDataDirFlag = "--user-data-dir="

var skipProcessSubstrings = []string{
	"cloud-agent-chrome.sh",
	"chrome-session.sh",
	"cloud-chrome",
}

// ChromeDirs returns sorted unique --user-data-dir values for running Chrome-like processes.
// When procRoot is empty it reads /proc on Linux and fails closed on non-Linux platforms.
func ChromeDirs(procRoot string) ([]string, error) {
	if procRoot == "" {
		if runtime.GOOS != "linux" {
			return nil, fmt.Errorf("/proc process inspection is only supported on linux (got %s)", runtime.GOOS)
		}
		procRoot = "/proc"
	}
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", procRoot, err)
	}
	found := make(map[string]struct{})
	for _, entry := range entries {
		name := entry.Name()
		if !isAllDigits(name) {
			continue
		}
		dir, ok := extractChromeDir(filepath.Join(procRoot, name, "cmdline"))
		if ok {
			found[dir] = struct{}{}
		}
	}
	dirs := make([]string, 0, len(found))
	for d := range found {
		dirs = append(dirs, d)
	}
	slices.Sort(dirs)
	return dirs, nil
}

// ChromeRunningIn reports whether a running Chrome-like process is using dir.
func ChromeRunningIn(procRoot, dir string) (bool, error) {
	resolved := resolvePathBestEffort(dir)
	dirs, err := ChromeDirs(procRoot)
	if err != nil {
		return false, fmt.Errorf("could not inspect running processes; refusing to guess whether Chrome is using %s: %w", dir, err)
	}
	for _, found := range dirs {
		if resolvePathBestEffort(found) == resolved {
			return true, nil
		}
	}
	return false, nil
}

func extractChromeDir(cmdlinePath string) (string, bool) {
	raw, err := os.ReadFile(cmdlinePath) //nolint:gosec // internal tool reads workspace file path
	if err != nil || len(raw) == 0 {
		return "", false
	}
	argv := parseCmdline(raw)
	if len(argv) == 0 || shouldSkipProcess(argv) || !looksLikeChrome(argv) {
		return "", false
	}
	for i, arg := range argv {
		if value, ok := strings.CutPrefix(arg, userDataDirFlag); ok && value != "" {
			return value, true
		}
		if arg == "--user-data-dir" && i+1 < len(argv) && argv[i+1] != "" {
			return argv[i+1], true
		}
	}
	return "", false
}

func parseCmdline(raw []byte) []string {
	parts := bytes.Split(raw, []byte{0})
	argv := make([]string, 0, len(parts))
	for _, part := range parts {
		if len(part) > 0 {
			argv = append(argv, string(part))
		}
	}
	return argv
}

func shouldSkipProcess(argv []string) bool {
	skipNext := false
	for _, arg := range argv {
		if skipNext {
			skipNext = false
			continue
		}
		if arg == "--user-data-dir" {
			skipNext = true
			continue
		}
		if strings.HasPrefix(arg, userDataDirFlag) {
			continue
		}
		for _, skip := range skipProcessSubstrings {
			if strings.Contains(arg, skip) {
				return true
			}
		}
	}
	return false
}

func looksLikeChrome(argv []string) bool {
	for _, arg := range argv {
		base := strings.ToLower(filepath.Base(arg))
		if strings.Contains(base, "chrome") || strings.Contains(base, "chromium") {
			return true
		}
	}
	return false
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func resolvePathBestEffort(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return filepath.Clean(path)
}
