package auth

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

var errCredentialFileSymlinkOrNonRegular = errors.New("auth: credential file must be a regular non-symlink file")

func isOSRootSymlink(path string) bool {
	if runtime.GOOS != "darwin" {
		return false
	}
	return path == "/var" || path == "/tmp" || path == "/etc"
}

func lstatNoSymlinkPath(absPath string) (os.FileInfo, bool, error) {
	vol := filepath.VolumeName(absPath)
	rest := strings.TrimPrefix(absPath, vol)
	parts := strings.Split(rest, string(filepath.Separator))
	cur := vol + string(filepath.Separator)
	var lastInfo os.FileInfo
	for i, part := range parts {
		if part == "" {
			continue
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur) //nolint:gosec // inspects operator-configured credential store path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("auth: stat credential file: %w", err)
		}
		isLast := i == len(parts)-1
		if info.Mode()&os.ModeSymlink != 0 {
			if !isLast && isOSRootSymlink(cur) {
				continue
			}
			return nil, true, errCredentialFileSymlinkOrNonRegular
		}
		if !isLast {
			if !info.IsDir() {
				return nil, false, nil
			}
			continue
		}
		if !info.Mode().IsRegular() {
			return nil, true, errCredentialFileSymlinkOrNonRegular
		}
		lastInfo = info
	}
	if lastInfo == nil {
		return nil, true, errCredentialFileSymlinkOrNonRegular
	}
	return lastInfo, true, nil
}

func expectedCanonicalPath(absPath string) string {
	if runtime.GOOS != "darwin" {
		return absPath
	}
	for _, pfx := range []string{"/var", "/tmp", "/etc"} {
		if strings.HasPrefix(absPath, pfx+"/") {
			return "/private" + absPath
		}
	}
	return absPath
}

func verifyOpenedCredentialFile(absPath string, lastInfo os.FileInfo) (bool, error) {
	root, err := os.OpenRoot(filepath.Dir(absPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("auth: open credential directory: %w", err)
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(filepath.Base(absPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return true, errCredentialFileSymlinkOrNonRegular
	}
	defer func() { _ = f.Close() }()

	fdInfo, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("auth: stat credential file descriptor: %w", err)
	}
	if !fdInfo.Mode().IsRegular() || !os.SameFile(lastInfo, fdInfo) {
		return true, errCredentialFileSymlinkOrNonRegular
	}

	resolved, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return false, fmt.Errorf("auth: resolve credential file symlinks: %w", err)
	}
	if resolved != expectedCanonicalPath(absPath) {
		return true, errCredentialFileSymlinkOrNonRegular
	}
	resolvedInfo, err := os.Stat(resolved) //nolint:gosec // inspects operator-configured credential store path
	if err != nil || !os.SameFile(resolvedInfo, fdInfo) {
		return true, errCredentialFileSymlinkOrNonRegular
	}
	return true, nil
}

// OpenExistingFileCredentialStore detects an existing regular non-symlink
// credential file on disk without creating one.
func OpenExistingFileCredentialStore(filePath string) (*FileCredentialStore, bool, error) {
	resolvedPath := firstTrimmed(filePath, os.Getenv(EnvAuthCredentialFile))
	store, err := NewFileCredentialStore(resolvedPath)
	if err != nil {
		if resolvedPath == "" {
			return nil, false, nil
		}
		return nil, false, err
	}
	absPath, err := filepath.Abs(store.Path())
	if err != nil {
		return nil, false, fmt.Errorf("auth: resolve credential file path: %w", err)
	}
	absPath = filepath.Clean(absPath)

	lastInfo, found, err := lstatNoSymlinkPath(absPath)
	if err != nil || !found {
		return nil, found, err
	}
	found, err = verifyOpenedCredentialFile(absPath, lastInfo)
	if err != nil || !found {
		return nil, found, err
	}
	return store, true, nil
}
