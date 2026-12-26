//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package auth

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func acquireSessionLock(lockPath string) (func(), error) {
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, sessionFilePerm)
	if err != nil {
		return nil, fmt.Errorf("auth: open session lockfile: %w", err)
	}
	if err := lockFile.Chmod(sessionFilePerm); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("auth: chmod session lockfile: %w", err)
	}
	for {
		err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			_ = lockFile.Close()
			return nil, fmt.Errorf("auth: lock session file: %w", err)
		}
		break
	}
	return func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
	}, nil
}
