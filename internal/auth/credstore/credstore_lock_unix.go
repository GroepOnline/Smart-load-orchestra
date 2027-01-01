//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package credstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
)

const fileLockPollInterval = 5 * time.Millisecond

func acquireFileLock(ctx context.Context, file *os.File) (func(), error) {
	fd := int(file.Fd())
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(fd, syscall.LOCK_UN)
			}, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			return nil, fmt.Errorf("auth: acquire credential file lock: %w", err)
		}
		if err := sleepWithContext(ctx, fileLockPollInterval); err != nil {
			return nil, err
		}
	}
}
