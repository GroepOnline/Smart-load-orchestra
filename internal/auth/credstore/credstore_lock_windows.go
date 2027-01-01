//go:build windows

package credstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

const fileLockPollInterval = 5 * time.Millisecond

func acquireFileLock(ctx context.Context, file *os.File) (func(), error) {
	handle := windows.Handle(file.Fd())
	for {
		var overlapped windows.Overlapped
		err := windows.LockFileEx(
			handle,
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0,
			1,
			0,
			&overlapped,
		)
		if err == nil {
			return func() {
				var unlockOverlapped windows.Overlapped
				_ = windows.UnlockFileEx(handle, 0, 1, 0, &unlockOverlapped)
			}, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, fmt.Errorf("auth: acquire credential file lock: %w", err)
		}
		if err := sleepWithContext(ctx, fileLockPollInterval); err != nil {
			return nil, err
		}
	}
}
